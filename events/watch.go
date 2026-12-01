package events

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/protobuf/proto"
)

// DefaultWatchBuffer is a subscriber's queue length when
// [WatchSpec.Buffer] is zero.
const DefaultWatchBuffer = 64

// WatchSpec describes a [Watch] over records of type R.
type WatchSpec[R proto.Message] struct {
	// Pattern is the names the watch hears, one segment per "/": a "*"
	// segment matches any one segment, any other matches itself. "tasks/*"
	// hears tasks/t1 but neither tasks/t1/runs/r1 nor robots/r1;
	// "projects/*/tasks/*" hears every project's tasks.
	Pattern string
	// Get reads a record by name, usually the repository's Get. A soft
	// delete (AIP-164) is reported whether Get returns the deleted record or
	// an error NotFound recognizes.
	Get func(ctx context.Context, name string) (R, error)
	// NotFound reports whether Get's error means there is no such record: a
	// hard delete or a purge. Nil treats every error as an error.
	NotFound func(err error) bool
	// Deleted reports whether a record Get returned is deleted. Nil reports
	// whether the record has a delete_time field that is set.
	Deleted func(r R) bool
	// Buffer is each subscriber's queue length; zero is DefaultWatchBuffer.
	Buffer int
}

// Update is a record as [Watch.Read] read it after a change.
type Update[R proto.Message] struct {
	Name string
	// Record is the record as stored; the zero R when it no longer exists.
	Record R
	// Deleted is set for a record soft-deleted (Record set) or gone (unset).
	Deleted bool
}

// Watch pushes the names of the records a process writes to the
// subscribers that are watching them: the business logic of a
// server-streaming Watch RPC that a client holds open. It is a
// ChangeObserver of runtime-go's database/repox, registered on the
// connection (repox.Conn.Changes, or the generated app shell's
// Connection.Observe), and hears every record a repository or Batch built
// on that connection commits.
//
// # One process only
//
// A Watch hears only the writes made through this process's connection. It
// does not hear another replica's writes, nor SQL run beside the
// repositories. A service run as several replicas behind a load balancer
// needs a poll of the records' update_time beside it to catch up on the
// others' writes; that poll is not part of this package yet. A [Dispatcher]
// reads the records themselves and has no such limit.
//
// # Snapshot, then changes
//
// A stream that sends what exists and then what changes subscribes first,
// then reads its snapshot, then sends a [Watch.Read] of every name its
// channel delivers. Subscribing first means a write that commits while the
// snapshot is read is delivered as well, at worst twice; the reverse order
// could miss it. A name is sent after the write is durable, but also after
// a write that failed, so read the record by name ([Watch.Read]) and send
// what is stored, never what the name suggests: a stream is never told
// about a write that did not land, and a repeat is the same record again
// (compare etags to drop it).
//
// # Overflow
//
// Changed runs on the writer's goroutine and never blocks it: a subscriber
// whose queue is full misses the name, and its overflowed function reports
// true once. Check it after each receive; a drop is always visible to the
// check that follows some later receive, never left behind an empty queue.
// It may also report an overflow that, racing a receive, dropped nothing.
// When it reports true the queue no longer holds every change: end the
// stream so the client resubscribes and replaces its state with the new
// snapshot, or send a snapshot the client knows replaces what it holds (one
// that lists only live records cannot tell it about a delete it missed).
type Watch[R proto.Message] struct {
	spec    WatchSpec[R]
	pattern []string
	mu      sync.RWMutex
	subs    map[*subscriber]struct{}
}

// subscriber is one Subscribe call's queue.
type subscriber struct {
	ch       chan string
	overflow atomic.Bool
}

// NewWatch returns a Watch over spec with no subscribers.
func NewWatch[R proto.Message](spec WatchSpec[R]) *Watch[R] {
	if spec.Buffer <= 0 {
		spec.Buffer = DefaultWatchBuffer
	}
	return &Watch[R]{spec: spec, pattern: strings.Split(spec.Pattern, "/"), subs: map[*subscriber]struct{}{}}
}

// Changed queues name for every subscriber when it matches the pattern. It
// implements repox.ChangeObserver and never blocks.
func (w *Watch[R]) Changed(_ context.Context, name string) {
	if !w.matches(name) {
		return
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	for s := range w.subs {
		select {
		case s.ch <- name:
		default:
			// Flag first, then try once more: either the queue is still full,
			// so the subscriber has a name to receive after the flag is set
			// and sees it on that receive's check, or the retry lands and
			// wakes a subscriber that drained the queue in between.
			s.overflow.Store(true)
			select {
			case s.ch <- name:
			default:
			}
		}
	}
}

// Subscribe starts a subscription: names delivers the name of every
// matching record written from now on, overflowed reports (once) that some
// were dropped, and cancel ends it. The channel is closed by cancel or when
// ctx ends; cancel may be called more than once.
func (w *Watch[R]) Subscribe(ctx context.Context) (names <-chan string, overflowed func() bool, cancel func()) {
	s := &subscriber{ch: make(chan string, w.spec.Buffer)}
	w.mu.Lock()
	w.subs[s] = struct{}{}
	w.mu.Unlock()
	var once sync.Once
	end := func() {
		once.Do(func() {
			w.mu.Lock()
			delete(w.subs, s)
			close(s.ch)
			w.mu.Unlock()
		})
	}
	stop := context.AfterFunc(ctx, end)
	cancel = func() {
		stop()
		end()
	}
	return s.ch, func() bool { return s.overflow.Swap(false) }, cancel
}

// Read reads the record named name as it is stored now. A record that no
// longer exists (Get's error satisfies NotFound) is an Update with Deleted
// set and no Record; any other error is returned.
func (w *Watch[R]) Read(ctx context.Context, name string) (Update[R], error) {
	r, err := w.spec.Get(ctx, name)
	if err != nil {
		if w.spec.NotFound != nil && w.spec.NotFound(err) {
			return Update[R]{Name: name, Deleted: true}, nil
		}
		return Update[R]{}, err
	}
	deleted := w.spec.Deleted
	if deleted == nil {
		deleted = hasDeleteTime[R]
	}
	return Update[R]{Name: name, Record: r, Deleted: deleted(r)}, nil
}

// matches reports whether name fits the pattern, segment by segment.
func (w *Watch[R]) matches(name string) bool {
	parts := strings.Split(name, "/")
	if len(parts) != len(w.pattern) {
		return false
	}
	for i, p := range w.pattern {
		if parts[i] == "" || (p != "*" && p != parts[i]) {
			return false
		}
	}
	return true
}

// subscribers is how many subscriptions are open.
func (w *Watch[R]) subscribers() int {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return len(w.subs)
}

// hasDeleteTime reports whether r has a message field delete_time that is
// set (AIP-164).
func hasDeleteTime[R proto.Message](r R) bool {
	m := r.ProtoReflect()
	if !m.IsValid() {
		return false
	}
	fd := m.Descriptor().Fields().ByName("delete_time")
	return fd != nil && fd.Message() != nil && m.Has(fd)
}
