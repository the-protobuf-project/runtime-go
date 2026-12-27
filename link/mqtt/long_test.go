package mqtt_test

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

var (
	longCall = link.Method{ID: 61, Channel: 11, Deadline: 8 * time.Second}
	longPub  = link.Topic{ID: 60, Channel: 10, Acknowledged: true}
)

// ledger counts how often an end took each message.
type ledger struct {
	mu   sync.Mutex
	seen map[uint32]int
}

func (g *ledger) hit(b []byte) {
	g.mu.Lock()
	g.seen[binary.BigEndian.Uint32(b)]++
	g.mu.Unlock()
}

func (g *ledger) count(id uint32) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.seen[id]
}

// body is message id: its number, then bytes that depend on it, 4 to 484 bytes.
func body(id uint32) []byte {
	b := make([]byte, 4+int(id%5)*120)
	binary.BigEndian.PutUint32(b, id)
	for i := 4; i < len(b); i++ {
		b[i] = byte(int(id) + i)
	}
	return b
}

// serveLong installs the handler and the subscriber of the workload on l.
func serveLong(t *testing.T, l link.Link, g *ledger) {
	t.Helper()
	stop, err := link.Serve(l, longCall, func(_ context.Context, q []byte) ([]byte, error) { g.hit(q); return q, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stop)
	sub, err := l.Subscribe(bg, longPub)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for m := range sub {
			g.hit(m.Bytes())
		}
	}()
}

// outcome of one message for its sender.
const (
	ended = iota
	okResult
	lostSession
	otherError
)

// TestLongRun sends 10,000 messages (calls and acknowledged publishes, both
// ways) through the broker while the legs are cut three times and the broker is
// restarted once. Every message that completed OK arrived exactly once; no
// message arrived twice; the others ended UNAVAILABLE or as the spec says.
func TestLongRun(t *testing.T) {
	if testing.Short() {
		t.Skip("the long run")
	}
	b := startBroker(t)
	e := openEnds(t, b, "dev-001", []mqtt.Option{mqtt.WithUnitSize(200)}, []mqtt.Option{mqtt.WithUnitSize(200)})
	atDev, atHost := &ledger{seen: map[uint32]int{}}, &ledger{seen: map[uint32]int{}}
	serveLong(t, e.d, atDev)
	serveLong(t, e.h, atHost)
	const total, perStream = 10000, 2500
	var progress atomic.Int64
	results := make([]atomic.Int32, 4*perStream) // index: stream*perStream+i
	var wg sync.WaitGroup
	for s := 0; s < 4; s++ { // device calls, device publishes, host calls, host publishes
		from := e.d
		if s >= 2 {
			from = e.h
		}
		next := atomic.Int32{}
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := int(next.Add(1)) - 1; i < perStream; i = int(next.Add(1)) - 1 {
					id := uint32(s)<<24 | uint32(i)
					results[s*perStream+i].Store(sendUntilKnown(from, s%2 == 0, id))
					progress.Add(1)
				}
			}()
		}
	}
	cuts := []func(){e.ds.px.Cut, e.hs.px.Cut, e.ds.px.Cut, b.Restart}
	go func() {
		for i, cut := range cuts {
			for progress.Load() < int64((i+1)*total/5) {
				time.Sleep(5 * time.Millisecond)
			}
			cut()
		}
	}()
	wg.Wait()
	time.Sleep(500 * time.Millisecond) // a copy that arrives late would be counted now
	var ok, lost, other int
	for s := 0; s < 4; s++ {
		at := atHost
		if s >= 2 {
			at = atDev
		}
		for i := 0; i < perStream; i++ {
			id := uint32(s)<<24 | uint32(i)
			n := at.count(id)
			switch r := results[s*perStream+i].Load(); {
			case n > 1:
				t.Fatalf("message %#x arrived %d times", id, n)
			case r == okResult && n != 1:
				t.Fatalf("message %#x completed OK and arrived %d times", id, n)
			case r == okResult:
				ok++
			case r == lostSession:
				lost++
			default:
				other++
			}
		}
	}
	t.Logf("long run: messages=%d ok=%d unavailable=%d other=%d duplicates=0 lost_ok=0 device_ups=%d host_ups=%d device_downs=%d host_downs=%d",
		total, ok, lost, other, e.ds.stats.Ups.Load(), e.hs.stats.Ups.Load(), e.ds.stats.Downs.Load(), e.hs.stats.Downs.Load())
	if ok+lost+other != total || e.ds.stats.Downs.Load() < 3 || e.hs.stats.Downs.Load() < 2 {
		t.Fatalf("outcomes %d, downs %d and %d", ok+lost+other, e.ds.stats.Downs.Load(), e.hs.stats.Downs.Load())
	}
}

// sendUntilKnown sends message id once: a send that finds no open session did
// not reach the peer and is made again; any other result is the outcome.
func sendUntilKnown(l link.Link, call bool, id uint32) int32 {
	for {
		c, cancel := context.WithTimeout(bg, 12*time.Second)
		var err error
		if call {
			_, err = link.Call[[]byte, []byte](c, l, longCall, body(id))
		} else {
			err = l.Publish(c, longPub, body(id))
		}
		cancel()
		switch {
		case err == nil:
			return okResult
		case errors.Is(err, link.ErrNotOpen):
			w, stop := context.WithTimeout(bg, 15*time.Second)
			_ = l.WaitOpen(w)
			stop()
		case unavailable(err):
			return lostSession
		default:
			return otherError
		}
	}
}
