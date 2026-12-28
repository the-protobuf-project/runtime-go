package linktelemetry

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/telemetry"
)

// QueueSize is the number of events the adapter holds for its worker.
const QueueSize = 4096

// Adapter turns the events of a link into operations of the observer of the
// component "link". It is a [trace.Tracer]; use it as the hook of link.WithTrace.
type Adapter struct {
	obs       *telemetry.Observer
	gauge     telemetry.Gauge
	transport string
	names     func(id uint16) string
	in        chan trace.Event
	drops     atomic.Uint64
	closed    atomic.Bool
	stop      chan struct{}
	done      chan struct{}
	once      sync.Once

	// the worker's
	ops      *table
	reported uint64
	baseWall time.Time
	baseNs   int64
}

// New returns an Adapter that reports through s, with transport as the backend
// label of its spans ("udp", "mqtt") and names, if it is not nil, as the lookup
// of the full name of a method or topic id from the generated table; an id it
// does not know is "id:N". It starts the worker; [Adapter.Close] stops it. The
// events must come from links of this program: their AtNs is [trace.Now].
func New(s telemetry.Signals, transport string, names func(id uint16) string) *Adapter {
	a := newAdapter(s, transport, names)
	go a.run()
	return a
}

func newAdapter(s telemetry.Signals, transport string, names func(id uint16) string) *Adapter {
	a := &Adapter{obs: s.Observer("link"), transport: transport, names: names, in: make(chan trace.Event, QueueSize),
		stop: make(chan struct{}), done: make(chan struct{}), ops: newTable(), baseWall: time.Now(), baseNs: trace.Now()}
	if s.Meter != nil {
		a.gauge = s.Meter.Gauge("link.trace.dropped", telemetry.WithDescription("Trace events the adapter dropped"),
			telemetry.WithUnit("{event}"))
	}
	return a
}

// Trace implements [trace.Tracer]. It never blocks: a full queue drops the
// event and counts it, and so does an adapter that was closed.
func (a *Adapter) Trace(e trace.Event) {
	if a.closed.Load() {
		return
	}
	select {
	case a.in <- e:
	default:
		a.drops.Add(1)
	}
}

// Dropped is the number of events lost because the queue was full. The worker
// also reports it as the gauge link.trace.dropped when it grows.
func (a *Adapter) Dropped() uint64 { return a.drops.Load() }

// Close stops the worker after it has handled what was queued, and finishes every
// operation still open as [telemetry.OutcomeClosed]. It is safe to call twice.
func (a *Adapter) Close() {
	a.once.Do(func() {
		a.closed.Store(true)
		close(a.stop)
	})
	<-a.done
}

func (a *Adapter) run() {
	defer close(a.done)
	for {
		select {
		case e := <-a.in:
			a.handle(e)
		case <-a.stop:
			for {
				select {
				case e := <-a.in:
					a.handle(e)
				default:
					a.ops.closeAll(telemetry.OutcomeClosed)
					a.report()
					return
				}
			}
		}
	}
}

// report sets the gauge of the dropped events when it grew.
func (a *Adapter) report() {
	if d := a.drops.Load(); a.gauge != nil && d != a.reported {
		a.reported = d
		a.gauge.Set(context.Background(), float64(d), telemetry.Labels{"component": "link", "backend": a.transport})
	}
}

// wall is the wall-clock time of a stamp of trace.Now, from the pair read at New.
func (a *Adapter) wall(atNs int64) time.Time { return a.baseWall.Add(time.Duration(atNs - a.baseNs)) }
