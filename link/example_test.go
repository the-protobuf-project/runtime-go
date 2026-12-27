package link_test

import (
	"context"
	"fmt"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

// Example is a program that talks to a device over UDP: it opens a link, waits for
// the session, subscribes to the readings and sets the interval. Connect owns the
// socket, so Close ends everything. It is compiled, not run: no device answers.
func Example() {
	ctx := context.Background()
	l, err := udp.Connect(ctx, "192.0.2.7:4000", link.NewConfig())
	if err != nil {
		return
	}
	defer l.Close()
	if l.WaitOpen(ctx) != nil {
		return
	}
	readings, _ := link.Subscribe[[]byte](ctx, l, link.Topic{ID: 32, Channel: 1})
	for r := range readings {
		fmt.Println(string(r))
	}
	interval := link.Method{ID: 33, Channel: 2, Deadline: 2 * time.Second}
	got, err := link.Call[[]byte, []byte](ctx, l, interval, []byte("2000"))
	fmt.Println(string(got), err)
}

// twoLinks opens the two ends of a wire in memory, the way a test runs two links
// against each other without a socket, and waits for the session.
func twoLinks(ctx context.Context) (link.Link, link.Link, func()) {
	w := memory.NewWire()
	cfg := link.NewConfig(link.WithNames(link.Names{Count: 3}, 0)) // the ids 32, 33 and 34 exist
	a, errA := memory.Connect(ctx, w.A(), cfg)
	b, errB := memory.Connect(ctx, w.B(), cfg)
	if errA != nil || errB != nil {
		panic(fmt.Sprint(errA, errB))
	}
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx); err != nil {
			panic(err)
		}
	}
	return a, b, func() { _ = a.Close(); _ = b.Close(); w.Close() }
}

// A call: one side serves a method, the other calls it. The deadline of the context
// is the deadline of the REQUEST on the wire.
func ExampleCall() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, b, closeAll := twoLinks(ctx)
	defer closeAll()
	interval := link.Method{ID: 33, Channel: 2}
	stop, _ := link.Serve[[]byte, []byte](b, interval, func(_ context.Context, q []byte) ([]byte, error) {
		return append([]byte("interval now "), q...), nil
	})
	defer stop()
	got, err := link.Call[[]byte, []byte](ctx, a, interval, []byte("2000 ms"))
	fmt.Println(string(got), err)
	// Output: interval now 2000 ms <nil>
}

// A topic: subscribe first, then publish. The subscription is local; a publish with
// no subscriber is answered NO_HANDLER, and a best-effort publish is lost silently.
func ExampleSubscribe() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, b, closeAll := twoLinks(ctx)
	defer closeAll()
	reading := link.Topic{ID: 32, Channel: 1, Acknowledged: true}
	readings, _ := link.Subscribe[[]byte](ctx, b, reading)
	_ = link.Publish(ctx, a, reading, []byte("21.50"))
	fmt.Println(string(<-readings))
	// Output: 21.50
}

// A stream: the callee sends three items and the caller reads them, each taken one
// grants room for the next (spec.md section 7.7); the call ends when the handler returns.
func ExampleCallServerStream() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a, b, closeAll := twoLinks(ctx)
	defer closeAll()
	replay := link.Method{ID: 34, Channel: 3}
	stop, _ := link.ServeServerStream[[]byte, []byte](b, replay, func(ctx context.Context, _ []byte, out *link.Sender[[]byte]) error {
		for _, v := range []string{"21.40", "21.45", "21.50"} {
			if err := out.Send(ctx, []byte(v)); err != nil {
				return err
			}
		}
		return nil
	})
	defer stop()
	st, _ := link.CallServerStream[[]byte, []byte](ctx, a, replay, []byte("3"))
	defer st.Close()
	for item, err := range st.All(ctx) {
		fmt.Println(string(item), err)
	}
	// Output:
	// 21.40 <nil>
	// 21.45 <nil>
	// 21.50 <nil>
}
