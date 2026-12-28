package trace_test

import (
	"context"
	"fmt"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// A recorder folds the events of one end into one record for each call; the hook is set with link.WithTrace.
func ExampleRecorder() {
	rec := trace.NewRecorder(100, nil) // keeps the newest 100 finished records
	names := link.WithNames(link.Names{Count: 40}, 0)
	w := memory.NewWire()
	defer w.Close()
	ctx := context.Background()
	a, _ := memory.Connect(ctx, w.A(), link.NewConfig(names, link.WithTrace(rec, trace.DefaultMask)))
	b, _ := memory.Connect(ctx, w.B(), link.NewConfig(names))
	defer a.Close()
	defer b.Close()
	_ = a.WaitOpen(ctx)
	_ = b.WaitOpen(ctx)
	m := link.Method{ID: 40, Channel: 3}
	stop, _ := b.Serve(m, func(_ context.Context, r link.Request) (any, error) { return r.Bytes(), nil })
	defer stop()
	var out []byte
	_ = a.Call(ctx, m, []byte("ping"), &out)
	for _, r := range rec.Finished() {
		status, _ := r.Status()
		fmt.Printf("call %d: status %d, %d bytes out, %d bytes back, %d packets retransmitted\n",
			r.CallID, status, r.RequestBytes(), r.ReplyBytes(), r.Retransmissions())
	}
	// Output: call 1: status 0, 4 bytes out, 4 bytes back, 0 packets retransmitted
}
