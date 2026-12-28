package linktelemetry_test

import (
	"context"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	linktelemetry "github.com/the-protobuf-project/runtime-go/link/telemetry"
	"github.com/the-protobuf-project/runtime-go/link/trace"
	"github.com/the-protobuf-project/runtime-go/telemetry"
	"github.com/the-protobuf-project/runtime-go/telemetry/recorder"
)

// benchCall is the call of the benchmarks of the link module (12 bytes, memory pair), with an adapter at both ends when s is not nil.
func benchCall(b *testing.B, s *telemetry.Signals) {
	var ad *linktelemetry.Adapter
	opts := []link.Option{link.WithNames(link.Names{Count: 40}, 0)}
	if s != nil {
		ad = linktelemetry.New(*s, "memory", nil)
		defer ad.Close()
		opts = append(opts, link.WithTrace(ad, trace.DefaultMask))
	}
	w := memory.NewWire()
	defer w.Close()
	ctx := context.Background()
	a, err := memory.Connect(ctx, w.A(), link.NewConfig(opts...))
	if err != nil {
		b.Fatal(err)
	}
	defer a.Close()
	c, err := memory.Connect(ctx, w.B(), link.NewConfig(opts...))
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	for _, l := range []link.Link{a, c} {
		if err := l.WaitOpen(ctx); err != nil {
			b.Fatal(err)
		}
	}
	m := link.Method{ID: 40, Channel: 3}
	stop, err := c.Serve(m, func(_ context.Context, r link.Request) (any, error) { return r.Bytes(), nil })
	if err != nil {
		b.Fatal(err)
	}
	defer stop()
	req, out := make([]byte, 12), []byte(nil)
	for range 200 {
		_ = a.Call(ctx, m, req, &out)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := a.Call(ctx, m, req, &out); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if ad != nil {
		b.ReportMetric(float64(ad.Dropped())/float64(b.N), "dropped/op")
	}
}

// BenchmarkCallTraceOff is the call with no hook.
func BenchmarkCallTraceOff(b *testing.B) { benchCall(b, nil) }

// BenchmarkCallAdapter is the call with an adapter at each end, on the recorder of the telemetry module as the
// Signals, so that the cost is the adapter's and not an SDK's.
func BenchmarkCallAdapter(b *testing.B) {
	s := recorder.New().Signals()
	benchCall(b, &s)
}
