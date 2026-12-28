package link_test

import (
	"context"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// counted is a hook that does nothing but count; it is the empty hook of tracing.md section 3.
type counted struct{ n int }

func (c *counted) Trace(trace.Event) { c.n++ }

// benchCall is a call of 12 bytes and its reply over a memory pair, the loop of the budget of tracing.md section 3.
func benchCall(b *testing.B, opts ...link.Option) {
	w := memory.NewWire()
	defer w.Close()
	a, err := memory.Connect(context.Background(), w.A(), cfg(opts...)) // not newPair: its leak check does not fit a benchmark
	if err != nil {
		b.Fatal(err)
	}
	defer a.Close()
	bb, err := memory.Connect(context.Background(), w.B(), cfg(opts...))
	if err != nil {
		b.Fatal(err)
	}
	defer bb.Close()
	c := ctx(b)
	for _, l := range []link.Link{a, bb} {
		if err := l.WaitOpen(c); err != nil {
			b.Fatal(err)
		}
	}
	stop, err := bb.Serve(method, func(_ context.Context, r link.Request) (any, error) { return r.Bytes(), nil })
	if err != nil {
		b.Fatal(err)
	}
	defer stop()
	req := make([]byte, 12)
	var out []byte
	for range 200 { // warm up
		_ = a.Call(c, method, req, &out)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := a.Call(c, method, req, &out); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCallTraceOff is the call with no hook: the baseline.
func BenchmarkCallTraceOff(b *testing.B) { benchCall(b) }

// BenchmarkCallTraceEmptyHook is the call with a hook that does nothing, on the default groups.
func BenchmarkCallTraceEmptyHook(b *testing.B) {
	h := &counted{}
	benchCall(b, link.WithTrace(h, trace.DefaultMask))
}

// BenchmarkCallTraceRecorder is the call with the recorder of this package at both ends of the pair.
func BenchmarkCallTraceRecorder(b *testing.B) {
	benchCall(b, link.WithTrace(trace.NewRecorder(1000, nil), trace.DefaultMask))
}

// BenchmarkCallTraceAllGroups is the call with an empty hook and the packets on as well.
func BenchmarkCallTraceAllGroups(b *testing.B) {
	h := &counted{}
	benchCall(b, link.WithTrace(h, trace.AllMask))
}
