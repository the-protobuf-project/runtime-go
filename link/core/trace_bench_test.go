package core

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// benchPublish sends acknowledged publishes of 12 bytes between two cores and moves the units by hand: the engine path with
// nothing of the link layer. It reports the events of each publish, so that a run with a hook gives ns per event as
// (ns/op with hook - ns/op without) / events/op.
func benchPublish(b *testing.B, hook trace.Tracer, mask trace.Mask) {
	w := newTracedWired(b, defaultFacts(), hook, mask)
	payload := make([]byte, 12)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := w.a.Publish(1, 32, true, payload, w.now); err != nil {
			b.Fatal(err)
		}
		w.pump(b)
	}
	if h, ok := hook.(*empty); ok {
		b.ReportMetric(float64(h.n)/float64(b.N), "events/op")
	}
}

// BenchmarkPublishTraceOff is the engine with no hook.
func BenchmarkPublishTraceOff(b *testing.B) { benchPublish(b, nil, 0) }

// BenchmarkPublishTraceEmptyHook is the engine with a hook that does nothing, on the default groups.
func BenchmarkPublishTraceEmptyHook(b *testing.B) { benchPublish(b, &empty{}, trace.DefaultMask) }

// BenchmarkPublishTracePackets is the engine with an empty hook and the packet events too.
func BenchmarkPublishTracePackets(b *testing.B) { benchPublish(b, &empty{}, trace.AllMask) }
