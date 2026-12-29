package cells

import (
	"runtime"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link/codec/protobuf"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/clock"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/stats"
	"google.golang.org/protobuf/proto"
)

// The batches of benchmarks-method.md, section 4: operations are timed in batches of 1000, at least 100
// batches in a run, and the value is the p50 of the batches divided by 1000.
const (
	batchOps  = 1000
	batches   = 100
	codecRuns = 7
)

// message returns the message that a case encodes and decodes: the request of the echo, or the item of a stream.
func message(c Case) proto.Message {
	data := fill(c.N)
	if c.Kind == Echo {
		return &benchv1.EchoDataRequest{Data: data}
	}
	return &benchv1.FeedItemsResponse{Seq: 1000, Data: data}
}

// operations returns one encode and one decode of the message of c, and its encoded size: through the codec of
// the generated layer (the protobuf codec of the link) when generated is true, else through the plain library.
func operations(c Case, generated bool) (enc, dec func(), size int) {
	m := message(c)
	marshal, unmarshal := proto.Marshal, func(b []byte, v proto.Message) error { return proto.Unmarshal(b, v) }
	if generated {
		marshal = func(v proto.Message) ([]byte, error) { return protobuf.Codec.Marshal(v) }
		unmarshal = func(b []byte, v proto.Message) error { return protobuf.Codec.Unmarshal(b, v) }
	}
	wire, err := marshal(m)
	if err != nil {
		panic(err) // a message of this size always encodes
	}
	enc = func() { _, _ = marshal(m) }
	dec = func() { _ = unmarshal(wire, m.ProtoReflect().New().Interface()) }
	return enc, dec, len(wire)
}

// batchP50 times batches of batchOps calls of op and returns the p50 of the batches in nanoseconds per call.
func batchP50(op func()) float64 {
	out := make([]float64, batches)
	for i := range out {
		t0 := clock.Now()
		for j := 0; j < batchOps; j++ {
			op()
		}
		out[i] = float64(t0.Since().Nanoseconds()) / batchOps
	}
	return stats.Percentile(stats.Sorted(out), 0.5)
}

// CodecBatches returns the nanoseconds of one encode and of one decode of the message of c, as in [operations].
func CodecBatches(c Case, generated bool) (encodeNS, decodeNS float64) {
	enc, dec, _ := operations(c, generated)
	return batchP50(enc), batchP50(dec)
}

// CodecEntry measures the layer codec of one case: seven runs of [CodecBatches] on the plain protobuf library, and
// the allocations of an encode and a decode together. The entry has no round trip; template has the identity.
func CodecEntry(template report.Entry, c Case) report.Entry {
	e := template
	e.Valid, e.Warm, e.Runs, e.CallsPerRun = true, true, codecRuns, batches*batchOps
	enc, dec, size := operations(c, false)
	e.RequestBytes, e.ReplyBytes, e.WarmupCalls = size, size, 20*batchOps
	batchP50(enc) // warm-up, discarded
	batchP50(dec)
	var es, ds []float64
	for i := 0; i < codecRuns; i++ {
		es, ds = append(es, batchP50(enc)), append(ds, batchP50(dec))
	}
	e.EncodeNS, e.DecodeNS = stats.Summarize(es), stats.Summarize(ds)
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	for i := 0; i < batchOps; i++ {
		enc()
		dec()
	}
	runtime.ReadMemStats(&b)
	n, by := float64(b.Mallocs-a.Mallocs)/batchOps, float64(b.TotalAlloc-a.TotalAlloc)/batchOps
	e.Allocs, e.AllocBytes, e.AllocMethod = &n, &by, "runtime.MemStats: one encode and one decode"
	sp := stats.SpreadPct(e.EncodeNS)
	e.SpreadPct = &sp
	e.Notes = append(e.Notes, "codec layer: google.golang.org/protobuf called directly; no link, no round trip")
	return e
}
