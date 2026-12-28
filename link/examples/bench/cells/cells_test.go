package cells

import (
	"bytes"
	"context"
	"testing"
	"time"

	benchv1 "example.test/gen/tpp/bench/v1"
	"github.com/the-protobuf-project/runtime-go/link"
	device "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/device/link"
	host "github.com/the-protobuf-project/runtime-go/link/examples/bench/generated/host/link"
	"github.com/the-protobuf-project/runtime-go/link/examples/bench/report"
	"github.com/the-protobuf-project/runtime-go/link/memory"
	"google.golang.org/protobuf/proto"
)

func TestParseCase(t *testing.T) {
	for name, want := range map[string]Case{"echo.8": {Kind: Echo, N: 8}, "feed.200": {Kind: Feed, N: 200}, "sink.0": {Kind: Sink},
		"echo.12.reading250": {Kind: Echo, N: 12, Reading: true}} {
		got, err := ParseCase(name)
		if err != nil || got != want || got.Name() != name {
			t.Errorf("ParseCase(%q) = %+v, %v; name %q", name, got, err, got.Name())
		}
	}
	for _, bad := range []string{"", "echo", "echo.x", "echo.1025", "echo.-1", "pub.8", "feed.12.reading250", "echo.8.reading250", "echo.12.other", "echo.1.2.3"} {
		if _, err := ParseCase(bad); err == nil {
			t.Errorf("ParseCase(%q) was accepted", bad)
		}
	}
}

func TestBytesAndItemsOfACase(t *testing.T) {
	if (Case{Kind: Echo, N: 12}).BytesPerOp() != 24 || (Case{Kind: Feed, N: 200}).BytesPerOp() != 200000 || (Case{Kind: Echo}).ItemsPerOp() != 0 || (Case{Kind: Sink}).ItemsPerOp() != Items {
		t.Error("an echo counts both ways, a stream one way, and only a stream has items")
	}
}

func TestItemBytesParseBackAndMatchTheEncodedSize(t *testing.T) {
	for _, n := range []int{0, 8, 200, 1024} {
		items := ItemBytes(5, n)
		for i, b := range items {
			seq, dl, err := ParseItem(b)
			if err != nil || seq != int32(i) || dl != n {
				t.Errorf("n %d item %d: seq %d, len %d, %v", n, i, seq, dl, err)
			}
		}
	}
	// benchmarks.md, section 3: an item of 8 data bytes is 15 bytes, of 1024 data bytes 1032 (with a seq that is not 0).
	if b := ItemBytes(1001, 8)[1000]; len(b) != 15 {
		t.Errorf("an item with 8 data bytes is %d bytes, want 15", len(b))
	}
	if b := ItemBytes(1001, 1024)[1000]; len(b) != 1032 {
		t.Errorf("an item with 1024 data bytes is %d bytes, want 1032", len(b))
	}
}

func TestParseRequestsAndReplies(t *testing.T) {
	b, _ := proto.Marshal(&benchv1.FeedItemsRequest{Count: 1000, DataLen: 200})
	if c, n, err := ParseFeedRequest(b); err != nil || c != 1000 || n != 200 {
		t.Errorf("feed request: %d, %d, %v", c, n, err)
	}
	if c, tot, err := ParseSinkResponse(SinkResponse(1000, 200000)); err != nil || c != 1000 || tot != 200000 {
		t.Errorf("sink response: %d, %d, %v", c, tot, err)
	}
	if _, _, err := ParseItem([]byte{0x0d, 1}); err == nil {
		t.Error("a truncated item was accepted")
	}
	if len(RawRequest(12)) != 14 {
		t.Errorf("the encoded request of echo.12 is %d bytes, want 14", len(RawRequest(12)))
	}
}

// pair joins a host and a device over memory with the tables of the generated code.
func pair(t *testing.T, raw bool) (h, d link.Link) {
	t.Helper()
	w := memory.NewWire()
	t.Cleanup(func() { _ = w.Close() })
	hc, dc := host.Config(link.NewConfig(link.WithMaxPacket(244), link.WithChannels(5))), device.Config(link.NewConfig(link.WithMaxPacket(244), link.WithChannels(5)))
	if raw {
		hc.Codecs, dc.Codecs = []link.Codec{link.Raw}, []link.Codec{link.Raw}
	}
	var err error
	if h, err = memory.Connect(context.Background(), w.A(), hc); err != nil {
		t.Fatal(err)
	}
	if d, err = memory.Connect(context.Background(), w.B(), dc); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.WaitOpen(ctx); err != nil {
		t.Fatal(err)
	}
	return h, d
}

func TestEveryOperationRunsAtBothLayersAgainstItsDevice(t *testing.T) {
	for _, raw := range []bool{false, true} {
		h, d := pair(t, raw)
		serve, ops := ServeGen, []func(link.Link, int) func(context.Context) (time.Duration, error){EchoGen, FeedGen, SinkGen}
		if raw {
			serve, ops = ServeRaw, []func(link.Link, int) func(context.Context) (time.Duration, error){EchoRaw, FeedRaw, SinkRaw}
		}
		stop, err := serve(d)
		if err != nil {
			t.Fatal(err)
		}
		before := Handled.Load()
		for i, mk := range ops {
			for _, n := range []int{0, 12, 1024} {
				op := mk(h, n)
				for k := 0; k < 3; k++ {
					first, err := op(context.Background())
					if err != nil {
						t.Fatalf("raw %v op %d n %d: %v", raw, i, n, err)
					}
					if (i == 1) != (first > 0) {
						t.Errorf("raw %v op %d: first-item time %v (only a server stream has one)", raw, i, first)
					}
				}
			}
		}
		if got := Handled.Load() - before; got != 27 {
			t.Errorf("raw %v: the device served %d operations, want 27", raw, got)
		}
		stop()
		h.Close()
		d.Close()
	}
}

func TestCodecEntryHasTimesAndAllocationsAndNoRoundTrip(t *testing.T) {
	e := CodecEntry(report.Entry{Case: "echo.128", Layer: "codec", Transport: "none", Label: "host"}, Case{Kind: Echo, N: 128})
	if e.EncodeNS == nil || e.DecodeNS == nil || e.EncodeNS.Median <= 0 || e.DecodeNS.Median <= 0 || e.P50 != nil || e.Allocs == nil || *e.Allocs < 1 {
		t.Fatalf("encode %v, decode %v, p50 %v, allocs %v", e.EncodeNS, e.DecodeNS, e.P50, e.Allocs)
	}
	if e.RequestBytes != 131 || !e.Valid {
		t.Errorf("request bytes %d (benchmarks.md says 131), valid %v", e.RequestBytes, e.Valid)
	}
	enc, dec := CodecBatches(Case{Kind: Feed, N: 8}, true)
	if enc <= 0 || dec <= 0 {
		t.Errorf("generated codec: %v, %v", enc, dec)
	}
	if !bytes.Equal(fill(3), []byte{1, 2, 3}) {
		t.Error("the data pattern changed")
	}
}
