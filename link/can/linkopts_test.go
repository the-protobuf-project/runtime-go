package can_test

import (
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// A setting out of its range is refused with INVALID_ARGUMENT by Use and by Connect; no transport comes up
// and no frame is sent (spec.md 4.8).
func TestOutOfRangeSettingsAreRefused(t *testing.T) {
	ids := can.WithIDs(0x100, 0x101)
	for name, opts := range map[string][]can.Option{
		"unit size 23":              {ids, can.WithUnitSize(23)},
		"unit size 65536":           {ids, can.WithUnitSize(65536)},
		"BS 256":                    {ids, can.WithBlockSize(256)},
		"BS -1":                     {ids, can.WithBlockSize(-1)},
		"STmin 128":                 {ids, can.WithSTmin(128)},
		"STmin 241 (a wire code)":   {ids, can.WithSTmin(241)},
		"TX_DL 12 on classic":       {ids, can.WithTXDL(12)},
		"TX_DL 7":                   {ids, can.WithTXDL(7)},
		"TX_DL 10 on FD":            {ids, can.WithFD(true), can.WithTXDL(10)},
		"TX_DL 72 on FD":            {ids, can.WithFD(true), can.WithTXDL(72)},
		"priority 8":                {can.WithFixed(1, 2, 8, 6)},
		"peer priority 8":           {can.WithFixed(1, 2, 6, 8)},
		"address 256":               {can.WithFixed(256, 2, 6, 6)},
		"peer address 256":          {can.WithFixed(1, 256, 6, 6)},
		"own address is the peer's": {can.WithFixed(5, 5, 6, 6)},
		"tx equals rx":              {can.WithIDs(0x100, 0x100)},
		"11-bit identifier 0x800":   {can.WithIDs(0x800, 0x101)},
		"29-bit identifier 2^29":    {can.WithIDs(0x20000000, 0x101), can.WithExtended()},
		"no identifiers":            {can.WithUnitSize(244)},
		"max_packet 19":             {ids, can.WithMaxPacket(19)},
		"max_packet 65532":          {ids, can.WithMaxPacket(65532)},
		"hand-over 0":               {ids, can.WithHandOver(0)},
		"hand-over -1":              {ids, can.WithHandOver(-1)},
		"hand-over 65":              {ids, can.WithHandOver(65)},
		"recovery wait 500 ms":      {ids, can.WithRecovery(500*time.Millisecond, time.Minute)},
		"recovery longest below":    {ids, can.WithRecovery(2*time.Second, time.Second)},
	} {
		bus := sim.NewBus(500000, sim.WithImmediate(), sim.WithRecording())
		n := bus.Node()
		if l, err := can.Use(n, cfg(), opts...); !errors.Is(err, link.ErrInvalidArgument) || l != nil {
			t.Errorf("%s: Use gave %v, %v", name, l, err)
		}
		if l, err := can.Connect(bg, "udp:127.0.0.1:1,127.0.0.1:2", cfg(), opts...); !errors.Is(err, link.ErrInvalidArgument) || l != nil {
			t.Errorf("%s: Connect gave %v, %v", name, l, err)
		}
		time.Sleep(time.Millisecond)
		if len(bus.Frames()) != 0 {
			t.Errorf("%s: a frame was sent", name)
		}
	}
}

// Settings at the edge of their ranges are taken, and the facts are what 4.8 says: no Integrity, no Reliable.
func TestSettingsAtTheEdgesAreTakenAndTheFactsAreRefusedByName(t *testing.T) {
	for _, opts := range [][]can.Option{
		{can.WithUnitSize(24), can.WithBlockSize(255), can.WithSTmin(127)},
		{can.WithUnitSize(65535), can.WithBlockSize(0), can.WithSTmin(0), can.WithMaxPacket(65531)},
		{can.WithFD(false), can.WithTXDL(8)},
		{can.WithFD(true), can.WithTXDL(64), can.WithHandOver(64)},
		{can.WithHandOver(1)},
		{can.WithRecovery(time.Second, time.Second)},
	} {
		n := sim.NewBus(500000, sim.WithImmediate()).Node()
		l, err := can.Use(n, cfg(link.WithMaxPacket(20)), append([]can.Option{can.WithIDs(0x7FF, 0)}, opts...)...)
		if err != nil {
			t.Errorf("%v", err)
			continue
		}
		_ = l.Close()
	}
	for _, bit := range []transport.Bits{transport.Reliable, transport.Integrity | transport.Ordered, transport.Reliable | transport.Ordered} {
		n := sim.NewBus(500000, sim.WithImmediate()).Node()
		l, err := can.Use(n, cfg(), can.WithIDs(1, 2), can.WithRequire(bit))
		if l != nil {
			_ = l.Close()
		}
		var me *transport.MissingError
		if bit&(transport.Reliable) != 0 && (!errors.Is(err, link.ErrUnsupported) || !errors.As(err, &me)) {
			t.Errorf("require %v: %v", bit, err)
		}
	}
	// a classic controller cannot carry an FD link
	n := sim.NewBus(500000, sim.WithImmediate()).Node()
	n.SetCaps(0)
	if _, err := can.Use(n, cfg(), can.WithIDs(1, 2), can.WithFD(true)); !errors.Is(err, link.ErrUnsupported) {
		t.Errorf("FD on a classic controller: %v", err)
	}
	if _, err := can.Use(nil, cfg(), can.WithIDs(1, 2)); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("no port: %v", err)
	}
}
