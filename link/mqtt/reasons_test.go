package mqtt_test

import (
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// connectStub connects a device to a stub broker that never reconnects within a test.
func connectStub(t *testing.T, st *stub, s *side) {
	t.Helper()
	d, err := mqtt.Connect(bg, cfg(), stubOpts(st, s, mqtt.WithDeviceID("dev-001"))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
}

// listenStub starts a host on a stub broker that never reconnects within a test.
func listenStub(t *testing.T, st *stub, s *side, extra ...mqtt.Option) {
	t.Helper()
	h, err := mqtt.Listen(bg, cfg(), stubOpts(st, s, extra...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
}

func stubOpts(st *stub, s *side, extra ...mqtt.Option) []mqtt.Option {
	return append([]mqtt.Option{mqtt.WithBroker(st.url), mqtt.WithOnEvent(s.ev.add), mqtt.WithStats(&s.stats),
		mqtt.WithReconnect(time.Minute, time.Minute)}, extra...)
}

// noWildcard is a CONNACK property: Wildcard Subscription Available 0.
var noWildcard = []byte{0x28, 0x00}

// TestReceiveMaximumZero: a CONNACK with a Receive Maximum of 0 is answered with
// DISCONNECT 0x82 and no SUBSCRIBE (the broker is a stub: mochi-mqtt cannot send it).
// The stub reads whole packets, so a CONNECT or a PINGREQ before the DISCONNECT, or
// a DISCONNECT that TCP cut in two reads, cannot be taken for it.
func TestReceiveMaximumZero(t *testing.T) {
	st := startStub(t, connack(0x21, 0x00, 0x00, 0x24, 0x01)) // Receive Maximum 0, Maximum QoS 1
	s := &side{}
	connectStub(t, st, s)
	if d := st.wait(t, pktDisconnect); d.reason() != 0x82 {
		t.Fatalf("DISCONNECT with reason code %#02x, want 0x82", d.reason())
	}
	eventually(t, "the refusal", func() bool { return s.ev.count(mqtt.EventRefused, 0x82) == 1 })
	if _, sent := st.find(pktSubscribe); sent {
		t.Fatal("a SUBSCRIBE after a Receive Maximum of 0")
	}
	if s.stats.Ups.Load() != 0 {
		t.Fatal("transport up with a Receive Maximum of 0")
	}
}

// TestNoWildcardForAHostWithoutAList: the CONNACK says Wildcard Subscription Available 0
// and the host has no list of devices: no SUBSCRIBE, DISCONNECT 0x00, the application is told 0xA2.
func TestNoWildcardForAHostWithoutAList(t *testing.T) {
	st := startStub(t, connack(noWildcard...))
	s := &side{}
	listenStub(t, st, s)
	if d := st.wait(t, pktDisconnect); d.reason() != 0x00 {
		t.Fatalf("DISCONNECT with reason code %#02x, want 0x00", d.reason())
	}
	eventually(t, "the refusal 0xA2", func() bool { return s.ev.count(mqtt.EventRefused, 0xA2) == 1 })
	if _, sent := st.find(pktSubscribe); sent {
		t.Fatal("a SUBSCRIBE although the wildcard is not available")
	}
	if s.stats.Ups.Load() != 0 {
		t.Fatal("transport up without the wildcard")
	}
}

// TestNoWildcardForAHostWithAList: the same CONNACK is no obstacle to a host that lists its devices.
func TestNoWildcardForAHostWithAList(t *testing.T) {
	st := startStub(t, connack(noWildcard...))
	s := &side{}
	listenStub(t, st, s, mqtt.WithDevices("dev-001"))
	eventually(t, "transport up", func() bool { return s.stats.Ups.Load() == 1 })
	if _, sent := st.find(pktSubscribe); !sent || s.ev.count(mqtt.EventRefused, -1) != 0 {
		t.Fatal("the host with a list did not subscribe to its device")
	}
}

// TestUnitBelowTwentyIsTold0x95: a Maximum Packet Size of 50 leaves U below 20; the
// connection ends with DISCONNECT 0x00 and the application is told 0x95.
func TestUnitBelowTwentyIsTold0x95(t *testing.T) {
	st := startStub(t, connack(0x27, 0x00, 0x00, 0x00, 0x32))
	s := &side{}
	connectStub(t, st, s)
	if d := st.wait(t, pktDisconnect); d.reason() != 0x00 {
		t.Fatalf("DISCONNECT with reason code %#02x, want 0x00", d.reason())
	}
	eventually(t, "the refusal 0x95", func() bool { return s.ev.count(mqtt.EventRefused, 0x95) == 1 })
	if s.stats.Ups.Load() != 0 {
		t.Fatal("transport up with U below 20")
	}
}

// TestZeroLengthPublish: a PUBLISH with no payload is delivered as a unit of zero
// length or ignored and counted (this binding delivers: Link drops it as EMPTY_FRAME);
// it is acknowledged either way and the connection stays up.
func TestZeroLengthPublish(t *testing.T) {
	st := startStub(t, connack())
	s := &side{}
	connectStub(t, st, s)
	eventually(t, "transport up", func() bool { return s.stats.Ups.Load() == 1 })
	topic := "tpp/link/dev-001/to-device"
	pub := append([]byte{0x32, byte(2 + len(topic) + 3), 0x00, byte(len(topic))}, topic...)
	st.send(t, append(pub, 0x00, 0x07, 0x00)) // packet identifier 7, no properties, no payload
	if a := st.wait(t, pktPuback); len(a.body) < 2 || a.body[0] != 0x00 || a.body[1] != 0x07 {
		t.Fatalf("PUBACK % X, want one for packet identifier 7", a.body)
	}
	if n := s.stats.Received.Load() + s.stats.Ignored.Load(); n != 1 {
		t.Fatalf("the unit was neither delivered nor counted as ignored: %d", n)
	}
	time.Sleep(100 * time.Millisecond)
	if _, ended := st.find(pktDisconnect); ended || s.stats.Downs.Load() != 0 {
		t.Fatal("a zero-length PUBLISH ended the connection")
	}
}
