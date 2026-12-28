package mqtt_test

import (
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// connectStub connects a device to a stub broker that never reconnects within a test.
func connectStub(t *testing.T, st *stub, s *side) {
	t.Helper()
	d, err := mqtt.Connect(bg, cfg(), mqtt.WithBroker(st.url), mqtt.WithDeviceID("dev-001"),
		mqtt.WithOnEvent(s.ev.add), mqtt.WithStats(&s.stats), mqtt.WithReconnect(time.Minute, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
}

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
