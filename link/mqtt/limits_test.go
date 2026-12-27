package mqtt_test

import (
	"context"
	"errors"
	"testing"
	"time"

	paho "github.com/eclipse/paho.golang/paho"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

var echo = link.Method{ID: 41, Channel: 3}

// TestSmallMaximumPacketSizeOfTheBroker: U follows the CONNACK, no PUBLISH is above
// the broker's limit, and a message larger than U is fragmented by Link.
func TestSmallMaximumPacketSizeOfTheBroker(t *testing.T) {
	const mps = 120
	b := startBroker(t, "-max-packet", "120")
	e := openEnds(t, b, "dev-001", nil, nil)
	devU, _ := mqtt.UnitSize(mqtt.DefaultUnitSize, mps, len("tpp/link/dev-001/from-device"), 1)
	hostU, _ := mqtt.UnitSize(mqtt.DefaultUnitSize, mps, len("tpp/link/")+mqtt.MaxDeviceID+len("/to-device"), 1)
	if devU != 85 || hostU >= devU {
		t.Fatalf("U of the device %d, of the host %d", devU, hostU)
	}
	stop, _ := link.Serve(e.h, echo, func(ctx context.Context, q []byte) ([]byte, error) { return q, nil })
	defer stop()
	big := make([]byte, 600)
	for i := range big {
		big[i] = byte(i)
	}
	c, cancel := context.WithTimeout(bg, 10*time.Second)
	defer cancel()
	got, err := link.Call[[]byte, []byte](c, e.d, echo, big)
	if err != nil || len(got) != len(big) {
		t.Fatalf("a call of 600 bytes: %d bytes, %v", len(got), err)
	}
	for who, s := range map[string]struct {
		s *side
		u int
	}{"device": {e.ds, devU}, "host": {e.hs, hostU}} {
		s.s.w.mu.Lock()
		for _, p := range s.s.w.Pubs {
			if len(p.Payload) > s.u {
				t.Fatalf("%s: a unit of %d bytes, U is %d", who, len(p.Payload), s.u)
			}
		}
		s.s.w.mu.Unlock()
	}
	if e.d.Counters().Get(core.PacketsOut) < 8 {
		t.Fatalf("a message of 600 bytes in units of 85 bytes was not fragmented: %d packets", e.d.Counters().Get(core.PacketsOut))
	}
}

// TestUnitBelowTwentyIsNeverUp: a broker limit that leaves U under 20 keeps the transport down.
func TestUnitBelowTwentyIsNeverUp(t *testing.T) {
	b := startBroker(t, "-max-packet", "50")
	s := newSide(t, b)
	d, err := mqtt.Connect(bg, cfg(), s.opts(mqtt.WithDeviceID("dev-001"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	eventually(t, "the refusal", func() bool { return s.ev.count(mqtt.EventRefused, -1) >= 2 })
	if s.stats.Ups.Load() != 0 || !errors.Is(d.WaitOpen(timeout(t, 300*time.Millisecond)), context.DeadlineExceeded) {
		t.Fatal("the transport came up with U below 20")
	}
}

func timeout(t *testing.T, d time.Duration) context.Context {
	c, cancel := context.WithTimeout(bg, d)
	t.Cleanup(cancel)
	return c
}

// TestReceiveMaximumTwo: with a Receive Maximum of 2 in the CONNACK no end has more than two unacknowledged PUBLISH packets.
func TestReceiveMaximumTwo(t *testing.T) {
	b := startBroker(t, "-receive-max", "2")
	e := openEnds(t, b, "dev-001", nil, nil)
	runSoak(t, e.d, e.h)
	for who, s := range map[string]*side{"device": e.ds, "host": e.hs} {
		if s.w.Max > 2 || s.w.Max == 0 || s.stats.Downs.Load() != 0 {
			t.Fatalf("%s: %d PUBLISH packets unacknowledged at once, %d downs", who, s.w.Max, s.stats.Downs.Load())
		}
	}
}

// TestDuplicatePublish: the broker delivers every third unit twice; Link's rules drop the copies.
func TestDuplicatePublish(t *testing.T) {
	b := startBroker(t, "-dup-each", "3")
	e := openEnds(t, b, "dev-001", nil, nil)
	runSoak(t, e.d, e.h) // every message arrives exactly once, or the soak fails
	drops := e.d.Counters().Get(core.DropStaleSeq) + e.h.Counters().Get(core.DropStaleSeq) +
		e.d.Counters().Get(core.DropUnsolicitedAck) + e.h.Counters().Get(core.DropUnsolicitedAck) +
		e.d.Counters().Get(core.DropGap) + e.h.Counters().Get(core.DropGap)
	if drops == 0 {
		t.Fatal("no copy was dropped by a rule of Link: the broker sent none")
	}
	t.Logf("copies dropped by the rules of Link: %d", drops)
}

// TestCallDeadlineAndCancel: the deadline and the cancel of a call cross the broker.
func TestCallDeadlineAndCancel(t *testing.T) {
	b := startBroker(t)
	d, h, _ := deviceAndHost(t, b, "dev-001")
	seen := make(chan error, 2)
	stop, _ := link.Serve(h, echo, func(ctx context.Context, q []byte) ([]byte, error) {
		<-ctx.Done()
		seen <- context.Cause(ctx)
		return nil, ctx.Err()
	})
	defer stop()
	c, cancel := context.WithTimeout(bg, 300*time.Millisecond)
	defer cancel()
	if _, err := link.Call[[]byte, []byte](c, d, echo, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the deadline: %v", err)
	}
	<-seen
	c2, cancel2 := context.WithCancel(bg)
	res := make(chan error, 1)
	go func() { _, err := link.Call[[]byte, []byte](c2, d, echo, nil); res <- err }()
	time.Sleep(100 * time.Millisecond)
	cancel2()
	if err := <-res; !errors.Is(err, context.Canceled) {
		t.Fatalf("the cancel: %v", err)
	}
	select {
	case cause := <-seen:
		if !errors.Is(cause, context.Canceled) {
			t.Fatalf("the handler learned %v", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the handler never learned of the cancel")
	}
}

// TestRetainedMessageIsNotDelivered: a retained unit that a client planted on the
// to-device topic is not delivered (Retain Handling 2), and the binding publishes none.
func TestRetainedMessageIsNotDelivered(t *testing.T) {
	b := startBroker(t)
	plant(t, b, "tpp/link/dev-001/to-device")
	s := newSide(t, b)
	d, err := mqtt.Connect(bg, cfg(), s.opts(mqtt.WithDeviceID("dev-001"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	eventually(t, "transport up", func() bool { return s.stats.Ups.Load() == 1 })
	time.Sleep(500 * time.Millisecond)
	if s.stats.Received.Load() != 0 || s.stats.Ignored.Load() != 0 {
		t.Fatalf("a retained unit was delivered: received %d ignored %d", s.stats.Received.Load(), s.stats.Ignored.Load())
	}
}

// plant publishes one retained message with a client of the test.
func plant(t *testing.T, b *broker, topic string) {
	t.Helper()
	nc, err := dialTCP(b.addr)
	if err != nil {
		t.Fatal(err)
	}
	cl := paho.NewClient(paho.ClientConfig{Conn: nc})
	if _, err := cl.Connect(bg, &paho.Connect{ClientID: "planter", CleanStart: true, KeepAlive: 30}); err != nil {
		t.Fatal(err)
	}
	if _, err := cl.Publish(bg, &paho.Publish{QoS: 1, Retain: true, Topic: topic, Payload: []byte("stale")}); err != nil {
		t.Fatal(err)
	}
	_ = cl.Disconnect(&paho.Disconnect{})
}
