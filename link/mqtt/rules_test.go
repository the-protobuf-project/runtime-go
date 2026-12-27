package mqtt_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func runSoak(t *testing.T, a, b link.Link) {
	t.Helper()
	c, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	soak.Run(c, t, a, b, soak.Small())
}

// TestWhatIsOnTheWire reads the packets that cross the relays: CONNECT, SUBSCRIBE
// and every PUBLISH follow the table of spec.md 4.7.
func TestWhatIsOnTheWire(t *testing.T) {
	b := startBroker(t)
	e := openEnds(t, b, "dev-001", nil, nil)
	runSoak(t, e.d, e.h)
	for who, s := range map[string]*side{"device": e.ds, "host": e.hs} {
		s.w.mu.Lock()
		if len(s.w.Connects) != 1 {
			t.Fatalf("%s: %d CONNECT", who, len(s.w.Connects))
		}
		c := s.w.Connects[0]
		if c.Flags&0x02 == 0 || c.Flags&0x04 != 0 || c.Flags&0x38 != 0 {
			t.Errorf("%s: CONNECT flags %08b: Clean Start 1, no will wanted", who, c.Flags)
		}
		if c.SessionExpiry != -1 || c.MaxPacket != -1 || c.TopicAliasMax != -1 || c.RecvMax < 1 || c.RecvMax > 64 {
			t.Errorf("%s: CONNECT properties %+v", who, c)
		}
		for _, sub := range s.w.Subs {
			if sub.Opts != 0x25 { // QoS 1, No Local, Retain As Published 0, Retain Handling 2
				t.Errorf("%s: SUBSCRIBE %q options %#02x, want 0x25", who, sub.Filter, sub.Opts)
			}
		}
		if len(s.w.Subs) != 1 || len(s.w.Pubs) == 0 {
			t.Errorf("%s: %d subscriptions, %d PUBLISH", who, len(s.w.Subs), len(s.w.Pubs))
		}
		for _, p := range s.w.Pubs {
			if p.Flags&0x09 != 0 || p.Flags>>1&3 != 1 || p.PropsLen != 0 { // no RETAIN, no DUP, QoS 1, no property
				t.Fatalf("%s: PUBLISH flags %#02x with %d bytes of properties", who, p.Flags, p.PropsLen)
			}
		}
		s.w.mu.Unlock()
	}
	if f := e.ds.w.Subs[0].Filter; f != "tpp/link/dev-001/to-device" || e.hs.w.Subs[0].Filter != "tpp/link/+/from-device" {
		t.Fatalf("filters %q and %q", f, e.hs.w.Subs[0].Filter)
	}
	if e.ds.w.Connects[0].ClientID != "dev-001" || e.ds.w.Pubs[0].Topic != "tpp/link/dev-001/from-device" {
		t.Fatalf("client id %q, topic %q", e.ds.w.Connects[0].ClientID, e.ds.w.Pubs[0].Topic)
	}
}

// TestHostWithThreeDevices: one connection and one subscription of the host, a link for each device.
func TestHostWithThreeDevices(t *testing.T) {
	b := startBroker(t)
	hs := newSide(t, b)
	host, err := mqtt.Listen(bg, cfg(), hs.opts()...)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	ids := []string{"dev-a", "dev-b", "dev-c"}
	devs := map[string]link.Link{}
	for _, id := range ids {
		if devs[id], err = mqtt.Connect(bg, cfg(), fast(b, mqtt.WithDeviceID(id))...); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = devs[id].Close() })
	}
	c, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	done := make(chan struct{}, 3)
	for range ids {
		h, id, err := host.Accept(c)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = h.Close() })
		go func() {
			defer func() { done <- struct{}{} }()
			for _, l := range []link.Link{devs[id], h} {
				if err := l.WaitOpen(c); err != nil {
					t.Errorf("%s: %v", id, err)
					return
				}
			}
			runSoak(t, devs[id], h)
		}()
	}
	for range ids {
		<-done
	}
	if host.Links() != 3 || len(hs.w.Connects) != 1 || len(hs.w.Subs) != 1 {
		t.Fatalf("links %d, connections %d, subscriptions %d", host.Links(), len(hs.w.Connects), len(hs.w.Subs))
	}
}

// TestRefusals: a subscription the broker refuses, and a PUBLISH it rejects, never open a session.
func TestRefusals(t *testing.T) {
	b := startBroker(t, "-deny-sub", "to-device")
	s := newSide(t, b)
	d, err := mqtt.Connect(bg, cfg(), s.opts(mqtt.WithDeviceID("dev-001"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	eventually(t, "the refusal", func() bool { return s.ev.count(mqtt.EventRefused, 0x87) >= 2 })
	if s.stats.Ups.Load() != 0 {
		t.Fatal("transport was up with a refused subscription")
	}
	b2 := startBroker(t, "-deny-pub", "from-device")
	e := newSide(t, b2)
	hostSide := newSide(t, b2)
	host, _ := mqtt.Listen(bg, cfg(), hostSide.opts()...)
	defer host.Close()
	d2, err := mqtt.Connect(bg, cfg(), e.opts(mqtt.WithDeviceID("dev-001"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()
	eventually(t, "PUBACK 0x87", func() bool { return e.stats.PubackRejected.Load() >= 3 })
	if e.stats.LastPubackCode.Load() != 0x87 || e.ev.count(mqtt.EventPubackRejected, 0x87) < 3 || e.stats.Downs.Load() != 0 {
		t.Fatalf("code %#x, downs %d: a rejected PUBACK is reported and counted, not a down", e.stats.LastPubackCode.Load(), e.stats.Downs.Load())
	}
	if hostSide.stats.Received.Load() != 0 {
		t.Fatal("a rejected unit reached the host")
	}
}

// TestRefusalsOfTheConfiguration: nothing is dialed for a bad configuration.
func TestRefusalsOfTheConfiguration(t *testing.T) {
	for name, opts := range map[string][]mqtt.Option{
		"unit size 19":     {mqtt.WithUnitSize(19)},
		"bad device id":    {mqtt.WithDeviceID("a/b")},
		"bad prefix":       {mqtt.WithPrefix("a//b")},
		"in-flight 65":     {mqtt.WithInflight(65)},
		"no broker":        {mqtt.WithBroker("")},
		"require reliable": {mqtt.WithRequire(transport.Reliable)},
		"websocket":        {mqtt.WithBroker("ws://127.0.0.1:1")},
	} {
		base := []mqtt.Option{mqtt.WithBroker("tcp://127.0.0.1:1"), mqtt.WithDeviceID("dev-001")}
		l, err := mqtt.Connect(bg, cfg(), append(base, opts...)...)
		want := link.ErrInvalidArgument
		if name == "require reliable" || name == "websocket" {
			want = core.ErrUnsupported
		}
		if l != nil || !errors.Is(err, want) {
			t.Errorf("%s: got %v, %v; want %v", name, l, err, want)
		}
	}
}
