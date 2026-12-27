package mqtt_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// TestHostBoundsLinksFromTopics: a host that starts links from received topics
// starts at most the bound; a unit of a further device is ignored and counted.
func TestHostBoundsLinksFromTopics(t *testing.T) {
	b := startBroker(t)
	hs := newSide(t, b)
	host, err := mqtt.Listen(bg, cfg(), hs.opts(mqtt.WithMaxLinks(2))...)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	for i, id := range []string{"dev-a", "dev-b", "dev-c"} {
		d, err := mqtt.Connect(bg, cfg(), fast(b, mqtt.WithDeviceID(id))...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Close() })
		if i < 2 { // the first to speak is the first served
			eventually(t, id+" is served", func() bool { return host.Links() == i+1 })
		}
	}
	eventually(t, "the third device is ignored", func() bool { return hs.stats.Ignored.Load() > 0 })
	if host.Links() != 2 {
		t.Fatalf("%d links, the bound is 2", host.Links())
	}
	c, cancel := context.WithTimeout(bg, time.Second)
	defer cancel()
	for _, want := range []string{"dev-a", "dev-b"} {
		if l, id, err := host.Accept(c); err != nil || id != want {
			t.Fatalf("accepted %q (%v), want %q", id, err, want)
		} else {
			_ = l.Close()
		}
	}
}

// TestHostWithoutTheWildcard: a broker that has no wildcard subscription is served
// with one subscription for each listed device; a host with no list is refused by name.
func TestHostWithoutTheWildcard(t *testing.T) {
	b := startBroker(t, "-no-wildcard")
	bare := newSide(t, b)
	h0, err := mqtt.Listen(bg, cfg(), bare.opts()...)
	if err != nil {
		t.Fatal(err)
	}
	defer h0.Close()
	eventually(t, "the refusal of the wildcard", func() bool { return bare.ev.count(mqtt.EventRefused, -1) >= 1 })
	if bare.stats.Ups.Load() != 0 {
		t.Fatal("a host with no wildcard and no list came up")
	}
	e := openEnds(t, b, "dev-001", nil, []mqtt.Option{mqtt.WithDevices("dev-001", "dev-002")})
	if len(e.hs.w.Subs) != 2 || e.hs.w.Subs[0].Filter != "tpp/link/dev-001/from-device" {
		t.Fatalf("subscriptions %+v", e.hs.w.Subs)
	}
	if _, oerr := e.host.Open("dev-009"); oerr == nil {
		t.Fatal("Open took a device that is not listed")
	}
	l, err := e.host.Open("dev-002") // listed: served at once, though no unit came from it
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
}

// TestReceiveMaximumZero: a CONNACK with a Receive Maximum of 0 is answered with
// DISCONNECT 0x82 and no SUBSCRIBE (the broker is a stub: mochi-mqtt cannot send it).
func TestReceiveMaximumZero(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(bg, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	got := make(chan []byte, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 512)
		_, _ = c.Read(buf)                                                                 // CONNECT
		_, _ = c.Write([]byte{0x20, 0x08, 0x00, 0x00, 0x05, 0x21, 0x00, 0x00, 0x24, 0x01}) // CONNACK, Receive Maximum 0, Maximum QoS 1
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
		n, _ := c.Read(buf)
		got <- buf[:n]
	}()
	s := &side{}
	d, err := mqtt.Connect(bg, cfg(), mqtt.WithBroker("tcp://"+ln.Addr().String()), mqtt.WithDeviceID("dev-001"),
		mqtt.WithOnEvent(s.ev.add), mqtt.WithStats(&s.stats), mqtt.WithReconnect(time.Minute, time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	select {
	case b := <-got:
		if len(b) < 3 || b[0] != 0xE0 || b[2] != 0x82 {
			t.Fatalf("the end sent % X, want DISCONNECT 0x82", b)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no DISCONNECT")
	}
	eventually(t, "the refusal", func() bool { return s.ev.count(mqtt.EventRefused, 0x82) == 1 })
	if s.stats.Ups.Load() != 0 {
		t.Fatal("transport up with a Receive Maximum of 0")
	}
	_ = link.ErrNotOpen
}

// TestBrokerWithoutQoS1: a Maximum QoS of 0 keeps the transport down.
func TestBrokerWithoutQoS1(t *testing.T) {
	b := startBroker(t, "-max-qos", "0")
	s := newSide(t, b)
	d, err := mqtt.Connect(bg, cfg(), s.opts(mqtt.WithDeviceID("dev-001"))...)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	eventually(t, "the refusal", func() bool { return s.ev.count(mqtt.EventRefused, -1) >= 1 })
	if s.stats.Ups.Load() != 0 {
		t.Fatal("transport up without QoS 1")
	}
}
