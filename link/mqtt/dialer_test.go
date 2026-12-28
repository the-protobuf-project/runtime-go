package mqtt_test

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/mqtt"
)

// viaRelay is a Dialer that reaches the broker through the relay of a side and counts its calls.
func viaRelay(s *side, calls *atomic.Int32) mqtt.Dialer {
	return func(ctx context.Context) (net.Conn, error) {
		calls.Add(1)
		var d net.Dialer
		return d.DialContext(ctx, "tcp", s.px.ln.Addr().String())
	}
}

// TestDialerCarriesTheLink: a device whose connection comes from the application's
// Dialer speaks MQTT as any other (CONNECT, SUBSCRIBE and PUBLISH follow spec.md 4.7),
// and after a cut leg the binding asks the Dialer for a new connection and opens a new session.
func TestDialerCarriesTheLink(t *testing.T) {
	b := startBroker(t)
	ds, hs := newSide(t, b), newSide(t, b)
	host, err := mqtt.Listen(bg, cfg(), hs.opts()...)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	var calls atomic.Int32
	d, err := mqtt.Connect(bg, cfg(), mqtt.WithDialer(viaRelay(ds, &calls)), mqtt.WithDeviceID("dev-001"), mqtt.WithStats(&ds.stats),
		mqtt.WithOnEvent(ds.ev.add), mqtt.WithReconnect(50*time.Millisecond, 400*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	c, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	h, _, err := host.Accept(c)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	stop, _ := link.Serve(h, echo, func(ctx context.Context, q []byte) ([]byte, error) { return q, nil })
	defer stop()
	if err := d.WaitOpen(c); err != nil {
		t.Fatal(err)
	}
	if got, err := link.Call[[]byte, []byte](c, d, echo, []byte("through a dialer")); err != nil || string(got) != "through a dialer" {
		t.Fatalf("a call: %q, %v", got, err)
	}
	ds.w.mu.Lock()
	ci := ds.w.Connects[0]
	ok := len(ds.w.Connects) == 1 && ci.Flags&0x02 != 0 && ci.SessionExpiry == -1 && ci.RecvMax >= 1 && len(ds.w.Subs) == 1 && ds.w.Subs[0].Opts == 0x25
	ds.w.mu.Unlock()
	if !ok || ci.ClientID != "dev-001" {
		t.Fatalf("CONNECT %+v does not follow 4.7", ci)
	}
	before := sessions(d)
	ds.px.Cut()
	eventually(t, "a new session over a new connection", func() bool { return sessions(d) > before && calls.Load() >= 2 })
	if _, err := link.Call[[]byte, []byte](c, d, echo, []byte("again")); err != nil {
		t.Fatalf("a call after the new connection: %v", err)
	}
}

// TestDialerOptionRules: a Dialer replaces the broker addresses and the TLS
// configuration; none of the three is INVALID_ARGUMENT and so is a mix.
func TestDialerOptionRules(t *testing.T) {
	dial := func(context.Context) (net.Conn, error) { return nil, errors.New("not called") }
	for name, opts := range map[string][]mqtt.Option{
		"no address and no dialer": {},
		"a dialer and a broker":    {mqtt.WithDialer(dial), mqtt.WithBroker("tcp://127.0.0.1:1")},
		"a dialer and TLS":         {mqtt.WithDialer(dial), mqtt.WithTLS(&tls.Config{MinVersion: tls.VersionTLS12})},
	} {
		d, err := mqtt.Connect(bg, cfg(), append(opts, mqtt.WithDeviceID("dev-001"))...)
		if err == nil {
			_ = d.Close()
		}
		if !errors.Is(err, link.ErrInvalidArgument) {
			t.Errorf("%s: %v, want INVALID_ARGUMENT", name, err)
		}
	}
}

// TestDialerFailures: a Dialer that fails, or gives no connection, keeps the
// transport down and is retried; a connection that comes with an error is closed.
func TestDialerFailures(t *testing.T) {
	var calls atomic.Int32
	leftover := make(chan net.Conn, 1)
	s := &side{}
	d, err := mqtt.Connect(bg, cfg(), mqtt.WithDeviceID("dev-001"), mqtt.WithStats(&s.stats), mqtt.WithOnEvent(s.ev.add),
		mqtt.WithReconnect(10*time.Millisecond, 20*time.Millisecond), mqtt.WithDialer(func(context.Context) (net.Conn, error) {
			switch calls.Add(1) {
			case 1:
				return nil, nil //nolint:nilnil // the case under test: no connection and no error
			case 2:
				a, z := net.Pipe()
				leftover <- z
				return a, errors.New("refused after dialing")
			}
			return nil, errors.New("down")
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	eventually(t, "three refused attempts", func() bool { return s.stats.Refused.Load() >= 3 && calls.Load() >= 3 })
	if s.stats.Ups.Load() != 0 {
		t.Fatal("transport up without a connection")
	}
	z := <-leftover
	_ = z.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := z.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("the connection that came with an error was not closed: %v", err)
	}
}

// TestDialerConnectionClosedOnRefusal: a connection that the binding refuses
// after the CONNACK (Receive Maximum 0, a stub broker) is closed by the binding.
func TestDialerConnectionClosedOnRefusal(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(bg, "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	closed := make(chan error, 1)
	go func() {
		c, aerr := ln.Accept()
		if aerr != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 512)
		_, _ = c.Read(buf)
		_, _ = c.Write([]byte{0x20, 0x08, 0x00, 0x00, 0x05, 0x21, 0x00, 0x00, 0x24, 0x01}) // CONNACK, Receive Maximum 0
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			if _, rerr := c.Read(buf); rerr != nil {
				closed <- rerr
				return
			}
		}
	}()
	s := &side{}
	d, err := mqtt.Connect(bg, cfg(), mqtt.WithDeviceID("dev-001"), mqtt.WithOnEvent(s.ev.add), mqtt.WithReconnect(time.Minute, time.Minute),
		mqtt.WithDialer(func(ctx context.Context) (net.Conn, error) {
			var nd net.Dialer
			return nd.DialContext(ctx, "tcp", ln.Addr().String())
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if rerr := <-closed; !errors.Is(rerr, io.EOF) {
		t.Fatalf("the stub saw %v, want the connection closed by the binding", rerr)
	}
	eventually(t, "the refusal", func() bool { return s.ev.count(mqtt.EventRefused, 0x82) == 1 })
}
