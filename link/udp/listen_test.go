package udp

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func listen(t *testing.T, opts ...Option) *Listener {
	t.Helper()
	l, err := Listen(bg, "127.0.0.1:0", testConfig, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func device(t *testing.T, l *Listener) *net.UDPConn {
	t.Helper()
	c, err := net.DialUDP("udp", nil, l.Addr().(*net.UDPAddr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func accept(t *testing.T, l *Listener) *peer {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, 2*time.Second)
	defer cancel()
	p, err := l.acceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestListenerGivesOneTransportPerAddress(t *testing.T) {
	l := listen(t, WithMTU(200))
	d1, d2 := device(t, l), device(t, l)
	d1.Write([]byte("one"))
	d2.Write([]byte("two"))
	p1, p2 := accept(t, l), accept(t, l)
	if p1.addr == p2.addr || p1.Facts() != (transport.Facts{MTU: 200, Boundaries: true}) {
		t.Fatalf("peers %v %v, facts %+v", p1.addr, p2.addr, p1.Facts())
	}
	if ev := next(t, p1); ev.Kind != transport.Up || ev.Size != 200 {
		t.Fatalf("first event %+v", ev)
	}
	if ev := next(t, p1); string(ev.Data) != "one" {
		t.Fatalf("p1 got %+v", ev)
	}
	next(t, p2)
	if ev := next(t, p2); string(ev.Data) != "two" {
		t.Fatalf("p2 got %+v", ev)
	}
	d1.Write([]byte("again")) // the same address: the same transport, no new accept
	if ev := next(t, p1); string(ev.Data) != "again" {
		t.Fatalf("p1 got %+v", ev)
	}
	ctx, cancel := context.WithTimeout(bg, 30*time.Millisecond)
	defer cancel()
	if _, err := l.acceptPeer(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a third peer appeared: %v", err)
	}
}

func TestPeerSendsToItsAddressOnly(t *testing.T) {
	l := listen(t)
	d1, d2 := device(t, l), device(t, l)
	d1.Write([]byte("hi"))
	d2.Write([]byte("hi"))
	p1, p2 := accept(t, l), accept(t, l)
	if err := p2.Send(bg, []byte("for two")); err != nil {
		t.Fatal(err)
	}
	if err := p2.Send(bg, make([]byte, 1401)); !errors.Is(err, ErrUnitTooLarge) {
		t.Fatalf("too large: %v", err)
	}
	buf := make([]byte, 64)
	d2.SetReadDeadline(time.Now().Add(2 * time.Second))
	if n, err := d2.Read(buf); err != nil || string(buf[:n]) != "for two" {
		t.Fatalf("d2: %q %v", buf[:n], err)
	}
	d1.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
	if n, err := d1.Read(buf); err == nil {
		t.Fatalf("d1 got %q meant for d2", buf[:n])
	}
	p1.Close()
	if err := p1.Send(bg, []byte{1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("after Close: %v", err)
	}
}

func TestClosedPeerFreesItsAddress(t *testing.T) {
	l := listen(t)
	d := device(t, l)
	d.Write([]byte("a"))
	p := accept(t, l)
	p.Close()
	for range p.Events() { // ends: Close closed the channel
	}
	d.Write([]byte("b"))
	q := accept(t, l)
	next(t, q)
	if ev := next(t, q); string(ev.Data) != "b" || q == p {
		t.Fatalf("new peer got %+v", ev)
	}
}

func TestListenerCloseEndsPeersAndAccept(t *testing.T) {
	l := listen(t)
	d := device(t, l)
	d.Write([]byte("a"))
	p := accept(t, l)
	next(t, p)
	res := make(chan error, 1)
	go func() { _, err := l.acceptPeer(bg); res <- err }()
	time.Sleep(20 * time.Millisecond)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	l.Close()
	select {
	case err := <-res:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("Accept: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Accept still blocked")
	}
	for range p.Events() { // ends: the channel is closed
	}
	if err := p.Send(bg, []byte{1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("peer Send after the listener closed: %v", err)
	}
}

func TestAcceptEndsWithItsContext(t *testing.T) {
	l := listen(t)
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if _, err := l.Accept(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Accept: %v", err)
	}
}

func TestBacklogFullDropsNewAddresses(t *testing.T) {
	l := listen(t)
	for i := 0; i < acceptBacklog+3; i++ {
		device(t, l).Write([]byte("x"))
	}
	time.Sleep(100 * time.Millisecond)
	l.mu.Lock()
	n := len(l.peers)
	l.mu.Unlock()
	if n != acceptBacklog {
		t.Fatalf("%d peers, want %d", n, acceptBacklog)
	}
}

func TestListenRefuses(t *testing.T) {
	if _, err := Listen(bg, "127.0.0.1:0", testConfig, WithMTU(10)); err == nil {
		t.Error("unit size 10 was accepted")
	}
	if _, err := Listen(bg, "not an address", testConfig); err == nil {
		t.Error("a bad address was accepted")
	}
}
