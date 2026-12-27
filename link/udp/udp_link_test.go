package udp

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/internal/soak"
)

// run drives the small soak between two open links and fails the test on a loss, a duplicate or a disorder.
func run(t *testing.T, a, b link.Link) {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, 90*time.Second)
	defer cancel()
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatalf("the session did not open: %v", err)
		}
	}
	s := soak.Run(ctx, t, a, b, soak.Small())
	t.Logf("soak over udp: %s", s)
}

// freeAddr returns a loopback address that nothing holds now.
func freeAddr(t *testing.T) string {
	t.Helper()
	c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	return c.LocalAddr().String()
}

func TestLinksOverBorrowedSockets(t *testing.T) {
	ca, cb := connectedPair(t)
	a, err := Use(ca, soak.Config())
	if err != nil {
		t.Fatal(err)
	}
	b, err := Use(cb, soak.Config())
	if err != nil {
		t.Fatal(err)
	}
	run(t, a, b)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	// Borrowed: the sockets are the caller's and still work.
	if _, err := ca.Write([]byte("x")); err != nil {
		t.Fatalf("the socket of a closed link: %v", err)
	}
}

func TestLinksOverConnect(t *testing.T) {
	addrA, addrB := freeAddr(t), freeAddr(t)
	a, err := Connect(bg, addrB, soak.Config(), WithLocal(addrA))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := Connect(bg, addrA, soak.Config(), WithLocal(addrB))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	run(t, a, b)
}

func TestListenWithTwoDevices(t *testing.T) {
	l, err := Listen(bg, "127.0.0.1:0", soak.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	local := []string{freeAddr(t), freeAddr(t)}
	devices := make([]link.Link, 2)
	for i := range devices {
		if devices[i], err = Connect(bg, l.Addr().String(), soak.Config(), WithLocal(local[i])); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = devices[i].Close() })
	}
	ctx, cancel := context.WithTimeout(bg, 10*time.Second)
	defer cancel()
	backend := map[string]link.Link{}
	for range devices {
		lk, from, err := l.AcceptFrom(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = lk.Close() })
		backend[from.String()] = lk
	}
	done := make(chan struct{}, len(devices))
	for i, d := range devices {
		peer := backend[local[i]]
		if peer == nil {
			t.Fatalf("no link for the device at %s: %v", local[i], backend)
		}
		go func() {
			defer func() { done <- struct{}{} }()
			run(t, d, peer)
		}()
	}
	for range devices {
		<-done
	}
}
