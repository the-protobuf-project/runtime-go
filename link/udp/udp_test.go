package udp

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

var bg = context.Background()

var testConfig = link.NewConfig()

func TestFactsAndUp(t *testing.T) {
	ca, cb := connectedPair(t)
	a, err := use(ca, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if got, want := a.Facts(), (transport.Facts{MTU: 1400, Boundaries: true}); got != want {
		t.Fatalf("facts %+v, want %+v", got, want)
	}
	if ev := next(t, a); ev.Kind != transport.Up || ev.Size != 1400 {
		t.Fatalf("first event %+v", ev)
	}
	b, _ := use(cb, []Option{WithMTU(100)})
	defer b.Close()
	if b.Facts().MTU != 100 || next(t, b).Size != 100 {
		t.Fatal("WithMTU is not stated")
	}
}

func TestUnitsBothWays(t *testing.T) {
	ca, cb := connectedPair(t)
	a, _ := use(ca, nil)
	b, _ := use(cb, nil)
	defer a.Close()
	defer b.Close()
	next(t, a)
	next(t, b)
	buf := []byte("hello")
	if err := a.Send(bg, buf); err != nil {
		t.Fatal(err)
	}
	buf[0] = 'X' // reusable at once
	if ev := next(t, b); ev.Kind != transport.Received || !bytes.Equal(ev.Data, []byte("hello")) {
		t.Fatalf("B got %+v", ev)
	}
	if err := b.Send(bg, []byte{}); err != nil {
		t.Fatal(err)
	}
	if ev := next(t, a); ev.Kind != transport.Received || len(ev.Data) != 0 {
		t.Fatalf("A got %+v", ev)
	}
}

func TestSendRefusals(t *testing.T) {
	ca, _ := connectedPair(t)
	a, _ := use(ca, []Option{WithMTU(30)})
	if err := a.Send(bg, make([]byte, 31)); !errors.Is(err, ErrUnitTooLarge) {
		t.Fatalf("31 bytes: %v", err)
	}
	if err := a.Send(bg, make([]byte, 30)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	cancel()
	if err := a.Send(ctx, []byte{1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
	a.Close()
	if err := a.Send(bg, []byte{1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("after Close: %v", err)
	}
}

func TestDatagramLongerThanTheUnitIsDropped(t *testing.T) {
	ca, cb := connectedPair(t)
	b, _ := use(cb, []Option{WithMTU(24)})
	defer b.Close()
	next(t, b)
	ca.Write(make([]byte, 25))
	ca.Write(make([]byte, 24))
	if ev := next(t, b); ev.Kind != transport.Received || len(ev.Data) != 24 {
		t.Fatalf("got %+v", ev)
	}
}

func TestCloseOfABorrowedSocketLeavesItWorking(t *testing.T) {
	ca, cb := connectedPair(t)
	a, _ := use(ca, nil)
	next(t, a)
	time.Sleep(20 * time.Millisecond) // the reader is in its read
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-a.Events(); ok {
		t.Fatal("Events not closed")
	}
	a.Close() // twice
	cb.Write([]byte("later"))
	ca.SetReadDeadline(time.Now().Add(2 * time.Second)) // our own deadline; the link cleared its own
	buf := make([]byte, 16)
	if n, err := ca.Read(buf); err != nil || string(buf[:n]) != "later" {
		t.Fatalf("socket after Close: %q %v", buf[:n], err)
	}
}

func TestCloseOfAnOwnedSocketClosesIt(t *testing.T) {
	ca, _ := connectedPair(t)
	a := newSock(ca, 1400, true)
	next(t, a)
	a.Close()
	if _, err := ca.Write([]byte{1}); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("write after Close of an owned socket: %v", err)
	}
}

func TestDeadlineLeftBehindDoesNotEndTheReader(t *testing.T) {
	ca, cb := connectedPair(t)
	ca.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	a, _ := use(ca, nil)
	defer a.Close()
	next(t, a)
	time.Sleep(60 * time.Millisecond)
	cb.Write([]byte("x"))
	if ev := next(t, a); ev.Kind != transport.Received {
		t.Fatalf("got %+v", ev)
	}
}

func TestSocketErrorIsDown(t *testing.T) {
	ca, _ := connectedPair(t)
	a, _ := use(ca, nil)
	next(t, a)
	ca.Close() // somebody closes the socket under the link
	if ev := next(t, a); ev.Kind != transport.Down || ev.Err == nil {
		t.Fatalf("got %+v", ev)
	}
	if _, ok := <-a.Events(); ok {
		t.Fatal("Events not closed after Down")
	}
	a.Close()
}

func TestRefusedPortIsNotDown(t *testing.T) {
	gone, _ := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	addr := gone.LocalAddr().(*net.UDPAddr)
	gone.Close()
	c, err := net.DialUDP("udp", nil, addr)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := use(c, nil)
	defer a.Close()
	next(t, a)
	for i := 0; i < 3; i++ {
		if err := a.Send(bg, []byte{1}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	quiet(t, a, 50*time.Millisecond)
}
