package udp

import (
	"net"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// connectedPair returns two UDP sockets on 127.0.0.1 with ephemeral ports,
// each connected to the other.
func connectedPair(t *testing.T) (a, b *net.UDPConn) {
	t.Helper()
	lo := func() *net.UDPConn {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	pa, pb := lo(), lo()
	aa, ab := pa.LocalAddr().(*net.UDPAddr), pb.LocalAddr().(*net.UDPAddr)
	pa.Close()
	pb.Close()
	a, err := net.DialUDP("udp", aa, ab)
	if err != nil {
		t.Fatal(err)
	}
	b, err = net.DialUDP("udp", ab, aa)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close(); b.Close() })
	return a, b
}

// next returns the next event of the transport, or fails the test after two seconds.
func next(t *testing.T, tr transport.Transport) transport.Event {
	t.Helper()
	select {
	case ev, ok := <-tr.Events():
		if !ok {
			t.Fatal("events channel closed")
		}
		return ev
	case <-time.After(2 * time.Second):
		t.Fatal("no event within two seconds")
	}
	return transport.Event{}
}

// quiet fails the test when an event arrives within the time.
func quiet(t *testing.T, tr transport.Transport, d time.Duration) {
	t.Helper()
	select {
	case ev := <-tr.Events():
		t.Fatalf("unexpected event %+v", ev)
	case <-time.After(d):
	}
}
