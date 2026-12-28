package can_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
)

// listen opens a loopback socket.
func listen(addr string) (net.PacketConn, error) {
	var lc net.ListenConfig
	return lc.ListenPacket(bg, "udp", addr)
}

// freeUDP gives the addresses of two loopback ports that were free a moment ago.
func freeUDP(t *testing.T) (string, string) {
	t.Helper()
	var addrs [2]string
	for i := range addrs {
		c, err := listen("127.0.0.1:0")
		if err != nil {
			t.Skipf("no loopback: %v", err)
		}
		addrs[i] = c.LocalAddr().String()
		_ = c.Close()
	}
	return addrs[0], addrs[1]
}

// The datagram of a frame as the design note has it, and what a receiver drops: the port is given the bytes and the next good frame is the one it shows.
func TestUDPFrameBytesAndWhatIsDropped(t *testing.T) {
	la, pa := freeUDP(t)
	p, err := can.OpenUDP(la, pa)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	raw, err := listen(pa)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	frames := []can.Frame{
		{ID: 0x123, Data: []byte{1, 2}},
		{ID: 0x1ABCDEF, Ext: true, Data: []byte{}},
		{ID: 0x7FF, FD: true, BRS: true, Data: make([]byte, 64)},
		{ID: 0x1FFFFFFF, Ext: true, FD: true, Data: make([]byte, 12)},
	}
	want := [][]byte{
		{0, 0, 1, 0x23, 0, 2, 1, 2},
		{0x01, 0xAB, 0xCD, 0xEF, 1, 0},
		append([]byte{0, 0, 7, 0xFF, 6, 64}, make([]byte, 64)...),
		append([]byte{0x1F, 0xFF, 0xFF, 0xFF, 3, 12}, make([]byte, 12)...),
	}
	buf := make([]byte, 100)
	for i, f := range frames {
		if err := p.Write(f, uint32(i)); err != nil {
			t.Fatal(err)
		}
		n, _, err := raw.ReadFrom(buf)
		if err != nil || !bytes.Equal(buf[:n], want[i]) {
			t.Errorf("frame %d: datagram % x, %v; expected % x", i, buf[:n], err, want[i])
		}
		if ev := next(t, p); ev.Kind != can.EvSent || ev.Tag != uint32(i) || !ev.OK {
			t.Errorf("frame %d: %+v", i, ev)
		}
	}
	bad := [][]byte{
		{}, {0, 0, 1, 0x23, 0}, {0, 0, 1, 0x23, 0, 2, 1}, {0, 0, 1, 0x23, 0, 1, 1, 2},
		{0, 0, 1, 0x23, 8, 0}, {0, 0, 1, 0x23, 4, 0}, {0, 0, 1, 0x23, 0, 12, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12},
		{0, 0, 8, 0, 0, 0}, {0x20, 0, 0, 0, 1, 0}, {0, 0, 1, 0x23, 2, 13, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13},
		{0, 0, 1, 0x23, 2, 9, 1, 2, 3, 4, 5, 6, 7, 8, 9},
	}
	to, _ := net.ResolveUDPAddr("udp", la)
	for _, b := range bad {
		if _, err := raw.WriteTo(b, to); err != nil {
			t.Fatal(err)
		}
	}
	good := []byte{0, 0, 1, 0x23, 2, 2, 5, 6}
	if _, err := raw.WriteTo(good, to); err != nil {
		t.Fatal(err)
	}
	if ev := next(t, p); ev.Kind != can.EvFrame || ev.Frame.ID != 0x123 || !ev.Frame.FD || ev.Frame.Ext || len(ev.Frame.Data) != 2 {
		t.Errorf("after the bad ones, the good frame is %+v", ev)
	}
}

// Two links over two UDP ports named as Connect takes them, classic and FD: the soak workload.
func TestSessionOverUDPFrames(t *testing.T) {
	for _, opts := range [][]can.Option{{roomy}, {roomy, can.WithFD(true)}, {roomy, can.WithFD(false), can.WithUnitSize(1000)}} {
		la, pa := freeUDP(t)
		var sa, sb can.Stats
		a, err := can.Connect(bg, fmt.Sprintf("udp:%s,%s", la, pa), cfg(), append([]can.Option{can.WithIDs(0x100, 0x101), can.WithStats(&sa)}, opts...)...)
		if err != nil {
			t.Fatal(err)
		}
		b, err := can.Connect(bg, fmt.Sprintf("udp:%s,%s", pa, la), cfg(), append([]can.Option{can.WithIDs(0x101, 0x100), can.WithStats(&sb)}, opts...)...)
		if err != nil {
			t.Fatal(err)
		}
		waitBoth(t, a, b)
		soakRun(t, a, b)
		// the loopback drops a datagram now and then under load (the counters of the timers show it); nothing is wrong
		// with the frames themselves, and the writes of a datagram are never late
		for _, s := range []*can.Stats{&sa, &sb} {
			if c := s.Load(); c.BadFrame != 0 || c.NAs != 0 || c.NAr != 0 {
				t.Errorf("counters %+v", c)
			}
		}
		_ = a.Close()
		_ = b.Close()
	}
	if _, err := can.Connect(bg, "udp:127.0.0.1:9", cfg(), can.WithIDs(1, 2)); err == nil {
		t.Error("udp with one address")
	} else if !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("udp with one address: %v", err)
	}
}

// waitBoth waits for the session of two links.
func waitBoth(t *testing.T, a, b link.Link) {
	t.Helper()
	ctx, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatalf("the session did not open: %v", err)
		}
	}
}
