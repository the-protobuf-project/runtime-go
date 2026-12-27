package udp

import (
	"errors"
	"net"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/core"
	"github.com/the-protobuf-project/runtime-go/link/transport"
)

func TestConnectAndUseRefuse(t *testing.T) {
	ca, _ := connectedPair(t)
	cases := []struct {
		name string
		err  error
		want error
	}{
		{"unit size 23", func() error { _, err := use(ca, []Option{WithMTU(23)}); return err }(), link.ErrInvalidArgument},
		{"unit size 1401", func() error { _, err := use(ca, []Option{WithMTU(1401)}); return err }(), link.ErrInvalidArgument},
		{"not a UDP socket", func() error { p, _ := net.Pipe(); _, err := use(p, nil); return err }(), link.ErrInvalidArgument},
		{"not connected", func() error {
			u, _ := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
			defer u.Close()
			_, err := use(u, nil)
			return err
		}(), link.ErrInvalidArgument},
		{"reliable required", func() error { _, err := use(ca, []Option{WithRequire(transport.Reliable)}); return err }(), core.ErrUnsupported},
		{"ordered required", func() error { _, err := dial(bg, "127.0.0.1:9", []Option{WithRequire(transport.Ordered)}); return err }(), core.ErrUnsupported},
	}
	for _, c := range cases {
		if !errors.Is(c.err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, c.err, c.want)
		}
	}
	if _, err := dial(bg, "no way:x", nil); err == nil {
		t.Error("a bad address was accepted")
	}
}

func TestDialWithLocalAddress(t *testing.T) {
	_, cb := connectedPair(t)
	s, err := dial(bg, cb.LocalAddr().String(), []Option{WithLocal("127.0.0.1:0"), WithMTU(64)})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !s.owned || s.Facts().MTU != 64 || next(t, s).Size != 64 {
		t.Fatal("dial did not make an owned transport of 64")
	}
}
