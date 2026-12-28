package can

import (
	"context"
	"fmt"
	"strings"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Connect opens the port named name and owns it: closing the link closes the port. The name is a
// SocketCAN interface ("can0", Linux only), "slcan:/dev/cu.usbmodem1101[@57600]" for an adapter
// that speaks the Lawicel text protocol (classic frames only), or "udp:LOCAL,PEER" for the frames
// of the end-to-end test (host:port each). Any other name is [link.ErrUnsupported]. A setting out of
// its range (spec.md 4.8) is [link.ErrInvalidArgument], a format the port lacks is [link.ErrUnsupported];
// no port is opened for the first, and the port is closed again for the second. Connect returns when
// the port is open, not when the session is: use WaitOpen. The max_packet of cfg is the receiver's.
func Connect(ctx context.Context, name string, cfg link.Config, opts ...Option) (link.Link, error) {
	o, err := collect(withConfig(cfg, opts))
	if err != nil {
		return nil, err
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, cerr
	}
	p, err := openPort(name, o)
	if err != nil {
		return nil, err
	}
	t, err := newTransport(p, o, true)
	if err != nil {
		_ = p.Close()
		return nil, err
	}
	return link.Start(t, cfg, link.Owned)
}

// Use borrows a port the caller opened and never closes it. While the link lives it owns the events of
// the port. The options and the errors are those of [Connect].
func Use(port Port, cfg link.Config, opts ...Option) (link.Link, error) {
	if port == nil {
		return nil, fmt.Errorf("link/can: no port: %w", link.ErrInvalidArgument)
	}
	o, err := collect(withConfig(cfg, opts))
	if err != nil {
		return nil, err
	}
	t, err := newTransport(port, o, false)
	if err != nil {
		return nil, err
	}
	return link.Start(t, cfg, link.Owned) // the transport is the link's own; the port stays the caller's
}

// withConfig puts the max_packet of the link configuration before the options, so that an option wins.
func withConfig(cfg link.Config, opts []Option) []Option {
	if cfg.MaxPacket > 0 {
		return append([]Option{WithMaxPacket(cfg.MaxPacket)}, opts...)
	}
	return opts
}

// openPort opens the port a name stands for.
func openPort(name string, o options) (Port, error) {
	switch kind, rest, _ := strings.Cut(name, ":"); {
	case kind == "udp" && rest != "":
		return openUDP(rest)
	case kind == "slcan" && rest != "":
		return openSlcan(rest, o)
	case name == "" || strings.ContainsAny(name, ":/ "):
		return nil, fmt.Errorf("link/can: no port of the name %q: %w", name, link.ErrUnsupported)
	}
	return openSocketCAN(name, o)
}
