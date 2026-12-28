package drivers

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/udp"
)

// UDP returns the opener of one end over UDP datagrams: bind is the local HOST:PORT, peer the remote one. The unit size is
// the one of the datagram. The driver does not give its transport, so its bytes are not counted.
func UDP(bind, peer string, unit int) Opener {
	return func(ctx context.Context, cfg link.Config) (*End, error) {
		l, err := udp.Connect(ctx, peer, cfg, udp.WithLocal(bind), udp.WithMTU(unit))
		if err != nil {
			return nil, err
		}
		return &End{Link: l}, nil
	}
}

// CAN returns the opener of one end over CAN frames in UDP datagrams (a simulation: no bus, no arbitration, no bus time):
// bind is the local HOST:PORT, peer the remote one, and the ids of the two nodes are mirrored. The transport is counted.
func CAN(bind, peer string, unit int, host bool) Opener {
	return func(ctx context.Context, cfg link.Config) (*End, error) {
		port, err := can.OpenUDP(bind, peer)
		if err != nil {
			return nil, err
		}
		ids := can.WithIDs(0x101, 0x102)
		if !host {
			ids = can.WithIDs(0x102, 0x101)
		}
		t, err := can.NewTransport(port, can.WithMaxPacket(cfg.MaxPacket), can.WithUnitSize(unit), ids)
		if err != nil {
			_ = port.Close()
			return nil, err
		}
		e, err := start(t, cfg, func() { _ = port.Close() })
		if err != nil {
			_ = port.Close()
			return nil, err
		}
		return e, nil
	}
}
