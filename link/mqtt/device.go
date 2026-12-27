package mqtt

import (
	"context"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Connect makes the link of one device (spec.md 4.7): it dials the broker,
// subscribes to the to-device topic of the device and publishes on its
// from-device topic. The link owns the connection and closes it with a DISCONNECT
// when it is closed. Connect returns when the loop has started, not when the
// session is open: use WaitOpen. A configured unit size below 20 and any
// option that breaks a rule are [link.ErrInvalidArgument], and a caller that
// requires Reliable gets [link.ErrUnsupported]; no connection is made then.
// After a connection ends the binding reconnects with the backoff of
// [WithReconnect], except after reason code 0x8E, when it tells the application
// ([EventTakenOver]) and stays down.
func Connect(ctx context.Context, cfg link.Config, opts ...Option) (link.Link, error) {
	o, err := collect(true, opts)
	if err != nil {
		return nil, err
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, cerr
	}
	h, err := newHub(o, true)
	if err != nil {
		return nil, err
	}
	p, err := h.newPort(o.deviceID, FromDevice, true)
	if err != nil {
		return nil, err
	}
	lk, err := link.Start(p, cfg, link.Owned)
	if err != nil {
		return nil, err
	}
	h.start()
	return lk, nil
}
