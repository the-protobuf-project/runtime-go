package mqtt

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Dialer opens one fresh connection to the broker each time it is called: the
// way for an application to bring its own transport (TLS with its own
// certificates, WebSocket, a proxy, a tunnel, a pipe) while the binding still
// speaks MQTT itself. The binding writes the CONNECT (Clean Start 1, no session
// expiry, Receive Maximum), subscribes, checks CONNACK and SUBACK, keeps the
// state of the connection, reconnects with its backoff and closes every
// connection it was given, so this is not a "Use" that borrows: nothing that
// the binding does not know about can keep a PUBLISH alive after its connection.
//
// What the binding cannot check and the Dialer must keep (spec.md 4.7):
//
//   - the connection is new and carries nothing yet: the CONNECT of the binding
//     is its first byte, never one that was pooled, shared or already used for MQTT;
//   - it does not redial, buffer or replay by itself: when it ends, the MQTT
//     connection ends (no unit may outlive its connection);
//   - it is an ordered, intact byte stream (TCP, TLS, a WebSocket stream).
//
// The context ends the dial after [WithTimeout]; a connection must not depend on
// it afterwards. Choosing among several brokers is the Dialer's business.
type Dialer func(ctx context.Context) (net.Conn, error)

// WithDialer replaces [WithBroker] and [WithTLS] by a [Dialer]; giving it together
// with either is [link.ErrInvalidArgument]. [WithCredentials], the keep-alive and
// the client identifier still apply, since the binding writes the CONNECT.
func WithDialer(d Dialer) Option { return func(o *options) { o.dialer = d } }

// dialFunc calls the dialer of the application for one attempt. A connection that
// comes with an error is closed, and no connection at all is an error too.
func (h *hub) dialFunc(ctx context.Context) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, h.o.timeout)
	defer cancel()
	nc, err := h.o.dialer(ctx)
	if err == nil && nc == nil {
		err = errors.New("the dialer returned no connection")
	}
	if err != nil {
		if nc != nil {
			_ = nc.Close()
		}
		h.emit(Event{Kind: EventRefused, Err: err})
		return nil, fmt.Errorf("link/mqtt: dial: %w", errors.Join(err, link.ErrNotOpen))
	}
	return nc, nil
}
