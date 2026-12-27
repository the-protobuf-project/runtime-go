package mqtt

import (
	"context"
	"errors"

	"github.com/eclipse/paho.golang/paho"
)

// onPublish is the handler of paho for a received PUBLISH. It returns when the
// unit was given to the link, and paho sends the PUBACK only then: a link that
// holds back the unit holds back the PUBACK, and the broker's Receive Maximum
// bounds what waits.
func (c *conn) onPublish(pr paho.PublishReceived) (bool, error) {
	c.h.deliver(c, pr.Packet.Topic, pr.Packet.Payload)
	return true, nil
}

// publish sends one unit as a QoS 1 PUBLISH of this connection, in order. It
// waits for a place while N PUBLISH packets are unacknowledged, and sends nothing
// when the connection or the context ended meanwhile: the unit is discarded and
// the Down event of the port tells the link.
func (c *conn) publish(ctx context.Context, topic string, unit []byte) error {
	if len(unit) > c.unit {
		return ErrUnitTooLarge
	}
	select {
	case c.sem <- struct{}{}:
	case <-c.dead:
		return c.discarded()
	case <-ctx.Done():
		return ctx.Err()
	}
	if ctx.Err() != nil {
		<-c.sem
		return ctx.Err()
	}
	select {
	case <-c.dead:
		<-c.sem
		return c.discarded()
	default:
	}
	p := &paho.Publish{QoS: 1, Topic: topic, Payload: append([]byte(nil), unit...)}
	if _, err := c.cl.PublishWithOptions(ctx, p, paho.PublishOptions{Method: paho.PublishMethod_AsyncSend}); err != nil {
		if !errors.Is(err, paho.ErrNetworkErrorAfterStored) {
			<-c.sem // the packet never entered the session, so no PUBACK will free its place
		}
		c.end(noReason, err)
		return c.discarded()
	}
	c.h.o.stats.Published.Add(1)
	return nil
}

// discarded counts a unit that was not sent because its connection is gone.
func (c *conn) discarded() error {
	c.h.o.stats.DiscardedAtDown.Add(1)
	return nil
}
