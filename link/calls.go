package link

import (
	"context"
	"fmt"
)

// Publish encodes value with the codec of the session and sends it. A
// best-effort publish returns when the core took it, an acknowledged one when the
// peer acknowledged it, so that nil means exactly once (spec.md 5.4). A caller
// whose context ends gets its error and the message may still arrive.
func (l *link) Publish(ctx context.Context, t Topic, value any) error {
	if err := l.usable(); err != nil {
		return err
	}
	payload, err := l.encode(value)
	if err != nil {
		return err
	}
	o := newOp(opPublish, t.Channel, t.ID, payload)
	o.ack = t.Acknowledged
	_, err = l.await(ctx, o, "publish")
	return err
}

// Subscribe returns the publishes of t on a channel of Config.SubscribeBuffer
// messages, closed when ctx ends or the link closes. A message that finds the
// channel full is answered BUSY and never delays the link.
func (l *link) Subscribe(ctx context.Context, t Topic) (<-chan Message, error) {
	ch := make(chan Message, l.cfg.SubscribeBuffer)
	offer := func(m Message) offerResult {
		select {
		case ch <- m:
			return offerTaken
		default:
			return offerFull
		}
	}
	room := func() bool { return len(ch) < cap(ch) }
	if err := l.subscribeWith(ctx, t, offer, room, func() { close(ch) }); err != nil {
		return nil, err
	}
	return ch, nil
}

// Call encodes request, waits for the reply and decodes it into response (nil
// ignores it). The deadline of ctx, else of m, else of the Config, is the
// deadline_ms of the REQUEST; its cancel sends a CANCEL and returns ctx.Err(). A
// status other than OK is a [*StatusError]; a reply that does not decode is an
// error that is not one, because the call is complete.
func (l *link) Call(ctx context.Context, m Method, request, response any) error {
	if err := l.usable(); err != nil {
		return err
	}
	payload, err := l.encode(request)
	if err != nil {
		return err
	}
	cctx, cancel, until := l.callContext(ctx, m)
	defer cancel()
	o := newOp(opCall, m.Channel, m.ID, payload)
	o.until = until
	r, err := l.await(cctx, o, "call")
	if err != nil || response == nil {
		return err
	}
	if err := (Payload{data: r.payload, codec: r.codec}).Decode(response); err != nil {
		return fmt.Errorf("link: the reply does not decode: %w", err)
	}
	return nil
}
