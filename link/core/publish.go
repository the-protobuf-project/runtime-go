package core

import "github.com/the-protobuf-project/runtime-go/link/wire"

// publish queues a publish (spec.md sections 6.7 and 7.3).
func (c *Core) publish(channel, id int, acked bool, payload []byte) error {
	if channel < 1 || channel >= c.lim.channels {
		return ErrInvalidArgument
	}
	if err := c.reject(id, payload); err != nil {
		return err
	}
	if (acked && c.positionTaken(channel)) || !c.hasFreeTx() {
		c.blocked()
		return ErrWouldBlock
	}
	m := c.takeTx()
	m.channel, m.kind, m.acked, m.hasHdr = uint8(channel), wire.KindPublish, acked, true
	m.hdr = wire.Header{ID: id}
	if acked {
		m.owner = ownPublish
	}
	m.load(payload)
	c.accept(m)
	return nil
}
