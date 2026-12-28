package mqtt

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session"
)

// Reason codes of MQTT 5 that the binding sends or tests.
const (
	reasonNormal       = 0x00
	reasonProtocol     = 0x82
	reasonTakenOver    = 0x8E
	reasonTooLarge     = 0x95 // told for a U below 20, the DISCONNECT has 0x00
	reasonNoWildcard   = 0xA2 // told for a CONNACK without the wildcard, the DISCONNECT has 0x00
	reasonRefusedMin   = 0x80
	grantedQoS1        = 0x01
	noReason           = -1
	maxQoSOfTheBinding = 1
)

// ErrUnitTooLarge is returned by Send for a unit above the unit size of the connection.
var ErrUnitTooLarge = errors.New("link/mqtt: unit larger than the unit size")

// conn is one connection to the broker: one paho client with a session of its
// own that is thrown away with the connection, so that no PUBLISH can outlive it.
type conn struct {
	h      *hub
	cl     *paho.Client
	sess   session.SessionManager
	dead   chan struct{} // closed when the connection ended, before any Down event
	once   sync.Once
	reason int // the DISCONNECT reason code of the broker, or noReason; valid after dead is closed
	cause  error
	late   chan struct{} // closed when paho reports why: a DISCONNECT or an error, a moment after Done
	lateAt sync.Once
	srv    atomic.Int32  // the reason code of a DISCONNECT of the broker
	local  atomic.Bool   // this end ended the connection
	sem    chan struct{} // one place for each unacknowledged PUBLISH
	unit   int           // U, fixed for the connection
}

// session wraps the in-memory state of paho: it learns the PUBACK of each PUBLISH.
type pubSession struct {
	session.SessionManager
	c *conn
}

// AddToSession adds the packet to the state and watches the PUBACK of a PUBLISH.
func (s pubSession) AddToSession(ctx context.Context, p session.Packet) (<-chan packets.ControlPacket, error) {
	ret, err := s.SessionManager.AddToSession(ctx, p)
	if err == nil && p.Type() == packets.PUBLISH {
		go s.c.acked(ret)
	}
	return ret, err
}

// acked frees the place of a PUBLISH when its PUBACK comes, or the connection ends.
func (c *conn) acked(ret <-chan packets.ControlPacket) {
	resp := <-ret
	select {
	case <-c.sem:
	default:
	}
	if ack, ok := resp.Content.(*packets.Puback); ok && ack.ReasonCode >= reasonRefusedMin {
		c.h.o.stats.PubackRejected.Add(1)
		c.h.o.stats.LastPubackCode.Store(uint32(ack.ReasonCode))
		c.h.emit(Event{Kind: EventPubackRejected, Code: ack.ReasonCode})
	}
}

// end marks the connection as over: the first call decides the reason.
func (c *conn) end(reason int, cause error) {
	c.once.Do(func() { c.reason, c.cause = reason, cause; close(c.dead) })
}

// why returns the reason code of the DISCONNECT that ended the connection, or
// noReason. paho closes the client before it tells why, so a moment is given.
func (c *conn) why() int {
	if !c.local.Load() {
		select {
		case <-c.late:
		case <-time.After(200 * time.Millisecond):
		}
	}
	return int(c.srv.Load())
}
