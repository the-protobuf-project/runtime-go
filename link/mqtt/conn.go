package mqtt

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session"
	"github.com/eclipse/paho.golang/paho/session/state"

	"github.com/the-protobuf-project/runtime-go/link"
)

// Reason codes of MQTT 5 that the binding sends or tests.
const (
	reasonNormal       = 0x00
	reasonProtocol     = 0x82
	reasonTakenOver    = 0x8E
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

// connect makes one connection that reaches transport up, or returns why not.
// It follows the order of spec.md 4.7 Transport up: CONNACK success, Receive
// Maximum not 0 (else DISCONNECT 0x82 and no SUBSCRIBE), QoS 1 available, every
// SUBACK 0x01, U of at least 20.
func (h *hub) connect(ctx context.Context) (*conn, error) {
	nc, err := h.dialAny(ctx)
	if err != nil {
		return nil, err
	}
	c := &conn{h: h, dead: make(chan struct{}), late: make(chan struct{}), reason: noReason}
	c.srv.Store(noReason)
	c.sess = pubSession{state.NewInMemory(), c}
	c.cl = paho.NewClient(paho.ClientConfig{ClientID: h.clientID, Conn: packets.NewThreadSafeConn(nc), Session: c.sess,
		PacketTimeout: h.o.timeout, OnPublishReceived: []func(paho.PublishReceived) (bool, error){c.onPublish},
		OnServerDisconnect: func(d *paho.Disconnect) {
			c.srv.Store(int32(d.ReasonCode))
			c.lateAt.Do(func() { close(c.late) })
			c.end(int(d.ReasonCode), nil)
		},
		OnClientError: func(err error) { c.lateAt.Do(func() { close(c.late) }); c.end(noReason, err) }})
	rm := uint16(h.o.handOver)
	cp := &paho.Connect{ClientID: h.clientID, KeepAlive: h.o.keepAlive, CleanStart: true,
		Properties: &paho.ConnectProperties{ReceiveMaximum: &rm}}
	if h.o.username != "" {
		cp.Username, cp.UsernameFlag = h.o.username, true
		cp.Password, cp.PasswordFlag = h.o.password, len(h.o.password) > 0
	}
	ca, err := c.cl.Connect(ctx, cp)
	if err != nil {
		_ = c.sess.Close()
		return nil, h.refused(ca, err)
	}
	go func() { <-c.cl.Done(); c.end(noReason, nil); _ = c.sess.Close() }()
	if err := c.check(ctx, ca); err != nil {
		c.stop(0)
		return nil, err
	}
	return c, nil
}

// refused is the error of a CONNECT that failed, with the CONNACK code.
func (h *hub) refused(ca *paho.Connack, err error) error {
	code := byte(0)
	if ca != nil {
		code = ca.ReasonCode
	}
	h.emit(Event{Kind: EventRefused, Code: code, Err: err})
	return fmt.Errorf("link/mqtt: connect: %w", err)
}

// check applies the rules of transport up to a connection that has a CONNACK.
func (c *conn) check(ctx context.Context, ca *paho.Connack) error {
	rm, qos, mps := Absent, byte(maxQoSOfTheBinding), Absent
	if p := ca.Properties; p != nil {
		if p.ReceiveMaximum != nil {
			rm = int(*p.ReceiveMaximum)
		}
		if p.MaximumQoS != nil {
			qos = *p.MaximumQoS
		}
		if p.MaximumPacketSize != nil {
			mps = int(*p.MaximumPacketSize)
		}
	}
	n, err := InflightLimit(rm)
	if err != nil {
		_ = c.cl.Disconnect(&paho.Disconnect{ReasonCode: reasonProtocol})
		return c.h.refusedWith(reasonProtocol, err)
	}
	if qos < maxQoSOfTheBinding {
		return c.h.refusedWith(0, fmt.Errorf("link/mqtt: the broker has no QoS 1 (Maximum QoS %d)", qos))
	}
	if serr := c.subscribe(ctx); serr != nil {
		return serr
	}
	u, err := UnitSize(c.h.o.unitSize, mps, c.h.topicLen(), 1)
	if err != nil {
		return c.h.refusedWith(0, err)
	}
	c.unit, c.sem = u, make(chan struct{}, min(n, c.h.o.inflight))
	return nil
}

// subscribe asks for the filters of the hub, each with QoS 1, No Local, Retain Handling 2.
func (c *conn) subscribe(ctx context.Context) error {
	subs := make([]paho.SubscribeOptions, 0, 4)
	for _, f := range c.h.filters() {
		subs = append(subs, paho.SubscribeOptions{Topic: f, QoS: 1, NoLocal: true, RetainHandling: 2})
	}
	sa, err := c.cl.Subscribe(ctx, &paho.Subscribe{Subscriptions: subs})
	code := byte(0)
	if sa != nil {
		for _, r := range sa.Reasons {
			if r != grantedQoS1 && code == 0 {
				code = r
			}
		}
	}
	if err == nil && code != 0 {
		err = fmt.Errorf("link/mqtt: the broker granted a lower QoS (reason code 0x%02X)", code)
	}
	if err != nil {
		return c.h.refusedWith(code, fmt.Errorf("link/mqtt: subscribe: %w", err))
	}
	return nil
}

// stop ends the connection with a DISCONNECT of the given reason code.
func (c *conn) stop(code byte) {
	c.local.Store(true)
	_ = c.cl.Disconnect(&paho.Disconnect{ReasonCode: code})
	c.end(noReason, nil)
}

// dialAny tries each broker address in turn.
func (h *hub) dialAny(ctx context.Context) (net.Conn, error) {
	var last error
	for _, b := range h.o.brokers {
		a, err := brokerAddress(b)
		if err != nil {
			return nil, err
		}
		nc, err := dialBroker(ctx, a, h.o)
		if err == nil {
			return nc, nil
		}
		last = err
	}
	h.emit(Event{Kind: EventRefused, Err: last})
	return nil, fmt.Errorf("link/mqtt: dial: %w", errors.Join(last, link.ErrNotOpen))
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
