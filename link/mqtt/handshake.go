package mqtt

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session/state"

	"github.com/the-protobuf-project/runtime-go/link"
)

// connect makes one connection that reaches transport up, or returns why not.
// It follows the order of spec.md 4.7 Transport up: CONNACK success, Receive
// Maximum not 0 (else DISCONNECT 0x82 and no SUBSCRIBE), QoS 1 available, the
// wildcard allowed for a host with no list (else DISCONNECT 0x00, no SUBSCRIBE,
// the application is told 0xA2), every SUBACK 0x01, U of at least 20 (else
// DISCONNECT 0x00, the application is told 0x95).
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
	rm, qos, mps, wild := Absent, byte(maxQoSOfTheBinding), Absent, true
	if p := ca.Properties; p != nil {
		wild = p.WildcardSubAvailable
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
	if !wild && !c.h.device && len(c.h.o.devices) == 0 { // a host with no list needs the wildcard: no SUBSCRIBE
		return c.h.refusedWith(reasonNoWildcard, errors.New("link/mqtt: the broker has no wildcard subscription and no devices are listed"))
	}
	if serr := c.subscribe(ctx); serr != nil {
		return serr
	}
	u, err := UnitSize(c.h.o.unitSize, mps, c.h.topicLen(), 1)
	if err != nil {
		code := byte(0)
		if errors.Is(err, ErrUnitTooSmall) {
			code = reasonTooLarge
		}
		return c.h.refusedWith(code, err)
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
	if h.o.dialer != nil {
		return h.dialFunc(ctx)
	}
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
