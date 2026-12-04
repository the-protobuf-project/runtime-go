package mqtt_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/the-protobuf-project/runtime-go/streams"
	streamsmqtt "github.com/the-protobuf-project/runtime-go/streams/mqtt"
)

// Every connection keeps itself up. These drop one from the broker's side —
// what a network failure or a broker restart looks like to a client — and check
// the caller does not have to notice.

const quickly = 100 * time.Millisecond

func TestPublishSurvivesADroppedConnection(t *testing.T) {
	addr, srv := testBroker(t, broker{})
	s := connect(t, addr, streamsmqtt.WithClientID("pub-1"), streamsmqtt.WithReconnectDelay(quickly))
	_, m := declare(t, s, subject)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ch, err := m.Subscribe(ctx, subject)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	drop(t, srv, "pub-1")

	// Publish waits out the reconnection rather than failing into it.
	id, err := m.Publish(ctx, subject, event{User: "after"})
	if err != nil {
		t.Fatalf("Publish after a drop: %v", err)
	}
	if got := recv(t, ch, 10*time.Second); got.ID != id {
		t.Errorf("delivered %q, want %q", got.ID, id)
	}
}

// An undurable subscription has nothing kept for it, so a reconnect finds no
// session and has to subscribe again on its own.
func TestSubscribeSurvivesADroppedConnection(t *testing.T) {
	addr, srv := testBroker(t, broker{})
	_, m := declare(t, connect(t, addr, streamsmqtt.WithReconnectDelay(quickly)), subject)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ch, err := m.Subscribe(ctx, subject)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	drop(t, srv, "runtime-go-sub-")

	// What is published while the subscription is down is gone — that is
	// what undurable means — so keep publishing until one arrives.
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		if _, err := m.Publish(ctx, subject, event{User: "again"}); err != nil {
			t.Fatalf("Publish: %v", err)
		}
		select {
		case <-ch:
			return
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("the subscription never came back after its connection dropped")
		}
	}
}

// A durable consumer's session outlives the connection, so what is published
// while it is down is waiting when the connection comes back.
//
// "While it is down" has to be made true rather than hoped for. autopaho dials
// the first reconnection after a drop at once (its constant backoff is zero for
// attempt 0), so the reconnect delay does not keep the consumer away, and a
// publish raced the reconnection. mochi loses a message routed to a session
// in the middle of being taken over: it goes to the old client after its
// in-flight messages were copied to the new one, and is cleared with it. That
// is the broker's window, not the consumer's, but it made this test fail now
// and then on a loaded runner with "nothing arrived within 10s".
//
// So the broker turns the consumer's reconnections away until the message has
// been routed to the session the drop left behind, and only then lets it back.
func TestConsumerLosesNothingAcrossADroppedConnection(t *testing.T) {
	addr, srv := testBroker(t, broker{})
	g := newReconnectGate("billing-", subject)
	if err := srv.AddHook(g, nil); err != nil {
		t.Fatalf("AddHook: %v", err)
	}
	_, m := declare(t, connect(t, addr, streamsmqtt.WithReconnectDelay(quickly)), subject)
	d, _ := streams.AsDurable(m)

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ch, err := d.Consume(ctx, subject, "billing")
	if err != nil {
		t.Fatalf("Consume: %v", err)
	}

	g.close()
	drop(t, srv, "billing-")

	// The consumer has noticed the drop and is being kept away.
	signalled(t, g.refused, 10*time.Second, "the consumer never tried to reconnect after its connection dropped")

	id, err := m.Publish(ctx, subject, event{User: "while-down"})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// mochi acknowledges a publish before it routes it, so Publish returning
	// does not yet mean the session holds the message.
	signalled(t, g.routed, 10*time.Second, "the broker never routed the message")

	g.open()

	got := recv(t, ch, 10*time.Second)
	if got.ID != id {
		t.Errorf("delivered %q, want the message published while it was down, %q", got.ID, id)
	}
	if err := got.Ack(ctx); err != nil {
		t.Errorf("Ack after reconnecting: %v", err)
	}
}

// reconnectGate is a broker hook that, while closed, refuses connections whose
// client id starts with prefix, and reports what happened meanwhile: a refused
// reconnection on refused, and a message on a topic ending in subject having
// been handed to its subscribers on routed.
type reconnectGate struct {
	mochi.HookBase

	prefix, subject string
	closed          atomic.Bool
	refused, routed chan struct{}
}

func newReconnectGate(prefix, subject string) *reconnectGate {
	return &reconnectGate{
		prefix: prefix, subject: "/" + subject,
		refused: make(chan struct{}, 1), routed: make(chan struct{}, 1),
	}
}

func (g *reconnectGate) close() { g.closed.Store(true) }
func (g *reconnectGate) open()  { g.closed.Store(false) }

func (g *reconnectGate) ID() string { return "reconnect-gate" }

func (g *reconnectGate) Provides(b byte) bool {
	return b == mochi.OnConnect || b == mochi.OnPublished
}

// OnConnect returning an error ends the connection before the broker looks at
// the session, so the one the drop left behind is untouched.
func (g *reconnectGate) OnConnect(cl *mochi.Client, _ packets.Packet) error {
	if !g.closed.Load() || !strings.HasPrefix(cl.ID, g.prefix) {
		return nil
	}
	notify(g.refused)
	return packets.ErrServerUnavailable
}

// OnPublished runs after the broker has handed the message to every
// subscription, which for a disconnected durable session means its in-flight
// queue.
func (g *reconnectGate) OnPublished(_ *mochi.Client, pk packets.Packet) {
	if g.closed.Load() && strings.HasSuffix(pk.TopicName, g.subject) {
		notify(g.routed)
	}
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func signalled(t *testing.T, ch <-chan struct{}, within time.Duration, failure string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(within):
		t.Fatal(failure)
	}
}
