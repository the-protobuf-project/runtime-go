package link

import (
	"context"
	"fmt"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

// offerResult says what one subscription did with a message.
type offerResult uint8

const (
	offerTaken offerResult = iota // queued
	offerFull                     // no room: the peer is answered BUSY
	offerBad                      // the payload does not decode
)

// subscription is one subscriber of a topic: a non-blocking offer and the
// function that closes what it feeds. The owner calls offer, so it never waits.
type subscription struct {
	key   int
	offer func(Message) offerResult
	close sync.Once
	end   func()
	mu    sync.Mutex
	stop  func() bool // stops the watcher of the context
	dead  bool
}

// shut ends the watcher of the context and closes what the subscription feeds, once.
func (s *subscription) shut() {
	s.mu.Lock()
	s.dead = true
	stop := s.stop
	s.mu.Unlock()
	if stop != nil {
		stop()
	}
	s.close.Do(s.end)
}

// watch keeps the function that stops the watcher of the context, unless the subscription ended already.
func (s *subscription) watch(stop func() bool) {
	s.mu.Lock()
	dead := s.dead
	if !dead {
		s.stop = stop
	}
	s.mu.Unlock()
	if dead {
		stop()
	}
}

// handler is what Serve and ServeStream register for one method.
type handler struct {
	unary  Handler
	stream StreamHandler
}

// registry holds the local tables of subscriptions and handlers: the link has
// no subscribe message in v1, so a subscription is local (spec.md 7.2). The
// owner reads it inside the callbacks, any goroutine changes it.
type registry struct {
	mu       sync.RWMutex
	subs     map[int][]*subscription
	handlers map[int]*handler
	closed   bool
}

func (r *registry) init() {
	r.subs, r.handlers = map[int][]*subscription{}, map[int]*handler{}
}

// routeKey is the local key of a topic or method.
func routeKey(channel, id int) int { return channel<<16 | id }

// checkRoute refuses a channel or an id that no message can carry.
func (l *link) checkRoute(channel, id int) error {
	if channel < 1 || channel > 15 || id < 32 || id > 12287 {
		return fmt.Errorf("%w: channel %d id %d", ErrInvalidArgument, channel, id)
	}
	return nil
}

// deliver offers a message to every subscriber: OK when one took it, BUSY when
// one could decode it but is full, MALFORMED when every one failed to decode it,
// NO_HANDLER when nobody subscribes.
func (r *registry) deliver(m Message) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	subs := r.subs[routeKey(m.Channel, m.ID)]
	if len(subs) == 0 {
		return core.ErrNoHandler
	}
	var full bool
	for _, s := range subs {
		switch s.offer(m) {
		case offerTaken:
			return nil
		case offerFull:
			full = true
		}
	}
	if full {
		return core.ErrBusy
	}
	return ErrInvalidArgument
}

// add registers a subscription; false when the link is closed.
func (r *registry) add(s *subscription) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.subs[s.key] = append(r.subs[s.key], s)
	return true
}

// remove ends a subscription and closes what it feeds.
func (r *registry) remove(s *subscription) {
	r.mu.Lock()
	list := r.subs[s.key]
	for i, x := range list {
		if x == s {
			r.subs[s.key] = append(list[:i:i], list[i+1:]...)
			break
		}
	}
	if len(r.subs[s.key]) == 0 {
		delete(r.subs, s.key)
	}
	r.mu.Unlock()
	s.shut()
}

// handler returns the handler of a method, or nil.
func (r *registry) handler(channel, id int) *handler {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.handlers[routeKey(channel, id)]
}

// serve registers a handler; one for each channel and id.
func (r *registry) serve(m Method, h *handler) (func(), error) {
	key := routeKey(m.Channel, m.ID)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if r.handlers[key] != nil {
		return nil, fmt.Errorf("%w: channel %d id %d is already served", ErrInvalidArgument, m.Channel, m.ID)
	}
	r.handlers[key] = h
	return func() {
		r.mu.Lock()
		if r.handlers[key] == h {
			delete(r.handlers, key)
		}
		r.mu.Unlock()
	}, nil
}

// closeAll ends every subscription; later ones are refused.
func (r *registry) closeAll() {
	r.mu.Lock()
	r.closed = true
	var all []*subscription
	for _, l := range r.subs {
		all = append(all, l...)
	}
	r.subs = map[int][]*subscription{}
	r.mu.Unlock()
	for _, s := range all {
		s.shut()
	}
}

// subscribe registers offer for t until ctx ends or the link closes; end is
// called once, after the last offer, to close what the subscription feeds.
func (l *link) subscribeWith(ctx context.Context, t Topic, offer func(Message) offerResult, end func()) error {
	if err := l.usable(); err != nil {
		return err
	}
	if err := l.checkRoute(t.Channel, t.ID); err != nil {
		return err
	}
	s := &subscription{key: routeKey(t.Channel, t.ID), offer: offer, end: end}
	if !l.reg.add(s) {
		return ErrClosed
	}
	s.watch(context.AfterFunc(ctx, func() { l.reg.remove(s) }))
	return nil
}
