package link

import (
	"context"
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

// subscription is one subscriber of a topic: a non-blocking offer, the question
// whether it has room, and the function that closes what it feeds. The owner
// calls offer and room, so they never wait.
type subscription struct {
	key   int
	offer func(Message) offerResult
	room  func() bool // true when the next offer finds a place; only the owner makes offers, so it stays true until then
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

// deliver offers a message to every subscriber, each with its own copy of the
// payload after the first. The answer is OK when one took it, BUSY when none did
// and one could decode it but is full, MALFORMED when every one failed to decode
// it, NO_HANDLER when nobody subscribes.
//
// An acknowledged message is all or none: when any subscriber has no room it is
// offered to nobody and answered BUSY, so the publisher sends it again to all, no
// subscriber loses it and none gets it twice. The slowest subscriber therefore
// delays the acknowledgement for all. A best-effort message goes to each
// subscriber that has room; a full one loses its copy, as the contract of a
// best-effort publish allows.
func (r *registry) deliver(m Message) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	subs := r.subs[routeKey(m.Channel, m.ID)]
	if len(subs) == 0 {
		return core.ErrNoHandler
	}
	if m.Acknowledged {
		for _, s := range subs {
			if !s.room() {
				return core.ErrBusy
			}
		}
	}
	var taken, full bool
	for i, s := range subs {
		c := m
		if i < len(subs)-1 { // a subscriber may change what Bytes returns: the last one gets the original, the others copies made before it is out
			c.data = append([]byte(nil), m.data...)
		}
		switch s.offer(c) {
		case offerTaken:
			taken = true
		case offerFull:
			full = true
		}
	}
	switch {
	case taken:
		return nil
	case full:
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

// subscribeWith registers offer for t until ctx ends or the link closes; room
// says whether the next offer will find a place, and end is called once, after
// the last offer, to close what the subscription feeds. Any number of
// subscriptions of one topic are allowed: each gets every message.
func (l *link) subscribeWith(ctx context.Context, t Topic, offer func(Message) offerResult, room func() bool, end func()) error {
	if err := l.usable(); err != nil {
		return err
	}
	if err := l.checkRoute(t.Channel, t.ID); err != nil {
		return err
	}
	s := &subscription{key: routeKey(t.Channel, t.ID), offer: offer, room: room, end: end}
	if !l.reg.add(s) {
		return ErrClosed
	}
	s.watch(context.AfterFunc(ctx, func() { l.reg.remove(s) }))
	return nil
}
