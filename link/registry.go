package link

import (
	"fmt"
	"sync"
)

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
