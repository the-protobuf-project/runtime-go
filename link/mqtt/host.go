package mqtt

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link"
)

// acceptBacklog is how many new links wait for Accept; a device that would be a
// further one is ignored until one is taken (it sends HELLOs again).
const acceptBacklog = 16

// ErrClosed is returned by Accept after Close.
var ErrClosed = errors.New("link/mqtt: host closed")

// Host is the host end of spec.md 4.7: one connection to the broker, one
// subscription (the wildcard, or one for each listed device), and one link for
// each device. A device is heard when a unit comes from it; the binding then
// starts its link, at most [WithMaxLinks] of them, and Accept gives it out.
type Host struct {
	h      *hub
	cfg    link.Config
	accept chan acceptedLink
	closed chan struct{}
	once   sync.Once

	mu      sync.Mutex
	started int // links started from received topics that are not closed
}

type acceptedLink struct {
	lk link.Link
	id string
}

// Listen starts the connection of a host and returns at once, as [Connect]
// does. Its options are those of [Connect] with [WithDevices], [WithMaxLinks] and no device_id.
func Listen(ctx context.Context, cfg link.Config, opts ...Option) (*Host, error) {
	o, err := collect(false, opts)
	if err != nil {
		return nil, err
	}
	if cerr := ctx.Err(); cerr != nil {
		return nil, cerr
	}
	h, err := newHub(o, false)
	if err != nil {
		return nil, err
	}
	s := &Host{h: h, cfg: cfg, accept: make(chan acceptedLink, acceptBacklog), closed: make(chan struct{})}
	h.starter = s.heard
	h.start()
	return s, nil
}

// heard starts the link of a device that sent a unit, unless the bound or the backlog forbids it.
func (s *Host) heard(id string, _ *conn) *port {
	s.mu.Lock()
	if s.started >= s.h.o.maxLinks || len(s.accept) == cap(s.accept) {
		s.mu.Unlock()
		return nil
	}
	s.started++
	s.mu.Unlock()
	lk, p, err := s.start(id)
	if err != nil {
		s.release()
		return nil
	}
	p.onClose = s.release
	s.accept <- acceptedLink{lk, id} // the handler is the only sender and a place was free
	return p
}

func (s *Host) release() {
	s.mu.Lock()
	s.started--
	s.mu.Unlock()
}

// start makes the port and the link of one device.
func (s *Host) start(id string) (link.Link, *port, error) {
	p, err := s.h.newPort(id, ToDevice, false)
	if err != nil {
		return nil, nil, err
	}
	lk, err := link.Start(p, s.cfg, link.Owned)
	if err != nil {
		p.shut()
		return nil, nil, err
	}
	return lk, p, nil
}

// Accept returns the link of the next device that was heard, and its device_id.
// It returns when ctx ends or the host closes.
func (s *Host) Accept(ctx context.Context) (link.Link, string, error) {
	select {
	case a := <-s.accept:
		return a.lk, a.id, nil
	case <-ctx.Done():
		return nil, "", ctx.Err()
	case <-s.closed:
		return nil, "", ErrClosed
	}
}

// Open starts the link of a device that the application names (a device it lists
// is served at once, and one of a wildcard host may be named too). A device
// that has a link, or that is not in [WithDevices] when that list was given, is
// [link.ErrInvalidArgument].
func (s *Host) Open(id string) (link.Link, error) {
	if !ValidDeviceID(id) || len(s.h.o.devices) > 0 && !slices.Contains(s.h.o.devices, id) {
		return nil, fmt.Errorf("link/mqtt: device %q is not served by this host: %w", id, link.ErrInvalidArgument)
	}
	s.h.mu.Lock()
	_, has := s.h.ports[id]
	s.h.mu.Unlock()
	if has {
		return nil, fmt.Errorf("link/mqtt: device %q has a link: %w", id, link.ErrInvalidArgument)
	}
	lk, _, err := s.start(id)
	return lk, err
}

// Links is the number of devices that have a link now.
func (s *Host) Links() int {
	s.h.mu.Lock()
	defer s.h.mu.Unlock()
	return len(s.h.ports)
}

// Stats returns the counters of the host connection.
func (s *Host) Stats() *Stats { return s.h.o.stats }

// Close ends the connection with a DISCONNECT, closes the transports of every
// link and the links that wait for Accept. It is safe to call twice.
func (s *Host) Close() error {
	s.once.Do(func() {
		close(s.closed)
		s.h.close()
		for {
			select {
			case a := <-s.accept:
				_ = a.lk.Close()
			default:
				return
			}
		}
	})
	return nil
}
