package transcode

// websocket_shutdown.go is how open WebSocket calls end when the server does.
// net/http does not cover them: a hijacked connection is no longer its own.

import (
	"context"
	"sync"

	"github.com/the-protobuf-project/runtime-go/transcode/apierr"
)

// openSocket is a connection that Shutdown must end: a socket with one call, or
// a connection of channels.
type openSocket interface {
	// shutdown ends every call on it with UNAVAILABLE and, for a connection of
	// channels, closes it. It must not block.
	shutdown()

	// drop closes the connection at once.
	drop()
}

// socketEntry is the openSocket of one call on a socket of its own.
type socketEntry struct {
	s    *session
	conn func()
}

func (e *socketEntry) shutdown() {
	e.s.fail(apierr.ShuttingDown(e.s.h.domain, e.s.call.Method.FullName))
}
func (e *socketEntry) drop() { e.conn() }

// socketSet is the open connections. The zero value is ready.
type socketSet struct {
	mu      sync.Mutex
	open    map[openSocket]struct{}
	closing bool
	empty   chan struct{}
}

// closed reports whether the handler is shutting down.
func (s *socketSet) closed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// add registers a connection. It is false once shutdown has begun.
func (s *socketSet) add(sock openSocket) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open == nil {
		s.open = map[openSocket]struct{}{}
	}
	s.open[sock] = struct{}{}
	return !s.closing
}

// remove forgets a connection, and wakes a shutdown waiting for the last one.
func (s *socketSet) remove(sock openSocket) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.open, sock)
	if s.closing && len(s.open) == 0 && s.empty != nil {
		close(s.empty)
		s.empty = nil
	}
}

// Shutdown ends every open WebSocket call, and every channel, with UNAVAILABLE
// (reason SHUTTING_DOWN), refuses new upgrades and new channels, and waits for
// the connections to finish their closing handshakes. It returns ctx's error, after dropping what is
// left, if they do not finish in time.
//
// [net/http.Server.Shutdown] does not cover hijacked connections, so a
// deployment calls this beside it.
func (h *Handler) Shutdown(ctx context.Context) error {
	set := &h.sockets
	set.mu.Lock()
	set.closing = true
	socks := make([]openSocket, 0, len(set.open))
	for s := range set.open {
		socks = append(socks, s)
	}
	var wait chan struct{}
	if len(set.open) > 0 {
		wait = make(chan struct{})
		set.empty = wait
	}
	set.mu.Unlock()

	for _, s := range socks {
		s.shutdown()
	}
	if wait == nil {
		return nil
	}
	select {
	case <-wait:
		return nil
	case <-ctx.Done():
		set.mu.Lock()
		for sock := range set.open {
			sock.drop()
		}
		set.mu.Unlock()
		return ctx.Err()
	}
}
