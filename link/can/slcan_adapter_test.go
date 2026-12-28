package can_test

import (
	"bytes"
	"context"
	"strings"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// adapter is a fake slcan adapter written from the same memory as the port: it answers CR to a command, "z" CR or
// "Z" CR to a frame, and passes the frame to the other adapter once that one has been opened with O.
type adapter struct {
	ev     chan transport.Event
	peer   *adapter
	mu     sync.Mutex
	open   bool
	buf    []byte
	cmds   []string   // every line it was given that is not a frame
	frames []string   // every frame line it was given
	cm     sync.Mutex // guards closed and every send on ev: a send must not meet the close
	closed bool
	done   chan struct{}
}

func slcanWire() (*adapter, *adapter) {
	a, b := newAdapter(), newAdapter()
	a.peer, b.peer = b, a
	return a, b
}

func newAdapter() *adapter {
	a := &adapter{ev: make(chan transport.Event, 4096), done: make(chan struct{})}
	a.ev <- transport.Event{Kind: transport.Up, Size: 64}
	return a
}

func (a *adapter) Facts() transport.Facts         { return transport.Facts{MTU: 64, Ordered: true} }
func (a *adapter) Events() <-chan transport.Event { return a.ev }

func (a *adapter) Close() error {
	a.cm.Lock()
	defer a.cm.Unlock()
	if !a.closed {
		a.closed = true
		close(a.done)
		close(a.ev)
	}
	return nil
}

func (a *adapter) emit(b string) {
	a.cm.Lock()
	defer a.cm.Unlock()
	if a.closed {
		return
	}
	select {
	case a.ev <- transport.Event{Kind: transport.Received, Data: []byte(b)}:
	default: // 4096 events are more than any test here leaves unread
	}
}

func (a *adapter) Send(_ context.Context, unit []byte) error {
	var forward []string
	a.mu.Lock()
	a.buf = append(a.buf, unit...)
	for {
		i := bytes.IndexByte(a.buf, '\r')
		if i < 0 {
			break
		}
		line := string(a.buf[:i])
		a.buf = a.buf[i+1:]
		switch {
		case strings.HasPrefix(line, "t"):
			a.frames = append(a.frames, line)
			a.emit("z\r")
			forward = append(forward, line+"\r")
		case strings.HasPrefix(line, "T"):
			a.frames = append(a.frames, line)
			a.emit("Z\r")
			forward = append(forward, line+"\r")
		default:
			a.cmds = append(a.cmds, line)
			a.open = a.open || line == "O"
			a.open = a.open && line != "C"
			a.emit("\r")
		}
	}
	a.mu.Unlock()
	for _, l := range forward { // outside the lock: the other adapter may be sending to this one
		a.peer.deliver(l)
	}
	return nil
}

func (a *adapter) deliver(s string) {
	a.mu.Lock()
	open := a.open
	a.mu.Unlock()
	if open {
		a.emit(s)
	}
}

// seen is what the adapter was given so far.
func (a *adapter) seen() (cmds, frames []string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.cmds...), append([]string(nil), a.frames...)
}
