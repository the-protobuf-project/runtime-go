package serial

import (
	"context"
	"errors"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/windows"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrClosed is returned by Send after Close.
var ErrClosed = errors.New("link/serial: transport closed")

// readChunk is the largest piece of the byte stream given to Link at once.
const readChunk = 4096

// slice is how often a write that waits looks at its context, and how long a read that gave nothing waits, in milliseconds.
const slice = 20

// call is one overlapped call at a time. It is part of the port, on the heap, because the kernel writes to ov and buf
// while the call is open.
type call struct {
	ov  windows.Overlapped
	ev  windows.Handle
	buf [readChunk]byte
}

// port is the transport over the handle of a COM port: one goroutine reads it, Send writes it, both with overlapped
// calls, and both wait for their call together with the event stop that Close sets, so that Close ends a blocked read or
// write without closing the handle under them.
type port struct {
	h      windows.Handle
	file   *os.File // the borrowed file, kept alive; nil when the port owns the handle
	mtu    int
	stop   windows.Handle
	rd, wr call
	events chan transport.Event
	done   chan struct{}
	exited chan struct{}
	send   chan struct{} // one place: the writer holds it
	once   sync.Once
}

var _ transport.Transport = (*port)(nil)

func newPort(h windows.Handle, file *os.File, mtu int) (*port, error) {
	t := &port{h: h, file: file, mtu: mtu, events: make(chan transport.Event), done: make(chan struct{}),
		exited: make(chan struct{}), send: make(chan struct{}, 1)}
	for _, ev := range []*windows.Handle{&t.stop, &t.rd.ev, &t.wr.ev} {
		var err error
		if *ev, err = windows.CreateEvent(nil, 1, 0, nil); err != nil {
			t.closeEvents()
			return nil, err
		}
	}
	t.send <- struct{}{}
	go t.read()
	return t, nil
}

func (p *port) closeEvents() {
	for _, ev := range []windows.Handle{p.stop, p.rd.ev, p.wr.ev} {
		if ev != 0 {
			_ = windows.CloseHandle(ev)
		}
	}
}

// Facts returns the facts of a line: ordered, nothing else, with the packet size configured.
func (p *port) Facts() transport.Facts { return facts(p.mtu) }

// Events returns the stream: Up, then Received for each chunk of bytes, then Down if the line failed.
func (p *port) Events() <-chan transport.Event { return p.events }

// await runs one overlapped call to its end and returns its count of bytes. It cancels the call when ctx ends or Close
// was called, and returns only when the kernel is done with the buffer.
func (p *port) await(ctx context.Context, c *call, start func(n *uint32, ov *windows.Overlapped) error) (int, error) {
	// The low bit keeps the end of the call from the completion port of a borrowed file, which would not know it.
	c.ov = windows.Overlapped{HEvent: c.ev | 1}
	var n uint32
	if err := start(&n, &c.ov); err != nil && !errors.Is(err, windows.ERROR_IO_PENDING) {
		return 0, err
	}
	wait := uint32(windows.INFINITE)
	if ctx.Done() != nil {
		wait = slice
	}
	for {
		which, err := windows.WaitForMultipleObjects([]windows.Handle{c.ev, p.stop}, false, wait)
		switch {
		case err == nil && which == windows.WAIT_OBJECT_0:
			err = windows.GetOverlappedResult(p.h, &c.ov, &n, false)
			return int(n), err
		case err == nil && which == windows.WAIT_OBJECT_0+1:
			err = ErrClosed
		case err == nil || errors.Is(err, windows.Errno(windows.WAIT_TIMEOUT)):
			if err = ctx.Err(); err == nil {
				continue
			}
		}
		_ = windows.CancelIoEx(p.h, &c.ov)
		_ = windows.GetOverlappedResult(p.h, &c.ov, &n, true)
		return 0, err
	}
}

// Send writes the bytes of one unit to the line, all of them, in order. It
// waits while the line does not take them, until ctx ends or Close is called.
func (p *port) Send(ctx context.Context, unit []byte) error {
	select {
	case <-p.send:
	case <-p.done:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { p.send <- struct{}{} }()
	for len(unit) > 0 {
		select {
		case <-p.done:
			return ErrClosed
		default:
		}
		k := copy(p.wr.buf[:], unit)
		n, err := p.await(ctx, &p.wr, func(n *uint32, ov *windows.Overlapped) error { return windows.WriteFile(p.h, p.wr.buf[:k], n, ov) })
		if err != nil {
			return err
		}
		unit = unit[n:]
	}
	return nil
}

// Close ends the reader and the writer, closes the Events channel, and closes
// the handle if the port opened it. It is safe to call twice.
func (p *port) Close() error {
	var err error
	p.once.Do(func() {
		close(p.done)
		_ = windows.SetEvent(p.stop) // never reset: every waiter wakes, now and later
		<-p.exited
		<-p.send // the writer, if any, is out of its call; no one writes after this
		if p.file == nil {
			err = windows.CloseHandle(p.h)
		}
		p.closeEvents()
	})
	return err
}

// emit gives an event to the reader of Events; false once Close was called.
func (p *port) emit(ev transport.Event) bool {
	select {
	case p.events <- ev:
		return true
	case <-p.done:
		return false
	}
}

// read is the goroutine of the line.
func (p *port) read() {
	defer close(p.exited)
	defer close(p.events)
	if !p.emit(transport.Event{Kind: transport.Up, Size: p.mtu}) {
		return
	}
	for {
		n, err := p.await(context.Background(), &p.rd, func(n *uint32, ov *windows.Overlapped) error { return windows.ReadFile(p.h, p.rd.buf[:], n, ov) })
		switch {
		case errors.Is(err, ErrClosed):
			return
		case err != nil: // the adapter was pulled out
			p.emit(transport.Event{Kind: transport.Down, Err: err})
			return
		case n == 0: // the timeouts of a borrowed port may end a read with nothing
			select {
			case <-p.done:
				return
			case <-time.After(slice * time.Millisecond):
			}
		case !p.emit(transport.Event{Kind: transport.Received, Data: append([]byte(nil), p.rd.buf[:n]...)}):
			return
		}
	}
}
