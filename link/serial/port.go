//go:build darwin || (linux && !ppc && !ppc64 && !ppc64le)

package serial

import (
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrClosed is returned by Send after Close.
var ErrClosed = errors.New("link/serial: transport closed")

// readChunk is the largest piece of the byte stream given to Link at once.
const readChunk = 4096

// port is the transport over the descriptor of a tty: one goroutine reads it,
// Send writes it, and both wait with select or poll together with a wake-up pipe
// that Close writes, so that Close ends a blocked read or write without closing
// the descriptor under them.
type port struct {
	fd     int
	file   *os.File // the borrowed file, kept alive; nil when the port owns the descriptor
	mtu    int
	wakeR  int
	wakeW  int
	events chan transport.Event
	done   chan struct{}
	exited chan struct{}
	send   chan struct{} // one place: the writer holds it
	once   sync.Once
}

var _ transport.Transport = (*port)(nil)

func newPort(fd int, file *os.File, mtu int) (*port, error) {
	var p [2]int
	if err := unix.Pipe(p[:]); err != nil {
		return nil, err
	}
	for _, f := range p {
		unix.CloseOnExec(f)
		if err := unix.SetNonblock(f, true); err != nil {
			_ = unix.Close(p[0])
			_ = unix.Close(p[1])
			return nil, err
		}
	}
	t := &port{fd: fd, file: file, mtu: mtu, wakeR: p[0], wakeW: p[1], events: make(chan transport.Event),
		done: make(chan struct{}), exited: make(chan struct{}), send: make(chan struct{}, 1)}
	t.send <- struct{}{}
	go t.read()
	return t, nil
}

// Facts returns the facts of a line: ordered, nothing else, with the packet size configured.
func (p *port) Facts() transport.Facts { return facts(p.mtu) }

// Events returns the stream: Up, then Received for each chunk of bytes, then Down if the line failed.
func (p *port) Events() <-chan transport.Event { return p.events }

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
	select {
	case <-p.done:
		return ErrClosed
	default:
	}
	for len(unit) > 0 {
		n, err := unix.Write(p.fd, unit)
		switch {
		case err == nil:
			unit = unit[n:]
		case errors.Is(err, unix.EINTR):
		case errors.Is(err, unix.EAGAIN):
			if werr := p.await(ctx); werr != nil {
				return werr
			}
		default:
			return err
		}
	}
	return nil
}

// await waits until the line takes bytes again; slices of 20 ms let it see ctx.
func (p *port) await(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ready, woken, err := waitFd(p.fd, p.wakeR, true, 20*time.Millisecond)
		switch {
		case err != nil:
			return err
		case woken:
			return ErrClosed
		case ready:
			return nil
		}
	}
}

// Close ends the reader and the writer, closes the Events channel, and closes
// the descriptor if the port opened it. It is safe to call twice.
func (p *port) Close() error {
	var err error
	p.once.Do(func() {
		close(p.done)
		_, _ = unix.Write(p.wakeW, []byte{1}) // never read again: every waiter wakes, now and later
		<-p.exited
		<-p.send // the writer, if any, is out of its call; no one writes after this
		if p.file == nil {
			err = unix.Close(p.fd)
		}
		_ = unix.Close(p.wakeR)
		_ = unix.Close(p.wakeW)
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
	buf := make([]byte, readChunk)
	for {
		_, woken, err := waitFd(p.fd, p.wakeR, false, -1)
		if err != nil {
			p.emit(transport.Event{Kind: transport.Down, Err: err})
			return
		}
		if woken {
			return
		}
		n, err := unix.Read(p.fd, buf)
		switch {
		case errors.Is(err, unix.EAGAIN), errors.Is(err, unix.EINTR):
		case err != nil:
			p.emit(transport.Event{Kind: transport.Down, Err: err})
			return
		case n == 0: // hang-up: the other side of a pty closed, or the modem dropped
			p.emit(transport.Event{Kind: transport.Down, Err: io.EOF})
			return
		case !p.emit(transport.Event{Kind: transport.Received, Data: append([]byte(nil), buf[:n]...)}):
			return
		}
	}
}
