package udp

import (
	"context"
	"errors"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/transport"
)

// ErrClosed is returned by Send after Close.
var ErrClosed = errors.New("link/udp: transport closed")

// ErrUnitTooLarge is returned by Send for a unit above the unit size.
var ErrUnitTooLarge = errors.New("link/udp: unit larger than the unit size")

// sock is the transport over a connected datagram socket: one goroutine reads
// it, Send writes it, and Close ends the reader without waiting for a datagram.
type sock struct {
	conn   *net.UDPConn
	mtu    int
	owned  bool
	events chan transport.Event
	done   chan struct{}
	exited chan struct{}
	once   sync.Once
}

var _ transport.Transport = (*sock)(nil)

func newSock(c *net.UDPConn, mtu int, owned bool) *sock {
	s := &sock{conn: c, mtu: mtu, owned: owned, events: make(chan transport.Event),
		done: make(chan struct{}), exited: make(chan struct{})}
	go s.read()
	return s
}

// Facts returns the facts of the binding with the unit size configured.
func (s *sock) Facts() transport.Facts { return facts(s.mtu) }

// Events returns the stream: Up, then Received for each datagram, then Down if the socket failed.
func (s *sock) Events() <-chan transport.Event { return s.events }

// Send writes one datagram. An ICMP refusal from a peer that is not there yet
// loses the unit, as the net would, and is not an error.
func (s *sock) Send(ctx context.Context, unit []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-s.done:
		return ErrClosed
	default:
	}
	if len(unit) > s.mtu {
		return ErrUnitTooLarge
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = s.conn.SetWriteDeadline(dl)
		defer func() { _ = s.conn.SetWriteDeadline(time.Time{}) }()
	}
	if _, err := s.conn.Write(unit); err != nil && !refused(err) {
		select {
		case <-s.done:
			return ErrClosed
		default:
			return err
		}
	}
	return nil
}

// Close ends the reader and closes the Events channel; it closes the socket
// only when it owns it. A borrowed socket keeps working, with no read deadline.
func (s *sock) Close() error {
	var err error
	s.once.Do(func() {
		close(s.done)
		// A past deadline unblocks the read; repeated, because the reader clears a
		// deadline it did not set, and may do so just after the first.
		for done := false; !done; {
			_ = s.conn.SetReadDeadline(time.Unix(1, 0))
			select {
			case <-s.exited:
				done = true
			case <-time.After(5 * time.Millisecond):
			}
		}
		if s.owned {
			err = s.conn.Close()
		} else {
			_ = s.conn.SetReadDeadline(time.Time{})
		}
	})
	return err
}

// refused reports the error of a connected UDP socket after an ICMP port
// unreachable: the peer is not listening yet, which for Link is a lost unit.
func refused(err error) bool { return errors.Is(err, syscall.ECONNREFUSED) }

// emit gives an event to the reader of Events; false once Close was called.
func (s *sock) emit(ev transport.Event) bool {
	select {
	case s.events <- ev:
		return true
	case <-s.done:
		return false
	}
}

// read is the goroutine of the socket.
func (s *sock) read() {
	defer close(s.exited)
	defer close(s.events)
	if !s.emit(transport.Event{Kind: transport.Up, Size: s.mtu}) {
		return
	}
	buf := make([]byte, s.mtu+1) // one more byte shows a datagram that is too long
	for {
		n, err := s.conn.Read(buf)
		select {
		case <-s.done:
			return
		default:
		}
		switch {
		case err == nil:
			if n <= s.mtu && !s.emit(transport.Event{Kind: transport.Received, Data: append([]byte(nil), buf[:n]...)}) {
				return
			}
		case refused(err):
		case isTimeout(err): // a deadline that the caller of Use left behind
			_ = s.conn.SetReadDeadline(time.Time{})
		default:
			s.emit(transport.Event{Kind: transport.Down, Err: err})
			return
		}
	}
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}
