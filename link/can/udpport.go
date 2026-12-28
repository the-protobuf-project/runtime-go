package can

import (
	"fmt"
	"net"
	"strings"
	"sync"

	"github.com/the-protobuf-project/runtime-go/link"
)

// UDP is a port that is not a bus: one CAN frame in each datagram between two sockets, for two nodes on 127.0.0.1 in a
// test (the bytes are in the design note of this package). There is no arbitration, no acknowledgement and no error state: the port
// is always error-active, a frame is "sent" when its datagram is written, and a datagram that the loopback drops is lost for good,
// which the binding repairs as it does a lost frame. It is for tests; no real device speaks this.
type UDP struct {
	conn  *net.UDPConn
	peer  *net.UDPAddr
	q     *eventQueue
	mu    sync.Mutex
	state State
	once  sync.Once
}

var _ Port = (*UDP)(nil)

// OpenUDP listens on local and sends every frame to peer, for example "127.0.0.1:9000" and "127.0.0.1:9001".
func OpenUDP(local, peer string) (*UDP, error) {
	la, err := net.ResolveUDPAddr("udp", local)
	if err != nil {
		return nil, fmt.Errorf("link/can: udp local %q: %w", local, err)
	}
	pa, err := net.ResolveUDPAddr("udp", peer)
	if err != nil {
		return nil, fmt.Errorf("link/can: udp peer %q: %w", peer, err)
	}
	conn, err := net.ListenUDP("udp", la)
	if err != nil {
		return nil, fmt.Errorf("link/can: udp: %w", err)
	}
	_ = conn.SetReadBuffer(1 << 20) // a burst of frames of a unit must not overflow the default of the system: the loopback does not pace
	_ = conn.SetWriteBuffer(1 << 20)
	p := &UDP{conn: conn, peer: pa, q: newEventQueue(256), state: ErrorActive}
	go p.read()
	return p, nil
}

// openUDP opens "LOCAL,PEER" for [Connect].
func openUDP(rest string) (Port, error) {
	local, peer, ok := strings.Cut(rest, ",")
	if !ok || local == "" || peer == "" {
		return nil, fmt.Errorf("link/can: udp wants LOCAL,PEER, not %q: %w", rest, link.ErrInvalidArgument)
	}
	return OpenUDP(local, peer)
}

// LocalAddr is the address the port listens on (useful when it was opened with port 0).
func (p *UDP) LocalAddr() net.Addr { return p.conn.LocalAddr() }

// Caps: CAN FD, and the order of the writes.
func (p *UDP) Caps() Caps { return CapFD | CapFIFO }

// State is error-active until the port is closed, then stopped.
func (p *UDP) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// Notify has a token when Next may have an event.
func (p *UDP) Notify() <-chan struct{} { return p.q.wake }

// Next gives the next event.
func (p *UDP) Next() (Event, bool) { return p.q.next() }

// Abort has nothing to drop: a frame is on its way when Write returns.
func (p *UDP) Abort() int { return 0 }

// Recover is [ErrBadState]: the port has no bus-off.
func (p *UDP) Recover() error { return ErrBadState }

// Close closes the socket and ends the reader.
func (p *UDP) Close() error {
	var err error
	p.once.Do(func() {
		p.mu.Lock()
		p.state = Stopped
		p.mu.Unlock()
		err = p.conn.Close()
	})
	return err
}

// Write sends the datagram of the frame and reports it as sent at once.
func (p *UDP) Write(f Frame, tag uint32) error {
	if p.State() == Stopped {
		return ErrPortClosed
	}
	if _, err := p.conn.WriteToUDP(encodeUDP(f), p.peer); err != nil {
		return fmt.Errorf("link/can: udp: %w", err)
	}
	p.q.push(Event{Kind: EvSent, Tag: tag, OK: true})
	return nil
}

// read is the goroutine of the socket: each datagram that is a frame is an event; the others are dropped without a word.
func (p *UDP) read() {
	buf := make([]byte, 2048)
	for {
		n, _, err := p.conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		if f, err := decodeUDP(buf[:n]); err == nil {
			p.q.push(Event{Kind: EvFrame, Frame: f})
		}
	}
}
