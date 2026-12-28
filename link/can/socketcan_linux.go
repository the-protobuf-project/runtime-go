//go:build linux

package can

import (
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/the-protobuf-project/runtime-go/link"
)

// SocketCAN is the port over a Linux SocketCAN interface (an AF_CAN socket of type CAN_RAW).
//
// NOT RUN: this file was written from memory of the kernel's documentation (Documentation/networking/can.rst) on a
// machine with no Linux and no CAN interface. It compiles for Linux; it has never opened a socket, sent a frame
// or seen an error frame. What it assumes, and what is to be checked on Linux (a vcan0 for the frames, a real
// adapter for errors): the 16-byte can_frame and the 72-byte canfd_frame; CAN_RAW_RECV_OWN_MSGS gives the
// own-message echo with MSG_CONFIRM in the flags of recvmsg, one echo for each frame written, in order; an error
// frame has CAN_ERR_FLAG in the identifier and the class in its low bits, the controller detail in data[1].
type SocketCAN struct {
	f     *os.File
	rc    syscall.RawConn
	fd    bool
	q     *eventQueue
	mu    sync.Mutex
	tags  []uint32 // the tags of the frames written and not yet echoed
	state State
	once  sync.Once
}

var _ Port = (*SocketCAN)(nil)

// OpenSocketCAN opens the interface (for example "can0") with the socket options of the binding: own messages on,
// error frames of bus-off, controller and restart on, and CAN FD frames when fd is true.
func OpenSocketCAN(name string, fd bool) (*SocketCAN, error) {
	ifi, err := net.InterfaceByName(name)
	if err != nil {
		return nil, fmt.Errorf("link/can: SocketCAN %q: %w", name, err)
	}
	s, err := unix.Socket(unix.AF_CAN, unix.SOCK_RAW|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, unix.CAN_RAW)
	if err != nil {
		return nil, fmt.Errorf("link/can: SocketCAN %q: %w", name, err)
	}
	on := 1
	if fd {
		err = unix.SetsockoptInt(s, unix.SOL_CAN_RAW, unix.CAN_RAW_FD_FRAMES, on)
	}
	if err == nil {
		err = unix.SetsockoptInt(s, unix.SOL_CAN_RAW, unix.CAN_RAW_RECV_OWN_MSGS, on)
	}
	if err == nil {
		err = unix.SetsockoptInt(s, unix.SOL_CAN_RAW, unix.CAN_RAW_ERR_FILTER, unix.CAN_ERR_BUSOFF|unix.CAN_ERR_CRTL|unix.CAN_ERR_RESTARTED)
	}
	if err == nil {
		err = unix.Bind(s, &unix.SockaddrCAN{Ifindex: ifi.Index})
	}
	if err != nil {
		_ = unix.Close(s)
		return nil, fmt.Errorf("link/can: SocketCAN %q: %w", name, err)
	}
	f := os.NewFile(uintptr(s), name)
	rc, err := f.SyscallConn()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("link/can: SocketCAN %q: %w", name, err)
	}
	p := &SocketCAN{f: f, rc: rc, fd: fd, q: newEventQueue(256), state: ErrorActive}
	go p.read()
	return p, nil
}

func openSocketCAN(name string, o options) (Port, error) { return OpenSocketCAN(name, o.fd) }

// Caps: CAN FD when the socket was opened for it. No CapFIFO (the queue of the interface may reorder, from memory) and
// no CapAutoRecover (restart-ms of the interface is not known to the port).
func (p *SocketCAN) Caps() Caps {
	if p.fd {
		return CapFD
	}
	return 0
}

// State is what the error frames said last; error active until one comes.
func (p *SocketCAN) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// Notify has a token when Next may have an event.
func (p *SocketCAN) Notify() <-chan struct{} { return p.q.wake }

// Next gives the next event.
func (p *SocketCAN) Next() (Event, bool) { return p.q.next() }

// Abort cannot drop a frame that the kernel has queued (no such call for a socket): it returns 0. The
// frames go out and their echoes are ignored by the driver, whose tags have moved on.
func (p *SocketCAN) Abort() int { return 0 }

// Recover cannot restart the interface from a socket (that is netlink, "ip link set can0 type can restart",
// or restart-ms of the interface): it is [link.ErrUnsupported] in bus-off and [ErrBadState] otherwise.
func (p *SocketCAN) Recover() error {
	if p.State() != BusOff {
		return ErrBadState
	}
	return fmt.Errorf("link/can: SocketCAN cannot restart the interface (use restart-ms): %w", link.ErrUnsupported)
}

// Close closes the socket and ends the reader.
func (p *SocketCAN) Close() error {
	var err error
	p.once.Do(func() { err = p.f.Close() })
	return err
}

// Write queues a copy of the frame as a can_frame or a canfd_frame.
func (p *SocketCAN) Write(f Frame, tag uint32) error {
	if f.FD && !p.fd {
		return fmt.Errorf("link/can: socket opened without FD: %w", link.ErrUnsupported)
	}
	if p.State() == BusOff || p.State() == Stopped {
		return ErrBusOff
	}
	buf := encodeSocketFrame(f)
	var werr error
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.rc.Control(func(fd uintptr) { _, werr = unix.Write(int(fd), buf) }); err != nil {
		return ErrPortClosed
	}
	switch {
	case errors.Is(werr, unix.EAGAIN), errors.Is(werr, unix.ENOBUFS):
		return ErrQueueFull
	case errors.Is(werr, unix.ENETDOWN):
		return ErrBusOff
	case werr != nil:
		return werr
	}
	p.tags = append(p.tags, tag)
	return nil
}

// read is the goroutine of the socket: frames, echoes and error frames become events.
func (p *SocketCAN) read() {
	buf := make([]byte, 72)
	for {
		var n, flags int
		var rerr error
		err := p.rc.Read(func(fd uintptr) bool {
			n, _, flags, _, rerr = unix.Recvmsg(int(fd), buf, nil, 0)
			return !errors.Is(rerr, unix.EAGAIN)
		})
		if err != nil || rerr != nil {
			return
		}
		p.take(buf[:n], flags&unix.MSG_CONFIRM != 0)
	}
}
