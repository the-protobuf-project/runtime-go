package peer

import (
	"bufio"
	"context"
	"io"
	"net"
	"strings"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/core"
)

const (
	maxSleep    = 5 * time.Millisecond
	clockOrigin = 1000 // the link never gets time 0
)

// lockstepOnly are the commands that the real-time profile does not have.
var lockstepOnly = map[string]bool{
	"up": true, "down": true, "restart": true, "tick": true, "set_mtu": true, "poll": true, "rx": true,
	"deadline": true, "item": true, "end": true, "ritem": true, "consume": true,
}

// rtPeer is the real-time peer: one owner goroutine that holds the core, reads
// commands and datagrams from channels, and writes every line whole as it
// happens (interop.md sections 6.3 and 6.4).
type rtPeer struct {
	out    io.Writer
	start  time.Time
	h      *holder
	conn   *net.UDPConn
	local  int
	remote int
	lanes  [lanesCount][]waiting
	closed bool
	quit   bool
	lost   int // sessions lost so far: the call ids of a lost session are void
	lostAt int
	now    uint64
}

// rtListener counts the lost sessions on top of the lines of the listener.
type rtListener struct {
	*listener
	lost *int
}

func (l rtListener) OnEvent(e core.Event) {
	if e.Code == core.EventLost {
		*l.lost++
	}
	l.listener.OnEvent(e)
}

func (r *rtPeer) print(s string) { _, _ = io.WriteString(r.out, s+"\n") }

func (r *rtPeer) clock() uint64 {
	return clockOrigin + uint64(time.Since(r.start).Milliseconds())
}

func runRealTime(ctx context.Context, cfg rtConfig, in io.Reader, out io.Writer) int {
	r := &rtPeer{out: out, start: time.Now(), local: cfg.local, remote: cfg.remote}
	r.h = newHolder(r.print)
	r.print(banner)
	lines := make(chan string, 4096)
	go readLines(in, lines)
	var datagrams chan []byte
	timer := time.NewTimer(maxSleep)
	defer timer.Stop()
	for !r.quit {
		r.now = r.clock()
		if r.conn != nil {
			r.pump()
		}
		timer.Reset(maxSleep)
		select {
		case <-ctx.Done():
			r.quit = true
		case line, more := <-lines:
			r.now = r.clock()
			if !more {
				r.quit = true
				break
			}
			if r.onLine(line) && datagrams == nil {
				datagrams = make(chan []byte, 4096)
				go r.readUnits(datagrams)
			}
		case d := <-datagrams:
			r.now = r.clock()
			_ = r.h.core.Receive(d, r.now)
		case <-timer.C:
		}
	}
	if r.conn != nil {
		_ = r.conn.Close()
	}
	r.print(countersLine(r.h.core))
	r.print("bye")
	return 0
}

// readLines feeds the owner; it never calls the link and never waits for it.
func readLines(in io.Reader, lines chan<- string) {
	defer close(lines)
	rd := bufio.NewReader(in)
	for {
		line, err := rd.ReadString('\n')
		if err != nil && line == "" {
			return
		}
		lines <- strings.TrimSuffix(line, "\n")
		if err != nil {
			return
		}
	}
}

// readUnits gives every datagram of the peer to the owner; one longer than the
// unit is dropped, never cut.
func (r *rtPeer) readUnits(out chan<- []byte) {
	buf := make([]byte, int(r.h.params.unit)+1)
	for {
		n, err := r.conn.Read(buf)
		switch {
		case err != nil && strings.Contains(err.Error(), "closed"):
			return
		case err != nil || n > int(r.h.params.unit):
		default:
			select {
			case out <- append([]byte(nil), buf[:n]...):
			default: // a full queue drops the datagram, as a full socket does
			}
		}
	}
}
