package ws

// writer.go is the writing side: one goroutine owns the socket, so frames
// never interleave and a write timeout has one place to apply.

import (
	"runtime"
	"sync"
	"time"
)

// batch is the most bytes gathered into one write.
const batch = 16 << 10

// batches holds the buffers frames are gathered in. They are shared, so that a
// connection that is quiet, as most are, keeps none.
var batches = sync.Pool{New: func() any { b := make([]byte, 0, batch); return &b }}

// writeLoop writes queued frames, control frames first, until a Close frame is
// written or the connection is torn down.
func (c *Conn) writeLoop() {
	defer close(c.wdone)
	for {
		f, ok := c.queued()
		if !ok {
			select {
			case f = <-c.ctrl:
			case f = <-c.data:
			case <-c.quit:
				return
			}
		}
		if c.gather(f) {
			return
		}
	}
}

// queued takes the next frame that is waiting, control frames first.
func (c *Conn) queued() (out, bool) {
	select {
	case f := <-c.ctrl:
		return f, true
	default:
	}
	select {
	case f := <-c.data:
		return f, true
	default:
		return out{}, false
	}
}

// gather writes f and, on a shared connection, the frames that wait behind it in
// the same write, because a write to the socket costs far more than a copy. It
// gives the calls that are ready to send one turn to do so, and never waits for
// more: a lone frame goes out at once. It takes no more than a quarter of the
// send queue, so that the queue still bounds what a slow client makes the server
// hold. It reports whether the writer is done.
//
// A connection with one call gains nothing from this, and the turn it gives
// away costs it about a tenth more CPU (the benchmarks of the transcode repository).
func (c *Conn) gather(f out) bool {
	room := cap(c.data) / 4
	if !c.cfg.Shared || room == 0 || f.closeFrame || len(f.b) >= batch {
		return c.write(f)
	}
	next, more := c.queued()
	if !more {
		runtime.Gosched()
		if next, more = c.queued(); !more {
			return c.write(f)
		}
	}
	buf := batches.Get().(*[]byte)
	defer batches.Put(buf)
	b := (*buf)[:0]
	b = append(b, f.b...)
	for more {
		if len(b)+len(next.b) > batch {
			// Too big to join: what was gathered goes first, in order.
			return c.write(out{b: b}) || c.write(next)
		}
		b = append(b, next.b...)
		if next.closeFrame { // Nothing may follow a Close.
			return c.write(out{b: b, closeFrame: true})
		}
		if room--; room == 0 {
			break
		}
		next, more = c.queued()
	}
	return c.write(out{b: b})
}

// write writes bytes within the write timeout, and reports whether the
// writer is done: after a Close frame, or a write that failed, which is a
// client disconnect.
func (c *Conn) write(f out) bool {
	if c.cfg.WriteTimeout > 0 {
		_ = c.nc.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout))
	}
	if _, err := c.nc.Write(f.b); err != nil {
		c.fail()
		return true
	}
	return f.closeFrame
}

// pingLoop queues a Ping on every interval. A client that does not answer is
// found by the idle timeout, not here.
func (c *Conn) pingLoop() {
	ticker := time.NewTicker(c.cfg.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			select {
			case c.ctrl <- out{b: AppendFrame(nil, OpPing, nil)}:
			default:
			}
		case <-c.closingCh:
			return
		case <-c.quit:
			return
		}
	}
}
