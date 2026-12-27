package link

import (
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// closeFlush is how long Close waits for the CLOSE to leave through the transport.
const closeFlush = 100 * time.Millisecond

// Close sends a CLOSE if the transport can take it, ends every call, stream and
// subscription ([ErrClosed]), stops every goroutine of the link and closes the
// transport if the link owns it. It waits for the handlers, which are told by
// their context; called from a handler it does not wait for itself. A second
// call waits for the first and returns the same result.
func (l *link) Close() error {
	inHandler := l.gids.has()
	if !l.started.CompareAndSwap(false, true) {
		if inHandler {
			return nil
		}
		<-l.closed
		return l.closeErr
	}
	close(l.quit)
	<-l.stopped
	l.wg.Wait()
	if l.own == Owned {
		l.closeErr = l.tr.Close()
	}
	if !inHandler {
		l.hwg.Wait()
	}
	close(l.closed)
	return l.closeErr
}

// shutdown is the end of the owner: the CLOSE goes out if it can, and every waiter ends.
func (l *link) shutdown() {
	l.closing = true
	_ = l.c.Close(0, l.now())
	l.flush()
	l.cancel(ErrClosed)
	close(l.out)
	l.failAll()
	l.reg.closeAll()
	l.publish()
	close(l.evs)
	close(l.stopped)
}

// flush hands the core's last units to the writer, the CLOSE among them, for at most closeFlush.
func (l *link) flush() {
	timer := time.NewTimer(closeFlush)
	defer timer.Stop()
	for {
		l.pump()
		if !l.busy {
			return
		}
		select {
		case err := <-l.sent:
			l.busy = false
			if err != nil {
				return
			}
		case <-timer.C:
			return
		}
	}
}

// failAll ends everything that is still waiting with ErrClosed.
func (l *link) failAll() {
	l.failWaiting(ErrClosed)
	for id, o := range l.calls {
		delete(l.calls, id)
		o.finish(nil, ErrClosed)
	}
	for ch, o := range l.acks {
		delete(l.acks, ch)
		o.finish(nil, ErrClosed)
	}
	for id, st := range l.streams {
		delete(l.streams, id)
		st.complete(ErrClosed, nil)
	}
	l.endAllServed(ErrClosed)
}

// gidSet holds the ids of the handler goroutines, so that Close can tell that a handler called it.
type gidSet struct{ m sync.Map }

func (g *gidSet) add() func() {
	id := goid()
	g.m.Store(id, struct{}{})
	return func() { g.m.Delete(id) }
}

func (g *gidSet) has() bool {
	_, ok := g.m.Load(goid())
	return ok
}

// goid returns the id of the calling goroutine, read from its stack header.
func goid() uint64 {
	var buf [32]byte
	s := strings.TrimPrefix(string(buf[:runtime.Stack(buf[:], false)]), "goroutine ")
	id, _ := strconv.ParseUint(s[:strings.IndexByte(s, ' ')], 10, 64)
	return id
}
