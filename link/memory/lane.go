package memory

import (
	"sync"
	"time"
)

// Stats counts what one direction of a wire did to the units it carried.
type Stats struct {
	In        uint64 // units taken from the sender
	Out       uint64 // units delivered to the receiver
	Dropped   uint64 // units lost, by fate or because the wire was down
	Repeated  uint64
	Reordered uint64
	Delayed   uint64
	Corrupted uint64
}

type item struct {
	data     []byte
	due, seq uint64
	held     bool
}

// lane is one direction of a wire: it applies the fates to what its sender
// sends and delivers what is due to the receiving end. Times are milliseconds
// of the clock of the wire.
type lane struct {
	w     *Wire
	dst   *End
	imp   Impairment
	on    bool
	mu    sync.Mutex
	rng   rng
	items []*item
	held  *item
	seq   uint64
	timer *time.Timer
	stats Stats
}

func newLane(w *Wire, imp Impairment, seed uint64) *lane {
	return &lane{w: w, imp: imp, on: imp.active(), rng: rng(seed)}
}

// stats returns a copy of the counters.
func (l *lane) snapshot() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

// send takes one unit from the sender: it is copied, spoiled and delivered when due.
func (l *lane) send(unit []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.stats.In++
	if !l.on {
		l.stats.Out++
		l.dst.deliver(append([]byte(nil), unit...))
		return
	}
	now := l.w.now()
	l.ingest(unit, now)
	l.flush(now)
}

// lose counts a unit that the wire could not carry.
func (l *lane) lose() {
	l.mu.Lock()
	l.stats.In++
	l.stats.Dropped++
	l.mu.Unlock()
}

// reset forgets every unit in the air.
func (l *lane) reset() {
	l.mu.Lock()
	l.items, l.held = nil, nil
	if l.timer != nil {
		l.timer.Stop()
	}
	l.mu.Unlock()
}

// advance delivers what is due at the current time of the wire.
func (l *lane) advance() {
	l.mu.Lock()
	l.flush(l.w.now())
	l.mu.Unlock()
}

// ingest draws the five fates of a unit, in the order of the C bad link.
func (l *lane) ingest(unit []byte, now uint64) {
	im, r := &l.imp, &l.rng
	drop, corrupt, repeat := r.permille(im.Drop), r.permille(im.Corrupt), r.permille(im.Repeat)
	reorder, delay := r.permille(im.Reorder), r.permille(im.Delay)
	if drop {
		l.stats.Dropped++
		l.release(now)
		return
	}
	data := append([]byte(nil), unit...)
	if corrupt && len(data) > 0 {
		data[r.below(uint32(len(data)))] ^= byte(1 + r.below(255))
		l.stats.Corrupted++
	}
	due := now
	if delay {
		lo, hi := ms(im.DelayMin), ms(im.DelayMax)
		if hi < lo {
			hi = lo
		}
		due += lo + uint64(r.below(uint32(hi-lo)+1))
		if !reorder {
			l.stats.Delayed++
		}
	}
	if reorder {
		l.release(now)
		l.held = l.store(data, now+ms(im.ReorderHold), true)
		l.stats.Reordered++
		if repeat {
			l.store(data, now, false)
			l.stats.Repeated++
		}
		return
	}
	l.store(data, due, false)
	if repeat {
		l.store(data, due, false)
		l.stats.Repeated++
	}
	l.release(due)
}

func (l *lane) store(data []byte, due uint64, held bool) *item {
	it := &item{data: append([]byte(nil), data...), due: due, seq: l.seq, held: held}
	l.seq++
	l.items = append(l.items, it)
	return it
}

// release lets the held unit go: it is ready at due, after everything stored so far.
func (l *lane) release(due uint64) {
	if h := l.held; h != nil {
		h.held, h.due, h.seq = false, due, l.seq
		l.seq++
		l.held = nil
	}
}

// flush delivers the units that are due at now, earliest first, and sets the timer.
func (l *lane) flush(now uint64) {
	for {
		best := -1
		for i, it := range l.items {
			if it.due <= now && (best < 0 || it.due < l.items[best].due ||
				it.due == l.items[best].due && it.seq < l.items[best].seq) {
				best = i
			}
		}
		if best < 0 {
			break
		}
		it := l.items[best]
		l.items = append(l.items[:best], l.items[best+1:]...)
		if it == l.held {
			l.held = nil
		}
		l.stats.Out++
		l.dst.deliver(it.data)
	}
	l.arm(now)
}

// arm sets the timer for the earliest unit still stored; with a manual clock Advance does it.
func (l *lane) arm(now uint64) {
	if l.w.manual || len(l.items) == 0 {
		return
	}
	next := l.items[0].due
	for _, it := range l.items {
		next = min(next, it.due)
	}
	d := time.Duration(next-now) * time.Millisecond
	if l.timer == nil {
		l.timer = time.AfterFunc(d, l.advance)
	} else {
		l.timer.Reset(d)
	}
}

func ms(d time.Duration) uint64 {
	if d < 0 {
		return 0
	}
	return uint64(d / time.Millisecond)
}
