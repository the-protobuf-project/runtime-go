package can

import "sync"

// eventQueue is the queue of events that a port keeps for its reader: a bounded number of received frames,
// and every other event. A frame that finds it full is dropped and counted; the count comes out as one EvOverrun
// once the events before it have been taken, so nothing is lost without a word (api.md 7.4).
type eventQueue struct {
	mu     sync.Mutex
	evs    []Event
	frames int
	max    int
	lost   uint32
	wake   chan struct{}
}

func newEventQueue(max int) *eventQueue {
	return &eventQueue{max: max, wake: make(chan struct{}, 1)}
}

// push adds an event and wakes the reader.
func (q *eventQueue) push(ev Event) {
	q.mu.Lock()
	switch {
	case ev.Kind != EvFrame:
		q.evs = append(q.evs, ev)
	case q.frames >= q.max:
		q.lost++
	default:
		q.frames++
		q.evs = append(q.evs, ev)
	}
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// next takes the oldest event; false when there is none.
func (q *eventQueue) next() (Event, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.evs) == 0 {
		if q.lost == 0 {
			return Event{}, false
		}
		ev := Event{Kind: EvOverrun, Count: q.lost}
		q.lost = 0
		return ev, true
	}
	ev := q.evs[0]
	q.evs = q.evs[1:]
	if ev.Kind == EvFrame {
		q.frames--
	}
	return ev, true
}
