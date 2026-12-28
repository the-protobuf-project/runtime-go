package trace

import "sync"

// DefaultKeep is the number of finished records a recorder keeps when it is given 0.
const DefaultKeep = 10000

type callKey struct {
	side   uint8
	caller uint32
	callID uint16
}

type space struct {
	channel uint8
	acked   bool
}

// Recorder folds the events of one end into one [Record] for each call and
// each publish (docs/tracing-adapters.md, section 4). It is a [Tracer]: give it
// to link.WithTrace, or feed it the events of a log with [Recorder.Trace]. It
// allocates, so it is a consumer of the stream and never part of the engine.
// A call is finished at its DONE, a publish at its DONE (sender) or HANDLER_END
// (receiver). The CANCEL that follows a cancelled call is not folded into it;
// items and packets are not folded. A session loss ends the publishes that were
// queued and had no DONE, as records with Lost set. Safe to read from any
// goroutine while the link feeds it; a reader holds the lock only to copy.
type Recorder struct {
	mu       sync.Mutex
	keep     int
	onDone   func(Record)
	calls    map[callKey]*Record
	sent     map[space][]*Record
	received map[space]*Record
	done     []Record
}

// NewRecorder returns a recorder that keeps the newest keep finished records
// (0: [DefaultKeep]) and calls onFinished, if it is not nil, with each record
// as it finishes, on the goroutine that feeds the recorder (so it must not block).
func NewRecorder(keep int, onFinished func(Record)) *Recorder {
	if keep <= 0 {
		keep = DefaultKeep
	}
	return &Recorder{keep: keep, onDone: onFinished, calls: map[callKey]*Record{},
		sent: map[space][]*Record{}, received: map[space]*Record{}}
}

// Finished returns the records finished so far, oldest first.
func (r *Recorder) Finished() []Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Record(nil), r.done...)
}

// Open returns the number of calls and publishes that have started and are not finished.
func (r *Recorder) Open() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := len(r.calls) + len(r.received)
	for _, q := range r.sent {
		n += len(q)
	}
	return n
}

// Trace folds one event; it implements [Tracer].
func (r *Recorder) Trace(e Event) {
	var fin []Record
	r.mu.Lock()
	switch {
	case e.Code == SessionLost:
		fin = r.lost()
	case e.Code < Start || e.Code > Done:
	case e.Kind == 0:
		fin = r.publish(e)
	case e.Kind <= 3:
		fin = r.call(e)
	}
	for _, f := range fin {
		r.done = append(r.done, f)
	}
	if over := len(r.done) - r.keep; over > 0 {
		r.done = append(r.done[:0], r.done[over:]...)
	}
	r.mu.Unlock()
	if r.onDone != nil {
		for _, f := range fin {
			r.onDone(f)
		}
	}
}

func opened(e Event, kind RecordKind) *Record {
	rec := &Record{Kind: kind, Side: e.Side, CallID: e.CallID, Channel: e.Channel, Acked: e.AckReq == 1}
	rec.CallerNonce, rec.CalleeNonce = e.MyNonce, e.PeerNonce
	if e.Side == 1 {
		rec.CallerNonce, rec.CalleeNonce = e.PeerNonce, e.MyNonce
	}
	return rec
}

func (rec *Record) add(e Event) {
	rec.Moments = append(rec.Moments, e)
	if rec.ID == 0 {
		rec.ID = e.ID
	}
}

func (r *Recorder) call(e Event) []Record {
	caller := e.MyNonce
	if e.Side == 1 {
		caller = e.PeerNonce
	}
	key := callKey{e.Side, caller, e.CallID}
	rec := r.calls[key]
	if e.Code == Start || (e.Code == In && e.Side == 1 && e.Kind == 1) {
		rec = opened(e, KindCall)
		r.calls[key] = rec
	}
	if rec == nil {
		return nil
	}
	rec.add(e)
	if e.Code != Done {
		return nil
	}
	delete(r.calls, key)
	return []Record{*rec}
}

func (r *Recorder) publish(e Event) []Record {
	sp := space{e.Channel, e.AckReq == 1}
	if e.Side == 1 {
		return r.receive(sp, e)
	}
	q := r.sent[sp]
	if e.Code == Start {
		q = append(q, opened(e, KindPublish))
		r.sent[sp] = q
	}
	if len(q) == 0 {
		return nil
	}
	rec := q[0]
	if e.Code == Start {
		rec = q[len(q)-1]
	}
	rec.add(e)
	if e.Code == FirstOut {
		rec.Seq = e.Seq
	}
	if e.Code != Done {
		return nil
	}
	r.sent[sp] = q[1:]
	return []Record{*rec}
}

func (r *Recorder) receive(sp space, e Event) []Record {
	var fin []Record
	if e.Code == In {
		if old := r.received[sp]; old != nil { // the handler of the one before did not end
			fin = append(fin, *old)
		}
		rec := opened(e, KindPublish)
		rec.Seq = e.Seq
		r.received[sp] = rec
	}
	rec := r.received[sp]
	if rec == nil {
		return fin
	}
	rec.add(e)
	if e.Code == HandlerEnd {
		delete(r.received, sp)
		fin = append(fin, *rec)
	}
	return fin
}

func (r *Recorder) lost() []Record {
	var fin []Record
	for sp, q := range r.sent {
		for _, rec := range q {
			rec.Lost = true
			fin = append(fin, *rec)
		}
		delete(r.sent, sp)
	}
	for sp, rec := range r.received {
		rec.Lost = true
		fin = append(fin, *rec)
		delete(r.received, sp)
	}
	return fin
}
