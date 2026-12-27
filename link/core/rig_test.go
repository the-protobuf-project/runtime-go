package core

import (
	"fmt"
	"testing"
)

// rec records what a link reports.
type rec struct {
	log      []string
	messages []Message
	results  []Completion
	events   []Event
	requests []Request
	items    []Item
	onReq    func(r Request) error
	onMsg    func(m Message) error
	onItem   func(i Item) error
}

func (r *rec) OnMessage(m Message) error {
	m.Payload = append([]byte(nil), m.Payload...)
	r.messages = append(r.messages, m)
	r.log = append(r.log, fmt.Sprintf("message %d/%d", m.Channel, m.ID))
	if r.onMsg != nil {
		return r.onMsg(m)
	}
	return nil
}

func (r *rec) OnRequest(q Request) error {
	q.Payload = append([]byte(nil), q.Payload...)
	r.requests = append(r.requests, q)
	r.log = append(r.log, fmt.Sprintf("request %d", q.CallID))
	if r.onReq != nil {
		return r.onReq(q)
	}
	return nil
}

func (r *rec) OnItem(i Item) error {
	i.Payload = append([]byte(nil), i.Payload...)
	r.items = append(r.items, i)
	r.log = append(r.log, fmt.Sprintf("item %d", i.CallID))
	if r.onItem != nil {
		return r.onItem(i)
	}
	return nil
}

func (r *rec) OnResult(c Completion) {
	c.Payload = append([]byte(nil), c.Payload...)
	r.results = append(r.results, c)
	r.log = append(r.log, fmt.Sprintf("result %d status %d", c.CallID, c.Status))
}

func (r *rec) OnEvent(e Event) {
	r.events = append(r.events, e)
	r.log = append(r.log, fmt.Sprintf("event %d %d %d", e.Code, e.Arg, e.Arg2))
}

func (r *rec) has(code EventCode) bool {
	for _, e := range r.events {
		if e.Code == code {
			return true
		}
	}
	return false
}

// pair is two cores wired back to back in memory.
type pair struct {
	t      *testing.T
	a, b   *Core
	ra, rb *rec
	now    uint64
	drop   func(from byte, unit []byte) bool
}

func defaultConfig() Config {
	return Config{MaxPacket: 244, Channels: 4, MaxMessage: 1024, NamesCount: 3,
		NamesDigests: []uint32{0, 11, 22, 33}, Codecs: []uint8{1}, StreamWindow: 4}
}

func defaultFacts() Facts {
	return Facts{MTU: 244, Boundaries: true, Integrity: true, Ordered: true, Reliable: true}
}

func newPair(t *testing.T, cfg Config, facts Facts) *pair {
	t.Helper()
	p := &pair{t: t, ra: &rec{}, rb: &rec{}}
	var err error
	if p.a, err = New(cfg, facts, func() uint32 { return 0x1111 }, p.ra); err != nil {
		t.Fatal(err)
	}
	if p.b, err = New(cfg, facts, func() uint32 { return 0x2222 }, p.rb); err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *pair) must(err error) {
	p.t.Helper()
	if err != nil {
		p.t.Fatal(err)
	}
}

// pump moves units between the cores until neither has one.
func (p *pair) pump() {
	p.t.Helper()
	buf := make([]byte, 70000)
	for i := 0; i < 10000; i++ {
		moved := false
		for side := 0; side < 2; side++ {
			from, to, tag := p.a, p.b, byte('a')
			if side == 1 {
				from, to, tag = p.b, p.a, 'b'
			}
			n, err := from.PollSend(buf, p.now)
			p.must(err)
			if n == 0 {
				continue
			}
			moved = true
			if p.drop != nil && p.drop(tag, buf[:n]) {
				continue
			}
			p.must(to.Receive(buf[:n], p.now))
		}
		if !moved {
			return
		}
	}
	p.t.Fatal("pump does not end")
}

// open brings both cores to OPEN.
func (p *pair) open() {
	p.t.Helper()
	p.must(p.a.TransportUp(0x1111, p.now))
	p.must(p.b.TransportUp(0x2222, p.now))
	p.pump()
	if p.a.State() != StateOpen || p.b.State() != StateOpen {
		p.t.Fatalf("not open: %v %v", p.a.State(), p.b.State())
	}
}

// advance moves the clock and runs the timers and the wire.
func (p *pair) advance(ms uint64) {
	p.now += ms
	p.must(p.a.Tick(p.now))
	p.must(p.b.Tick(p.now))
	p.pump()
}
