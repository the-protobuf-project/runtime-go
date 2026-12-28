package can_test

import (
	"github.com/the-protobuf-project/runtime-go/link/can"
)

// scripted is a port that a test drives by hand: Write answers as the test says, the events are the ones the
// test puts in, and every offered frame is kept.
type scripted struct {
	answer  func(n int) error // the answer to the n-th Write, from 1; nil is accepted
	offered []can.Frame
	tags    []uint32
	evs     []can.Event
	aborts  int
	notify  chan struct{}
}

var _ can.Port = (*scripted)(nil)

func newScripted(answer func(n int) error) *scripted {
	return &scripted{answer: answer, notify: make(chan struct{}, 1)}
}

func (s *scripted) Caps() can.Caps   { return can.CapFD | can.CapFIFO }
func (s *scripted) State() can.State { return can.ErrorActive }
func (s *scripted) Write(f can.Frame, tag uint32) error {
	s.offered = append(s.offered, f)
	s.tags = append(s.tags, tag)
	if s.answer == nil {
		return nil
	}
	return s.answer(len(s.offered))
}
func (s *scripted) Next() (can.Event, bool) {
	if len(s.evs) == 0 {
		return can.Event{}, false
	}
	ev := s.evs[0]
	s.evs = s.evs[1:]
	return ev, true
}
func (s *scripted) Notify() <-chan struct{} { return s.notify }
func (s *scripted) Abort() int              { s.aborts++; return 0 }
func (s *scripted) Recover() error          { return nil }
func (s *scripted) Close() error            { return nil }

// confirm tells the driver that the last accepted frame is on the bus.
func (s *scripted) confirm() {
	s.evs = append(s.evs, can.Event{Kind: can.EvSent, Tag: s.tags[len(s.tags)-1], OK: true})
}

// receive gives the driver a frame of the peer (the identifiers are 0x100 sent, 0x101 received).
func (s *scripted) receive(data ...byte) {
	s.evs = append(s.evs, can.Event{Kind: can.EvFrame, Frame: can.Frame{ID: 0x101, Data: data}})
}
