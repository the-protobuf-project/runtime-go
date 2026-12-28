package isotp_test

import (
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/can/isotp"
)

// next is Next at the time now, and whether a frame was given.
func next(s *isotp.Sender, now uint64) bool {
	_, ok := s.Next(now)
	return ok
}

// STmin holds across a block boundary (spec.md 4.8, Sender), in virtual time: the first CF after the FC that follows
// a block goes when the STmin of that FC has passed since the confirmation of the last CF of the block, and at once
// when it has passed already; the first CF after the FF is not delayed. A unit of 50 bytes is an FF and 7 CFs, BS 2.
func TestStminHoldsAcrossABlockBoundary(t *testing.T) {
	var c isotp.Counters
	s, err := isotp.NewSender(false, 8, &c)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(unit(50)); err != nil {
		t.Fatal(err)
	}
	cts := []byte{0x30, 2, 5} // BS 2, STmin 5 ms
	if !next(s, 100) {
		t.Fatal("no FF")
	}
	s.Sent(100)
	s.FC(100, cts)
	if !next(s, 100) { // the first CF after the FF: no CF before it, no delay
		t.Fatal("the first CF after the FF waits")
	}
	s.Sent(100)
	if next(s, 104) || !next(s, 105) { // the second CF of the block: STmin from the first
		t.Fatal("the second CF is not 5 ms after the first")
	}
	s.Sent(105) // the last CF of the block: the sender waits for the FC
	if next(s, 200) {
		t.Fatal("a CF goes before the FC of the next block")
	}
	s.FC(105, cts) // the FC comes at once, as a Link receiver sends it
	if next(s, 105) || next(s, 109) {
		t.Fatal("the first CF of the next block goes before STmin has passed since the last CF of the block")
	}
	if due := s.Due(); due != 110 {
		t.Errorf("Due %d, expected 110", due)
	}
	if !next(s, 110) {
		t.Fatal("the first CF of the next block does not go at 110")
	}
	s.Sent(110)
	if !next(s, 115) {
		t.Fatal("the second CF of the block")
	}
	s.Sent(115)
	s.FC(300, cts) // an FC that comes late: STmin has passed long ago, the CF goes at once
	if !next(s, 300) {
		t.Fatal("the first CF of the third block waits though STmin has passed")
	}
	s.Sent(300)
	if c != (isotp.Counters{}) {
		t.Errorf("counters %+v", c)
	}
}
