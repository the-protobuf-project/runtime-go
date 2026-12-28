package core

import (
	"reflect"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link/trace"
)

// count returns how many events of code the log has.
func (l *tlog) count(code trace.Code) (n int) {
	for _, e := range l.events {
		if e.Code == code {
			n++
		}
	}
	return n
}

// drops is the sum of the drop counters of a core: the 20 drop reasons and the 4 of security.
func drops(c *Core) (n int) {
	for i := Counter(0); i < NumCounters; i++ {
		if i <= DropProtocol || i >= DropPlain {
			n += int(c.Counter(i))
		}
	}
	return n
}

// T6: with the group on, there is one PKT_OUT for each unit the core handed out and one PKT_IN for each unit it
// received, in step with PACKETS_OUT and PACKETS_IN, and one PKT_DROP for each drop counted.
func TestPacketEventsAreInStepWithTheCounters(t *testing.T) {
	cfg := lossyConfig(3)
	p, ta, tb := scenario(t, trace.Packets, cfg)
	// scenario cleared the log; the counters of the open session are the base
	baseA, baseB := p.a.Counter(PacketsOut), p.b.Counter(PacketsOut)
	inA, inB := p.a.Counter(PacketsIn), p.b.Counter(PacketsIn)
	n := 0
	p.drop = func(byte, []byte) bool { n++; return n%4 == 0 } // every fourth unit is lost
	for i := range 6 {
		_ = p.a.Publish(chPub, methodID, i%2 == 0, make([]byte, 400), p.now) // fragmented; may block on a lost ACK
		_, _ = p.a.Call(chCall, methodID, 5000, body, p.now)
		p.pump()
		p.advance(101)
	}
	for _, g := range [][]byte{{}, {0xC0}, {0x30, 1, 2, 3}, {0x10}, make([]byte, 300)} { // garbage: drops
		p.must(p.b.Receive(g, p.now))
	}
	if got, want := ta.count(trace.PktOut), int(p.a.Counter(PacketsOut)-baseA); got != want || got == 0 {
		t.Errorf("A: %d PKT_OUT, PACKETS_OUT grew by %d", got, want)
	}
	if got, want := tb.count(trace.PktOut), int(p.b.Counter(PacketsOut)-baseB); got != want {
		t.Errorf("B: %d PKT_OUT, PACKETS_OUT grew by %d", got, want)
	}
	d := drops(p.b)
	if got := tb.count(trace.PktDrop); got != d || d == 0 {
		t.Errorf("B: %d PKT_DROP, drop counters %d", got, d)
	}
	// every unit B received is a PKT_IN or a unit that did not parse (and is a PKT_DROP of its own)
	received := int(p.b.Counter(PacketsIn) - inB)
	if in := tb.count(trace.PktIn); in > received || in+tb.count(trace.PktDrop) < received {
		t.Errorf("B: %d PKT_IN, %d PKT_DROP, %d units received", in, tb.count(trace.PktDrop), received)
	}
	if got, want := ta.count(trace.PktIn), int(p.a.Counter(PacketsIn)-inA); got != want {
		t.Errorf("A: %d PKT_IN, PACKETS_IN grew by %d", got, want)
	}
}

// The fields of a packet event: the type and the flags of the control byte, the channel, kind, seq and call id of a
// first fragment, the offset of a continuation in Aux.
func TestPacketEventFields(t *testing.T) {
	p, ta, _ := scenario(t, trace.Packets, defaultConfig())
	id, err := p.a.Call(chCall, methodID, 5000, make([]byte, 500), p.now) // three fragments
	p.must(err)
	p.pump()
	var out []trace.Event
	for _, e := range ta.events {
		if e.Code == trace.PktOut && e.PType == 1 {
			out = append(out, e)
		}
	}
	if len(out) != 3 || out[0].Kind != 1 || out[0].Channel != chCall || int(out[0].CallID) != id || out[0].ID != methodID ||
		out[0].Aux != 0 || out[1].Aux == 0 || out[1].CallID != 0 || out[2].Aux <= out[1].Aux || out[0].AckReq != 1 || out[0].Size == 0 {
		t.Fatalf("data packets: %+v", out)
	}
	if ta.count(trace.PktIn) == 0 {
		t.Fatal("A got ACKs and must have PKT_IN")
	}
}

// T6: mask 0 never calls the hook, and a mask without a group never gives an event of it.
func TestMaskSelectsTheGroups(t *testing.T) {
	for name, c := range map[string]struct {
		mask trace.Mask
		not  []trace.Mask
	}{
		"session only": {trace.Session, []trace.Mask{trace.Calls, trace.Items, trace.Packets}},
		"default":      {trace.DefaultMask, []trace.Mask{trace.Items, trace.Packets}},
		"packets only": {trace.Packets, []trace.Mask{trace.Session, trace.Calls, trace.Items}},
	} {
		p, ta, tb := scenario(t, c.mask, defaultConfig())
		p.must(p.a.Publish(chPub, methodID, true, body, p.now))
		_, _ = p.a.Call(chCall, methodID, 1000, body, p.now)
		p.pump()
		p.must(p.a.TransportDown(p.now))
		for _, l := range []*tlog{ta, tb} {
			for _, e := range l.events {
				for _, g := range c.not {
					if e.Group() == g {
						t.Errorf("%s: %v of the group %d", name, e.Code, g)
					}
				}
				if e.Group()&c.mask == 0 {
					t.Errorf("%s: %v is not of the mask", name, e.Code)
				}
			}
		}
	}
}

// T5: an event holds no pointer, string, slice or array, so it cannot carry a payload byte or a key.
func TestAnEventHoldsNothingButNumbers(t *testing.T) {
	typ := reflect.TypeOf(trace.Event{})
	for i := range typ.NumField() {
		switch k := typ.Field(i).Type.Kind(); k {
		case reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Int64:
		default:
			t.Errorf("field %s is a %v", typ.Field(i).Name, k)
		}
	}
}
