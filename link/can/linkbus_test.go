package can_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
	"github.com/the-protobuf-project/runtime-go/link/can/sim"
	"github.com/the-protobuf-project/runtime-go/link/core"
)

// Bus-off is transport down: the session is lost with TRANSPORT_DOWN and a call fails UNAVAILABLE. The
// binding asks the controller to recover after 1 s, the transport is up again, and a new session opens.
func TestBusOffIsTransportDownAndRecoveryIsANewSession(t *testing.T) {
	bus := sim.NewBus(500000, sim.WithImmediate())
	var notes sync.Map
	e := open(t, bus, cfg(), can.WithOnNote(func(n can.Note) { notes.Store(n.Kind, true) }))
	publishAll(t, e.a, e.b, 3, func(int) int { return 20 })
	e.na.BusOff()
	eventually(t, "the session of a lost", func() bool { return e.a.Counters().Get(core.SessionsLost) == 1 })
	err := e.a.Publish(bg, topic, []byte("x"))
	if !errors.Is(err, link.ErrUnavailable) && !errors.Is(err, link.ErrNotOpen) {
		t.Errorf("a publish while the controller is bus-off: %v", err)
	}
	if _, ok := notes.Load(can.NoteDown); !ok {
		t.Error("the application was not told")
	}
	eventually(t, "a new session at both ends", func() bool { return sessions(e.a) == 2 && sessions(e.b) == 2 })
	if _, ok := notes.Load(can.NoteRecover); !ok {
		t.Error("the binding did not ask the controller to recover")
	}
	if c := e.sa.Load(); c.BusOff != 1 {
		t.Errorf("CAN_BUS_OFF %d", c.BusOff)
	}
	publishAll(t, e.a, e.b, 3, func(int) int { return 20 })
}

// Two links on one bus: each pair has identifiers of its own, 11 bits and 29 bits, and the frames of one never reach the other.
func TestTwoLinksOnOneBus(t *testing.T) {
	bus := sim.NewBus(500000, sim.WithImmediate(), sim.WithRecording())
	first := open(t, bus, cfg(), roomy)
	second := openAt(t, bus, cfg(), 0x1000, 0x1001, can.WithExtended(), roomy)
	var wg sync.WaitGroup
	for _, e := range []*ends{first, second} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			soakRun(t, e.a, e.b)
		}()
	}
	wg.Wait()
	for i, e := range []*ends{first, second} {
		noFault(t, "a", e.sa)
		noFault(t, "b", e.sb)
		if got := sessions(e.a); got != 1 {
			t.Errorf("pair %d lost its session: %d", i, got)
		}
	}
	var std, ext int
	for _, l := range bus.Frames() {
		if l.Frame.Ext {
			ext++
		} else {
			std++
		}
	}
	if std == 0 || ext == 0 {
		t.Errorf("the bus carried %d standard and %d extended frames", std, ext)
	}
}

// A message of 4,500 bytes: a unit of 5000 bytes, so the first frame uses the escape, classic and FD; a publish and a call.
func TestAMessageOf4500BytesUsesTheEscape(t *testing.T) {
	for _, fd := range []bool{false, true} {
		opts := []can.Option{can.WithUnitSize(5000)}
		if fd {
			opts = append(opts, can.WithFD(true))
		}
		bus := sim.NewBus(500000, sim.WithImmediate(), sim.WithRecording())
		e := open(t, bus, cfg(link.WithMaxPacket(4996), link.WithMaxMessage(8192)), opts...)
		publishAll(t, e.a, e.b, 2, func(int) int { return 4500 })
		if _, err := e.b.Serve(link.Method{ID: 34, Channel: 2, Deadline: 20e9}, func(_ context.Context, r link.Request) (any, error) { return r.Bytes(), nil }); err != nil {
			t.Fatal(err)
		}
		var got []byte
		want := body(5, 4500)
		if err := e.a.Call(bg, link.Method{ID: 34, Channel: 2, Deadline: 20e9}, want, &got); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("fd %t: the call: %v", fd, err)
		}
		escaped := 0
		for _, l := range bus.Frames() {
			if d := l.Frame.Data; len(d) > 1 && d[0] == 0x10 && d[1] == 0 {
				escaped++
			}
		}
		if escaped < 3 {
			t.Errorf("fd %t: %d first frames with the escape on the bus", fd, escaped)
		}
		noFault(t, "a", e.sa)
		noFault(t, "b", e.sb)
	}
}

// A frame that the CRC of the frame did not see arrives with a changed byte: the CRC trailer of Link finds it, and
// the message is sent again. An old frame delivered late is dropped the same way.
func TestACorruptedFrameIsFoundByTheTrailer(t *testing.T) {
	bus := sim.NewBus(500000, sim.WithImmediate())
	e := open(t, bus, cfg(), can.WithFD(true))
	bus.CorruptNext(e.na.Index())
	publishAll(t, e.a, e.b, 1, func(int) int { return 30 })
	if n := e.b.Counters().Get(core.DropCRC); n != 1 {
		t.Errorf("the CRC counter of the receiver is %d", n)
	}
	bus.Replay(e.na.Index()) // the unit of an old frame again: a duplicate, which Link drops
	publishAll(t, e.a, e.b, 1, func(int) int { return 31 })
}
