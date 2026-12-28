package can_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link"
	"github.com/the-protobuf-project/runtime-go/link/can"
)

func waitState(t *testing.T, p can.Port, s can.State) {
	t.Helper()
	eventually(t, "the state of the port", func() bool { return p.State() == s })
}

// next waits for the next event of the port.
func next(t *testing.T, p can.Port) can.Event {
	t.Helper()
	for {
		if ev := nextAny(t, p); ev.Kind != can.EvState {
			return ev
		}
	}
}

// nextAny is next with the events of state too.
func nextAny(t *testing.T, p can.Port) can.Event {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); {
		if ev, ok := p.Next(); ok {
			return ev
		}
		select {
		case <-p.Notify():
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatal("no event")
	return can.Event{}
}

// The adapter is started in order (C, S6, Z0, O), a frame is one line, and the adapter's "z" is the confirmation with the tag
// of the frame; the frame arrives at the other end as it was written.
func TestSlcanFramesAndStart(t *testing.T) {
	a, b := slcanWire()
	p, err := can.NewSlcan(a, 500000)
	if err != nil {
		t.Fatal(err)
	}
	q, err := can.NewSlcan(b, 500000)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	defer q.Close()
	waitState(t, p, can.ErrorActive)
	waitState(t, q, can.ErrorActive)
	for _, c := range []struct {
		f    can.Frame
		line string
	}{
		{can.Frame{ID: 0x123, Data: []byte{0xAB, 0xCD}}, "t1232ABCD"},
		{can.Frame{ID: 0x7FF}, "t7FF0"},
		{can.Frame{ID: 5, Data: []byte{1, 2, 3, 4, 5, 6, 7, 8}}, "t0058" + "0102030405060708"},
		{can.Frame{ID: 0x1ABCDEF, Ext: true, Data: []byte{0xFF}}, "T01ABCDEF1FF"},
		{can.Frame{ID: 0x1FFFFFFF, Ext: true}, "T1FFFFFFF0"},
	} {
		if err := p.Write(c.f, 9); err != nil {
			t.Fatal(err)
		}
		if ev := next(t, p); ev.Kind != can.EvSent || ev.Tag != 9 || !ev.OK {
			t.Errorf("%s: confirmation %+v", c.line, ev)
		}
		ev := next(t, q)
		if ev.Kind != can.EvFrame || ev.Frame.ID != c.f.ID || ev.Frame.Ext != c.f.Ext || !bytes.Equal(ev.Frame.Data, c.f.Data) {
			t.Errorf("%s: received %+v", c.line, ev)
		}
		if _, frames := a.seen(); frames[len(frames)-1] != c.line {
			t.Errorf("the line is %q, expected %q", frames[len(frames)-1], c.line)
		}
	}
	if cmds, _ := a.seen(); strings.Join(cmds, " ") != "C S6 Z0 O" {
		t.Errorf("the adapter was started with %q", cmds)
	}
	if err := p.Write(can.Frame{ID: 1, FD: true, Data: []byte{1}}, 1); !errors.Is(err, link.ErrUnsupported) {
		t.Errorf("an FD frame: %v", err)
	}
	if p.Abort() != 0 || p.Recover() == nil || p.Caps()&can.CapFD != 0 {
		t.Error("the limits of slcan are not stated")
	}
}

// Noise on the line is not a frame; a BEL is a refusal of the frame written last.
func TestSlcanNoiseAndBell(t *testing.T) {
	a, _ := slcanWire()
	p, _ := can.NewSlcan(a, 125000)
	defer p.Close()
	waitState(t, p, can.ErrorActive)
	for _, junk := range []string{"\r", "t12\r", "tZZZ0\r", "t8001\r", "T123\r", "t1232001\r", "r1230\r", "V1013\r", strings.Repeat("x", 100) + "\r"} {
		a.emit(junk)
	}
	a.emit("t0011AA\r")
	if ev := next(t, p); ev.Kind != can.EvFrame || ev.Frame.ID != 1 || !bytes.Equal(ev.Frame.Data, []byte{0xAA}) {
		t.Errorf("the one good frame: %+v", ev)
	}
	_ = p.Write(can.Frame{ID: 2}, 3)
	a.emit("\a")
	if ev := next(t, p); ev.Kind != can.EvSent || ev.OK || ev.Tag != 3 {
		t.Errorf("BEL gave %+v", ev)
	}
	if _, err := can.NewSlcan(newAdapter(), 123456); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("a bit rate that slcan lacks: %v", err)
	}
}

// Two links over two ports that talk slcan through the fake adapters: a session, the soak workload, classic frames.
func TestSessionOverSlcan(t *testing.T) {
	x, y := slcanWire()
	px, _ := can.NewSlcan(x, 500000)
	py, _ := can.NewSlcan(y, 500000)
	var sa, sb can.Stats
	a, err := can.Use(px, cfg(), can.WithIDs(0x100, 0x101), can.WithStats(&sa), roomy)
	if err != nil {
		t.Fatal(err)
	}
	b, err := can.Use(py, cfg(), can.WithIDs(0x101, 0x100), can.WithStats(&sb), roomy)
	if err != nil {
		t.Fatal(err)
	}
	defer px.Close() // a link that was given a port does not close it
	defer py.Close()
	defer a.Close()
	defer b.Close()
	ctx, cancel := context.WithTimeout(bg, 20*time.Second)
	defer cancel()
	for _, l := range []link.Link{a, b} {
		if err := l.WaitOpen(ctx); err != nil {
			t.Fatalf("the session did not open: %v", err)
		}
	}
	soakRun(t, a, b)
	noFault(t, "a", &sa)
	noFault(t, "b", &sb)
}

// The name of a Connect: a speed that is not a number, a line that is not there, and a bit rate the adapter lacks.
func TestConnectToSlcanNames(t *testing.T) {
	ids := can.WithIDs(1, 2)
	if _, err := can.Connect(bg, "slcan:/dev/none@fast", cfg(), ids); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("a speed that is not a number: %v", err)
	}
	if _, err := can.Connect(bg, "slcan:/dev/none-at-all", cfg(), ids); err == nil {
		t.Error("a line that is not there was opened")
	}
	if _, err := can.Connect(bg, "slcan:/dev/none", cfg(), ids, can.WithBitRate(33333)); !errors.Is(err, link.ErrInvalidArgument) {
		t.Errorf("a bit rate that the adapter lacks: %v", err)
	}
}
