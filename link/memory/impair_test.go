package memory_test

import (
	"bytes"
	"reflect"
	"testing"
	"time"

	"github.com/the-protobuf-project/runtime-go/link/memory"
)

// pair returns a wire on a manual clock and the units sent from A, numbered.
func pair(imp memory.Impairment) *memory.Wire {
	return memory.NewWire(memory.WithImpairment(imp), memory.WithManualTime())
}

func unit(i int) []byte { return []byte{byte(i >> 8), byte(i), 0xAA, 0x55, 7, 8, 9, 10} }

// run sends n units from A and lets a second go by; it returns what B got.
func run(t *testing.T, imp memory.Impairment, n int) ([][]byte, memory.Stats) {
	t.Helper()
	w := pair(imp)
	defer w.Close()
	up(t, w.A(), w.B())
	for i := 0; i < n; i++ {
		if err := w.A().Send(bg, unit(i)); err != nil {
			t.Fatal(err)
		}
	}
	w.Advance(time.Second)
	ab, _ := w.Stats()
	return drain(w.B()), ab
}

func TestSameSeedSameDeliveries(t *testing.T) {
	a, sa := run(t, memory.Harsh(7), 400)
	b, sb := run(t, memory.Harsh(7), 400)
	c, _ := run(t, memory.Harsh(8), 400)
	if !reflect.DeepEqual(a, b) || sa != sb {
		t.Fatal("two runs of seed 7 differ")
	}
	if reflect.DeepEqual(a, c) {
		t.Fatal("seeds 7 and 8 gave the same deliveries")
	}
	if sa.Dropped == 0 || sa.Repeated == 0 || sa.Reordered == 0 || sa.Delayed == 0 || sa.Corrupted == 0 {
		t.Fatalf("a harsh run of 400 units used not every fate: %+v", sa)
	}
	if got, want := uint64(len(a)), sa.In-sa.Dropped+sa.Repeated; got != want || sa.Out != want {
		t.Fatalf("delivered %d, stats say %d (%+v)", got, want, sa)
	}
}

func TestMildWireDeliversMostUnits(t *testing.T) {
	got, st := run(t, memory.Mild(1), 2000)
	if st.Dropped > 60 || st.Dropped == 0 || len(got) < 1900 {
		t.Fatalf("1 per cent drop of 2000 units: %+v, delivered %d", st, len(got))
	}
}

func TestDropAll(t *testing.T) {
	got, st := run(t, memory.Impairment{Drop: 1}, 20)
	if len(got) != 0 || st.Dropped != 20 {
		t.Fatalf("delivered %d, %+v", len(got), st)
	}
}

func TestCorruptChangesOneByteAndKeepsTheLength(t *testing.T) {
	got, st := run(t, memory.Impairment{Corrupt: 1, Seed: 5}, 50)
	if len(got) != 50 || st.Corrupted != 50 {
		t.Fatalf("delivered %d, %+v", len(got), st)
	}
	for i, g := range got {
		diff := 0
		for j := range g {
			if g[j] != unit(i)[j] {
				diff++
			}
		}
		if len(g) != len(unit(i)) || diff != 1 {
			t.Fatalf("unit %d: %x, %d bytes differ", i, g, diff)
		}
	}
}

func TestRepeatDeliversTwice(t *testing.T) {
	got, _ := run(t, memory.Impairment{Repeat: 1}, 10)
	if len(got) != 20 || !bytes.Equal(got[0], got[1]) || !bytes.Equal(got[0], unit(0)) {
		t.Fatalf("delivered %d: first two %x %x", len(got), got[0], got[1])
	}
}

func TestReorderLosesNothingAndSwapsSome(t *testing.T) {
	got, st := run(t, memory.ReorderHeavy(9), 500)
	if len(got) != 500 || st.Reordered == 0 {
		t.Fatalf("delivered %d, %+v", len(got), st)
	}
	swapped, seen := 0, map[int]bool{}
	for i, g := range got {
		n := int(g[0])<<8 | int(g[1])
		if seen[n] {
			t.Fatalf("unit %d twice", n)
		}
		seen[n] = true
		if n != i {
			swapped++
		}
	}
	if swapped == 0 {
		t.Fatal("no unit was out of order")
	}
}

func TestReorderHoldReleasesAfterTheHold(t *testing.T) {
	w := pair(memory.Impairment{Reorder: 1, ReorderHold: 30 * time.Millisecond})
	defer w.Close()
	up(t, w.A(), w.B())
	_ = w.A().Send(bg, unit(1))
	w.Advance(29 * time.Millisecond)
	if got := drain(w.B()); len(got) != 0 {
		t.Fatalf("delivered %d before the hold ended", len(got))
	}
	w.Advance(time.Millisecond)
	if got := drain(w.B()); len(got) != 1 {
		t.Fatalf("delivered %d after the hold", len(got))
	}
}

func TestDelayWaitsForTheClock(t *testing.T) {
	w := pair(memory.Impairment{Delay: 1, DelayMin: 10 * time.Millisecond, DelayMax: 10 * time.Millisecond})
	defer w.Close()
	up(t, w.A(), w.B())
	_ = w.A().Send(bg, unit(1))
	w.Advance(9 * time.Millisecond)
	if got := drain(w.B()); len(got) != 0 {
		t.Fatal("arrived early")
	}
	w.Advance(time.Millisecond)
	if got := drain(w.B()); len(got) != 1 {
		t.Fatal("did not arrive")
	}
}

func TestDelayOnTheRealClock(t *testing.T) {
	w := memory.NewWire(memory.WithImpairment(memory.Impairment{Delay: 1, DelayMin: 15 * time.Millisecond, DelayMax: 15 * time.Millisecond}))
	defer w.Close()
	up(t, w.A(), w.B())
	start := time.Now()
	_ = w.A().Send(bg, unit(1))
	ev := next(t, w.B())
	if el := time.Since(start); len(ev.Data) == 0 || el < 10*time.Millisecond {
		t.Fatalf("arrived after %v: %+v", el, ev)
	}
}
