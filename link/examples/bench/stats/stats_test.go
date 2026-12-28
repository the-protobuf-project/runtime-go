package stats

import (
	"math"
	"testing"
)

func TestPercentileIsTheValueAtFloorNP(t *testing.T) {
	v := make([]float64, 100)
	for i := range v {
		v[i] = float64(i + 1) // 1..100
	}
	for _, c := range []struct{ p, want float64 }{{0, 1}, {0.5, 51}, {0.9, 91}, {0.99, 100}, {1, 100}} {
		if got := Percentile(v, c.p); got != c.want {
			t.Errorf("Percentile(1..100, %v) = %v, want %v", c.p, got, c.want)
		}
	}
	// floor(7 x 0.5) = 3: the fourth value; floor(7 x 0.99) = 6: the last.
	w := []float64{10, 20, 30, 40, 50, 60, 70}
	if got := Percentile(w, 0.5); got != 40 {
		t.Errorf("p50 of 7 values = %v, want 40", got)
	}
	if got := Percentile(w, 0.99); got != 70 {
		t.Errorf("p99 of 7 values = %v, want 70", got)
	}
	if got := Percentile([]float64{5}, 0.99); got != 5 {
		t.Errorf("p99 of one value = %v, want 5", got)
	}
	if got := Percentile(nil, 0.5); got != 0 {
		t.Errorf("p50 of nothing = %v, want 0", got)
	}
}

func TestSortedLeavesTheInputAlone(t *testing.T) {
	in := []float64{3, 1, 2}
	out := Sorted(in)
	if in[0] != 3 || out[0] != 1 || out[2] != 3 {
		t.Errorf("in %v, out %v", in, out)
	}
}

func TestMedianAndSummary(t *testing.T) {
	if got := Median([]float64{9, 1, 5}); got != 5 {
		t.Errorf("median of 9,1,5 = %v", got)
	}
	if got := Median([]float64{4, 1, 3, 2}); got != 2.5 {
		t.Errorf("median of 1..4 = %v, want 2.5", got)
	}
	s := Summarize([]float64{100, 98, 104, 99, 101, 100, 103})
	if s.Median != 100 || s.Min != 98 || s.Max != 104 {
		t.Errorf("summary = %+v", s)
	}
	if Summarize(nil) != nil {
		t.Error("the summary of no run is nil, which the JSON writes as null")
	}
	if got := SpreadPct(s); math.Abs(got-6) > 1e-9 {
		t.Errorf("spread = %v, want 6 ((104-98)/100 x 100)", got)
	}
	if SpreadPct(nil) != 0 || SpreadPct(&Stat{}) != 0 {
		t.Error("spread of nothing is 0")
	}
}

func TestWithinPct(t *testing.T) {
	if !WithinPct(100, 109, 10) || WithinPct(100, 120, 10) || !WithinPct(0, 0, 10) {
		t.Error("WithinPct gives the wrong answer for 100 against 109, 100 against 120 or 0 against 0")
	}
}

func TestHistogramRoundsUpToTwoDigits(t *testing.T) {
	h := Histogram([]float64{0, 1.2, 1.21, 123, 124, 9500})
	want := [][2]float64{{0, 1}, {1.2, 1}, {1.3, 1}, {130, 2}, {9500, 1}}
	if len(h) != len(want) {
		t.Fatalf("histogram = %v, want %v", h, want)
	}
	for i := range want {
		if math.Abs(h[i][0]-want[i][0]) > 1e-9 || h[i][1] != want[i][1] {
			t.Errorf("bucket %d = %v, want %v", i, h[i], want[i])
		}
	}
	var n float64
	for _, b := range h {
		n += b[1]
	}
	if n != 6 {
		t.Errorf("the buckets count %v values, want 6", n)
	}
}
