// Package stats holds the arithmetic of the benchmark program: percentiles of one run, the
// median, minimum and maximum of a number over the runs, and the log-linear histogram.
package stats

import (
	"math"
	"sort"
)

// Stat is the object of the result format that summarises one number over the runs of an
// entry: the median, the smallest and the largest value (docs/benchmarks-format.md, section 1).
type Stat struct {
	Median float64 `json:"median"`
	Min    float64 `json:"min"`
	Max    float64 `json:"max"`
}

// Percentile returns the value at index floor(n x p) of sorted, which must be in
// increasing order, as the stall program of runtime-go does (benchmarks-transports.md,
// section 4). The index is kept inside the slice, so that p = 1 gives the largest value.
// It returns 0 for an empty slice, which no caller passes.
func Percentile(sorted []float64, p float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	i := int(math.Floor(float64(n) * p))
	if i >= n {
		i = n - 1
	}
	if i < 0 {
		i = 0
	}
	return sorted[i]
}

// Sorted returns a sorted copy of v and leaves v as it was.
func Sorted(v []float64) []float64 {
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	return s
}

// Median returns the middle value of v, the mean of the two middle ones when v has an even
// number of values; 0 for an empty slice.
func Median(v []float64) float64 {
	s := Sorted(v)
	n := len(s)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

// Summarize returns the Stat of the values, one for each run, or nil when there are none.
func Summarize(v []float64) *Stat {
	if len(v) == 0 {
		return nil
	}
	s := Sorted(v)
	return &Stat{Median: Median(v), Min: s[0], Max: s[len(s)-1]}
}

// SpreadPct is (max - min) / median x 100 of a Stat, the spread_pct of the format; 0 when the
// median is 0.
func SpreadPct(s *Stat) float64 {
	if s == nil || s.Median == 0 {
		return 0
	}
	return (s.Max - s.Min) / s.Median * 100
}

// WithinPct reports whether a and b differ by at most pct percent of the larger one.
func WithinPct(a, b, pct float64) bool {
	hi := math.Max(math.Abs(a), math.Abs(b))
	return hi == 0 || math.Abs(a-b)/hi*100 <= pct
}

// Histogram returns the buckets of the optional rtt_histogram_us: each value is rounded up to two
// significant digits, and a bucket is [upper_bound, count], in increasing order of the bound.
func Histogram(values []float64) [][2]float64 {
	counts := map[float64]float64{}
	for _, v := range values {
		counts[roundUp2(v)]++
	}
	out := make([][2]float64, 0, len(counts))
	for b, c := range counts {
		out = append(out, [2]float64{b, c})
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	return out
}

// roundUp2 rounds v up to two significant digits; 0 and negative values give 0.
func roundUp2(v float64) float64 {
	if v <= 0 {
		return 0
	}
	e := math.Pow(10, math.Floor(math.Log10(v))-1)
	return math.Ceil(v/e-1e-9) * e
}
