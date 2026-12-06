package features

import (
	"math"
	"testing"

	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
)

// bindOverRSI binds f on one stream whose rsi results are vals, newest first; a NaN is a Gap slot.
func bindOverRSI(t *testing.T, f feature.Feature, vals []float64) func() (float64, bool) {
	t.Helper()
	n := int64(len(vals))
	buf := frame.NewBuffer[float64]([]frame.Shape{{Slots: n, Period: 1, Window: 1, Bars: n}})
	for col := range n {
		if v := vals[n-1-col]; math.IsNaN(v) {
			buf.Ring(0).Put(col, 0, frame.Gap)
		} else {
			buf.Ring(0).Put(col, v, frame.Fresh)
		}
	}
	rv := frame.NewView(n-1, 300_000, frame.Current, true, buf)

	b := feature.NewBinder([2]int{0, -1}, nil, nil, map[string]any{RSIID: &feature.Cell[float64]{View: &rv}})
	node := f.Bind.(feature.Bind[float64])(b)
	if err := b.Err(); err != nil {
		t.Fatalf("%s: Bind: %v", f.ID, err)
	}
	return node
}

// TestZScore covers zscore's maths over its rsi results: the population z-score of the newest among the
// last period Fresh ones, Gap slots skipped; no value with fewer results or when they are all equal; no
// allocation per call.
func TestZScore(t *testing.T) {
	nan := math.NaN()
	z := 1 / math.Sqrt(2.0/3) // 3 among {3, 2, 1}
	for _, tc := range []struct {
		vals []float64 // newest first
		want float64
		ok   bool
	}{
		{[]float64{3, 2, 1}, z, true},
		{[]float64{1, 2, 3}, -z, true},
		{[]float64{3, 2, 1, 40}, z, true},
		{[]float64{3, nan, 2, 1}, z, true},
		{[]float64{3, 2}, 0, false},
		{[]float64{3, nan, 2}, 0, false},
		{[]float64{5, 5, 5}, 0, false},
		{[]float64{33.333333, 33.333333, 33.333333}, 0, false},
	} {
		f := create(t, ZScoreID, map[string]any{"period": 3})
		node := bindOverRSI(t, f, tc.vals)
		if got, ok := node(); ok != tc.ok || math.Abs(got-tc.want) > 1e-12 {
			t.Errorf("%s over %v = %v %v, want %v %v", f.ID, tc.vals, got, ok, tc.want, tc.ok)
		}
		if allocs := testing.AllocsPerRun(100, func() { node() }); allocs != 0 {
			t.Errorf("%s over %v: %v allocations per call, want 0", f.ID, tc.vals, allocs)
		}
	}
}
