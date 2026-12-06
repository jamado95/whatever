package features

import (
	"math"
	"testing"

	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
)

/*
bindOverReturns binds pair feature f on two streams whose returns results have the Log values xs and
ys, newest first, both newest at the frame; a NaN is a Gap slot.
*/
func bindOverReturns(t *testing.T, f feature.Feature, xs, ys []float64) func() (float64, bool) {
	t.Helper()
	n := int64(max(len(xs), len(ys)))
	sh := frame.Shape{Slots: n, Period: 1, Window: 1, Bars: n}
	buf := frame.NewBuffer[Returns]([]frame.Shape{sh, sh})
	for i, vals := range [][]float64{xs, ys} {
		for k, v := range vals {
			col := n - 1 - int64(k)
			if math.IsNaN(v) {
				buf.Ring(i).Put(col, Returns{}, frame.Gap)
			} else {
				buf.Ring(i).Put(col, Returns{Log: v}, frame.Fresh)
			}
		}
	}
	rv := frame.NewView(n-1, 300_000, frame.Current, true, buf)

	b := feature.NewBinder([2]int{0, 1}, nil, nil, map[string]any{ReturnsID: &feature.Cell[Returns]{View: &rv}})
	node := f.Bind.(feature.Bind[float64])(b)
	if err := b.Err(); err != nil {
		t.Fatalf("%s: Bind: %v", f.ID, err)
	}
	return node
}

/*
TestCorr covers corr's maths over its ends' returns: the Pearson correlation of their last period Log
returns; no value while a gap on either end is among its last period bars, with fewer results on
either end, or when either end's are all equal; no allocation per call.
*/
func TestCorr(t *testing.T) {
	nan := math.NaN()
	for _, tc := range []struct {
		xs, ys []float64 // newest first
		want   float64
		ok     bool
	}{
		{[]float64{3, 2, 1}, []float64{6, 4, 2}, 1, true},
		{[]float64{3, 2, 1}, []float64{1, 2, 3}, -1, true},
		{[]float64{1, 2, 4}, []float64{1, 3, 2}, math.Sqrt(3.0 / 28), true},
		{[]float64{3, 2, 1, 40}, []float64{6, 4, 2, -7}, 1, true},
		{[]float64{3, 2, 1, nan}, []float64{6, 4, 2, 0}, 1, true},
		{[]float64{3, nan, 2, 1}, []float64{6, 4, 2, 0}, 0, false},
		{[]float64{3, 2, 1, 0}, []float64{6, 4, nan, 2}, 0, false},
		{[]float64{nan, 3, 2, 1}, []float64{6, 4, 2, 0}, 0, false},
		{[]float64{3, 2}, []float64{6, 4, 2}, 0, false},
		{[]float64{3, 2, 1}, []float64{6, 4}, 0, false},
		{[]float64{5, 5, 5}, []float64{1, 2, 3}, 0, false},
		{[]float64{1, 2, 3}, []float64{0.1, 0.1, 0.1}, 0, false},
	} {
		f := create(t, CorrID, map[string]any{"period": 3})
		node := bindOverReturns(t, f, tc.xs, tc.ys)
		if got, ok := node(); ok != tc.ok || math.Abs(got-tc.want) > 1e-12 {
			t.Errorf("%s over %v, %v = %v %v, want %v %v", f.ID, tc.xs, tc.ys, got, ok, tc.want, tc.ok)
		}
		if allocs := testing.AllocsPerRun(100, func() { node() }); allocs != 0 {
			t.Errorf("%s over %v, %v: %v allocations per call, want 0", f.ID, tc.xs, tc.ys, allocs)
		}
	}
}
