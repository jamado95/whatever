package features

import (
	"math"
	"testing"
)

// TestReturns covers returns' maths: the newest close against the close period bars before it, and
// no value without period+1 closes or when either close is not positive.
func TestReturns(t *testing.T) {
	for _, tc := range []struct {
		period int
		closes []float64 // newest first
		want   Returns
		ok     bool
	}{
		{1, []float64{110, 100}, Returns{Simple: 0.1, Log: math.Log(1.1)}, true},
		{1, []float64{90, 100, 50}, Returns{Simple: -0.1, Log: math.Log(0.9)}, true},
		{3, []float64{90, 95, 105, 120, 130}, Returns{Simple: -0.25, Log: math.Log(0.75)}, true},
		{3, []float64{90, 95, 105}, Returns{}, false},
		{1, []float64{0, 100}, Returns{}, false},
		{1, []float64{110, -100}, Returns{}, false},
	} {
		f := create(t, ReturnsID, map[string]any{"period": tc.period})
		got, ok := bindOver[Returns](t, f, closes(tc.closes...))()
		if ok != tc.ok || math.Abs(got.Simple-tc.want.Simple) > 1e-12 || math.Abs(got.Log-tc.want.Log) > 1e-12 {
			t.Errorf("%s over %v = %+v %v, want %+v %v", f.ID, tc.closes, got, ok, tc.want, tc.ok)
		}
	}
}
