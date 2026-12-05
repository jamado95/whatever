package features

import "testing"

// TestSMA covers sma's maths: the mean of the last period closes, rounded to 6 decimals; no value
// below period candles.
func TestSMA(t *testing.T) {
	for _, tc := range []struct {
		period int
		closes []float64 // newest first
		want   float64
		ok     bool
	}{
		{3, []float64{3, 2, 1}, 2, true},
		{3, []float64{4, 3, 2, 1}, 3, true},     // the oldest is outside the window
		{3, []float64{2, 1, 1}, 1.333333, true}, // 4/3, rounded
		{1, []float64{7, 1}, 7, true},
		{3, []float64{2, 1}, 0, false},
	} {
		f := create(t, SMAID, map[string]any{"period": tc.period})
		if got, ok := bindOver[float64](t, f, closes(tc.closes...))(); ok != tc.ok || got != tc.want {
			t.Errorf("%s over %v = %v %v, want %v %v", f.ID, tc.closes, got, ok, tc.want, tc.ok)
		}
	}
}
