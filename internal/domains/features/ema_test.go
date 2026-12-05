package features

import "testing"

/*
TestEMA covers ema's maths: seeded with the SMA of the oldest period of the last 2 × period closes,
then stepped over the newer ones with the multiplier smoothing / (period + 1), rounded to 6 decimals.
Below 2 × period closes the seed takes the oldest period of those there are; no value below period.
*/
func TestEMA(t *testing.T) {
	p3 := map[string]any{"period": 3} // multiplier 0.5
	for _, tc := range []struct {
		opts   map[string]any
		closes []float64 // newest first
		want   float64
		ok     bool
	}{
		{p3, []float64{6, 5, 4, 3, 2, 1}, 5, true},    // seed 2, then 3, 4, 5
		{p3, []float64{7, 6, 5, 4, 3, 2, 1}, 6, true}, // the oldest is outside the window: seed 3
		// multiplier 0.75: seed 2, then 3.5, 4.625, 5.65625
		{map[string]any{"period": 3, "smoothing": 3.0}, []float64{6, 5, 4, 3, 2, 1}, 5.65625, true},
		{p3, []float64{2, 0, 0, 1}, 1.166667, true}, // seed 1/3, then 1 + 1/6, rounded
		{p3, []float64{3, 2, 1}, 2, true},           // the seed alone
		{p3, []float64{2, 1}, 0, false},
	} {
		f := create(t, EMAID, tc.opts)
		if got, ok := bindOver[float64](t, f, closes(tc.closes...))(); ok != tc.ok || got != tc.want {
			t.Errorf("%s over %v = %v %v, want %v %v", f.ID, tc.closes, got, ok, tc.want, tc.ok)
		}
	}
}
