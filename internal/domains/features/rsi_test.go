package features

import "testing"

/*
TestRSI covers rsi's maths: 100 − 100 / (1 + RS) over the last period close changes, RS the simple
average of the gains over that of the losses; 100 when none is a loss; no value
below period + 1 candles.
*/
func TestRSI(t *testing.T) {
	for _, tc := range []struct {
		closes []float64 // newest first
		want   float64
		ok     bool
	}{
		{[]float64{3, 1, 2, 1}, 75, true},                // gains 2 + 1, losses 1: RS 3
		{[]float64{3, 1, 2, 1, 100}, 75, true},           // the oldest change is outside the window
		{[]float64{2, 1, 2, 1}, 66.66666666666666, true}, // RS 2: 100 − 100/3
		{[]float64{1, 2, 3, 4}, 0, true},                 // losses only
		{[]float64{4, 3, 2, 1}, 100, true},               // gains only
		{[]float64{5, 5, 5, 5}, 100, true},               // no change, so no loss
		{[]float64{3, 2, 1}, 0, false},
	} {
		f := create(t, RSIID, map[string]any{"period": 3})
		if got, ok := bindOver[float64](t, f, closes(tc.closes...))(); ok != tc.ok || got != tc.want {
			t.Errorf("%s over %v = %v %v, want %v %v", f.ID, tc.closes, got, ok, tc.want, tc.ok)
		}
	}
}
