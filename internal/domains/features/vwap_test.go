package features

import (
	"testing"

	proto "whatever/internal/protocol"
)

/*
TestVWAP covers vwap's maths: the typical price, (high + low + close) / 3, of the last period candles
weighted by their volume, rounded to 6 decimals; no value at zero total volume or below period
candles. The open is not read.
*/
func TestVWAP(t *testing.T) {
	bar := func(high, low, close, volume float64) proto.Candle {
		return proto.Candle{High: high, Low: low, Close: close, Volume: volume}
	}
	for _, tc := range []struct {
		name    string
		candles []proto.Candle // newest first
		want    float64
		ok      bool
	}{
		{"weighted", []proto.Candle{bar(11, 9, 10, 1), bar(22, 18, 20, 3)}, 17.5, true}, // (10 + 60) / 4
		{"the oldest outside the window",
			[]proto.Candle{bar(11, 9, 10, 1), bar(22, 18, 20, 3), bar(100, 100, 100, 50)}, 17.5, true},
		{"rounded", []proto.Candle{bar(11, 10, 10, 1), bar(10, 10, 10, 2)}, 10.111111, true}, // (31/3 + 20) / 3
		{"zero volume", []proto.Candle{bar(11, 9, 10, 0), bar(22, 18, 20, 0)}, 0, false},
		{"below period", []proto.Candle{bar(11, 9, 10, 1)}, 0, false},
	} {
		f := create(t, VWAPID, map[string]any{"period": 2})
		if got, ok := bindOver[float64](t, f, tc.candles)(); ok != tc.ok || got != tc.want {
			t.Errorf("%s %s = %v %v, want %v %v", f.ID, tc.name, got, ok, tc.want, tc.ok)
		}
	}
}
