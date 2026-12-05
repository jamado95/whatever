package features

import (
	"testing"

	proto "whatever/internal/protocol"
)

/*
TestEngulfing covers engulfing_candle over the last two candles: up when a bullish body strictly
engulfs a bearish one, down for the reverse, none for two of one direction or a body meeting the
previous one's edge. A flat candle is bearish. No value below two candles.
*/
func TestEngulfing(t *testing.T) {
	oc := func(open, close float64) proto.Candle {
		return proto.Candle{Open: open, High: max(open, close), Low: min(open, close), Close: close}
	}
	for _, tc := range []struct {
		name    string
		candles []proto.Candle // newest first
		want    DirectionalMarker
		ok      bool
	}{
		{"bullish engulfing", []proto.Candle{oc(7, 11), oc(10, 8)}, DirectionalMarkerUp, true},
		{"bearish engulfing", []proto.Candle{oc(11, 7), oc(8, 10)}, DirectionalMarkerDown, true},
		{"two bullish", []proto.Candle{oc(7, 11), oc(8, 10)}, DirectionalMarkerNoop, true},
		{"two bearish", []proto.Candle{oc(11, 7), oc(10, 8)}, DirectionalMarkerNoop, true},
		{"bullish, not engulfing", []proto.Candle{oc(9, 11), oc(10, 8)}, DirectionalMarkerNoop, true},
		{"bullish, open at the previous close", []proto.Candle{oc(8, 11), oc(10, 8)}, DirectionalMarkerNoop, true},
		{"bullish, close at the previous open", []proto.Candle{oc(7, 10), oc(10, 8)}, DirectionalMarkerNoop, true},
		{"bearish, open at the previous close", []proto.Candle{oc(10, 7), oc(8, 10)}, DirectionalMarkerNoop, true},
		{"bearish, close at the previous open", []proto.Candle{oc(11, 8), oc(8, 10)}, DirectionalMarkerNoop, true},
		{"bullish over a flat one", []proto.Candle{oc(8, 10), oc(9, 9)}, DirectionalMarkerUp, true},
		{"bearish over a flat one", []proto.Candle{oc(11, 7), oc(9, 9)}, DirectionalMarkerNoop, true},
		{"the oldest outside the window", []proto.Candle{oc(7, 11), oc(10, 8), oc(0, 100)}, DirectionalMarkerUp, true},
		{"one candle", []proto.Candle{oc(7, 11)}, DirectionalMarkerNoop, false},
	} {
		f := create(t, EngulfingID, nil)
		if got, ok := bindOver[int](t, f, tc.candles)(); ok != tc.ok || got != tc.want {
			t.Errorf("%s %s = %v %v, want %v %v", f.ID, tc.name, got, ok, tc.want, tc.ok)
		}
	}
}
