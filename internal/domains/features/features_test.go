package features

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
	reg "whatever/internal/registry"
)

func create(t *testing.T, typ string, opts map[string]any) feature.Feature {
	t.Helper()
	f, err := reg.Features.Create(typ, opts)
	if err != nil {
		t.Fatalf("create %s %v: %v", typ, opts, err)
	}
	return f
}

// valueType names a Bind's value type, or "" for anything else.
func valueType(bind any) string {
	switch bind.(type) {
	case feature.Bind[float64]:
		return "float64"
	case feature.Bind[int]:
		return "int"
	case feature.Bind[Returns]:
		return "Returns"
	}
	return ""
}

// TestFeatures covers each type's ID, lookback and shape: one stream or a pair, the dependency types it
// reads, and a Bind of its value type.
func TestFeatures(t *testing.T) {
	deps := map[string][]string{ZScoreID: {RSIID}, CorrID: {ReturnsID}} // by type; none reads candles only
	pair := map[string]bool{CorrID: true}
	for _, tc := range []struct {
		typ      string
		opts     map[string]any
		id       string
		lookback int
		value    string // the Bind's value type
	}{
		{SMAID, map[string]any{"period": 20}, "sma_20", 20, "float64"},
		{EMAID, map[string]any{"period": 20}, "ema_20_s2", 40, "float64"},
		{EMAID, map[string]any{"period": 20, "smoothing": 2.0}, "ema_20_s2", 40, "float64"},
		{EMAID, map[string]any{"period": 20, "smoothing": 3.0}, "ema_20_s3", 40, "float64"},
		{EMAID, map[string]any{"period": 20, "smoothing": 2.5}, "ema_20_s2.5", 40, "float64"},
		{EMAID, map[string]any{"period": 20, "smoothing": 0.00001}, "ema_20_s0.00001", 40, "float64"},
		{RSIID, map[string]any{"period": 14}, "rsi_14", 15, "float64"},
		{VWAPID, map[string]any{"period": 50}, "vwap_50", 50, "float64"},
		{EngulfingID, nil, "engulfing_candle", 2, "int"},
		{ReturnsID, map[string]any{"period": 1}, "returns_1", 2, "Returns"},
		{ReturnsID, map[string]any{"period": 12}, "returns_12", 13, "Returns"},
		{ZScoreID, map[string]any{"period": 50}, "zscore_50", 50, "float64"},
		{ZScoreID, map[string]any{"period": 2}, "zscore_2", 2, "float64"},
		{CorrID, map[string]any{"period": 100}, "corr_100", 100, "float64"},
		{CorrID, map[string]any{"period": 2}, "corr_2", 2, "float64"},
	} {
		f := create(t, tc.typ, tc.opts)
		if f.ID != tc.id || f.Lookback != tc.lookback {
			t.Errorf("%s %v: ID, Lookback = %q, %d, want %q, %d", tc.typ, tc.opts, f.ID, f.Lookback, tc.id, tc.lookback)
		}
		if strings.Contains(f.ID, "-") {
			t.Errorf("%s: ID contains '-'", f.ID)
		}
		if f.Pair != pair[tc.typ] || !slices.Equal(f.Deps, deps[tc.typ]) {
			t.Errorf("%s: Pair, Deps = %v, %v, want %v, %v", f.ID, f.Pair, f.Deps, pair[tc.typ], deps[tc.typ])
		}
		if valueType(f.Bind) != tc.value {
			t.Errorf("%s: Bind is %T, want a Bind[%s]", f.ID, f.Bind, tc.value)
		}
	}
}

// TestConfigErrors covers the options each type rejects.
func TestConfigErrors(t *testing.T) {
	type row struct {
		typ  string
		opts map[string]any
	}
	var rows []row
	for _, typ := range []string{SMAID, EMAID, RSIID, VWAPID, ReturnsID, ZScoreID, CorrID} {
		rows = append(rows,
			row{typ, nil},
			row{typ, map[string]any{"period": 0}},
			row{typ, map[string]any{"period": -1}},
			row{typ, map[string]any{"period": 20, "unknown": 1}},
		)
	}
	rows = append(rows,
		row{EMAID, map[string]any{"period": 20, "smoothing": 0}},
		row{EMAID, map[string]any{"period": 20, "smoothing": -1}},
		row{EngulfingID, map[string]any{"period": 2}},
		row{ZScoreID, map[string]any{"period": 1}},
		row{CorrID, map[string]any{"period": 1}},
	)
	for _, r := range rows {
		if f, err := reg.Features.Create(r.typ, r.opts); err == nil {
			t.Errorf("%s %v: built %s, want an error", r.typ, r.opts, f.ID)
		}
	}
}

// TestNodeAllocations verifies each type's node computes a value from its stream's candle copy
// without allocating.
func TestNodeAllocations(t *testing.T) {
	const cols = 8
	buf := frame.NewBuffer[proto.Candle]([]frame.Shape{{Slots: cols, Period: 1, Window: 1, Bars: cols}})
	for col := range int64(cols) {
		open := 100 + float64(col)
		closePrice := open + float64(col%3) - 1
		buf.Ring(0).Put(col, proto.Candle{
			Open: open, High: open + 2, Low: open - 2, Close: closePrice, Volume: 10 + float64(col),
		}, frame.Fresh)
	}
	cv := frame.NewView(cols-1, 300_000, frame.Current, true, buf)
	copied, _ := cv.Data(0, cols, nil) // the engine's copy, as deep as the stream's reads
	history := [][]proto.Candle{copied}

	for _, f := range []feature.Feature{
		create(t, SMAID, map[string]any{"period": 3}),
		create(t, EMAID, map[string]any{"period": 3}),
		create(t, RSIID, map[string]any{"period": 3}),
		create(t, VWAPID, map[string]any{"period": 3}),
		create(t, EngulfingID, nil),
		create(t, ReturnsID, map[string]any{"period": 3}),
	} {
		b := feature.NewBinder([2]int{0, -1}, &cv, history, nil)
		var node func() bool
		switch bind := f.Bind.(type) {
		case feature.Bind[float64]:
			n := bind(b)
			node = func() bool { _, ok := n(); return ok }
		case feature.Bind[int]:
			n := bind(b)
			node = func() bool { _, ok := n(); return ok }
		case feature.Bind[Returns]:
			n := bind(b)
			node = func() bool { _, ok := n(); return ok }
		}
		if err := b.Err(); err != nil {
			t.Fatalf("%s: Bind: %v", f.ID, err)
		}
		if !node() {
			t.Errorf("%s: no value over %d candles", f.ID, cols)
		}
		if allocs := testing.AllocsPerRun(100, func() { node() }); allocs != 0 {
			t.Errorf("%s: %v allocations per call, want 0", f.ID, allocs)
		}
	}
}

// bindOver binds f on one stream whose candles are candles, newest first, every one Fresh.
func bindOver[T any](t *testing.T, f feature.Feature, candles []proto.Candle) func() (T, bool) {
	t.Helper()
	n := int64(len(candles))
	buf := frame.NewBuffer[proto.Candle]([]frame.Shape{{Slots: n, Period: 1, Window: 1, Bars: n}})
	for col := range n {
		buf.Ring(0).Put(col, candles[n-1-col], frame.Fresh)
	}
	cv := frame.NewView(n-1, 300_000, frame.Current, true, buf)
	copied, _ := cv.Data(0, int(n), nil)
	history := [][]proto.Candle{copied}

	b := feature.NewBinder([2]int{0, -1}, &cv, history, nil)
	node := f.Bind.(feature.Bind[T])(b)
	if err := b.Err(); err != nil {
		t.Fatalf("%s: Bind: %v", f.ID, err)
	}
	return node
}

// closes builds candles closing at cs, newest first, each flat at its close.
func closes(cs ...float64) []proto.Candle {
	out := make([]proto.Candle, len(cs))
	for i, c := range cs {
		out[i] = proto.Candle{Open: c, High: c, Low: c, Close: c}
	}
	return out
}

/*
TestSameBars covers the bar-length check over injected pairs: none without _pairs; none on pairs of one
bar length, a rolling 1h with a direct 1h among them; an error counting the pairs of different bar
lengths and naming the first, one for _pairs that are not pairs, and one for pairs without a table.
*/
func TestSameBars(t *testing.T) {
	st := proto.NewStreams([]proto.Stream{
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe5m, Provider: "p"},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "p"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe5m, Provider: "p"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe1h, Provider: "p"},
	}, map[string]map[proto.Timeframe]proto.TimeframeDerivationSet{
		"p": {proto.Timeframe5m: proto.NewTimeframeDerivationSet(proto.Timeframe1h)},
	})
	at := func(id string) int {
		i, ok := st.Index(id)
		if !ok {
			t.Fatalf("no stream %s", id)
		}
		return i
	}
	btc5m, btc1h, eth5m, eth1h := at("BTCUSDT:5m:p"), at("BTCUSDT:1h:p"), at("ETHUSDT:5m:p"), at("ETHUSDT:1h:p")
	rolling := at("BTCUSDT:1h:derived_BTCUSDT:5m:p")
	over := func(pairs ...[2]int) map[string]any {
		return map[string]any{"period": 3, "_streams": st, "_pairs": pairs}
	}

	for _, tc := range []struct {
		name string
		opts map[string]any
		want string // "" for none
	}{
		{"no _pairs", map[string]any{"period": 3}, ""},
		{"no options", nil, ""},
		{"pairs of one bar length", over([2]int{btc1h, eth1h}, [2]int{btc5m, eth5m}), ""},
		{"a rolling 1h with a direct 1h", over([2]int{btc1h, rolling}), ""},
		{"5m with 1h", over([2]int{btc1h, btc5m}, [2]int{btc1h, eth1h}, [2]int{eth1h, eth5m}),
			"pairs must share a bar length, but 2 of 3 do not; the first: BTCUSDT:1h:p (1h) and BTCUSDT:5m:p (5m)"},
		{"no pair", over(), ""},
		{"not pairs", map[string]any{"_pairs": "all"}, `dependency "_pairs" is string, want [][2]int`},
		{"no table", map[string]any{"_pairs": [][2]int{{btc1h, eth1h}}}, `missing dependency "_streams"`},
	} {
		err := sameBars(tc.opts)
		if got := fmt.Sprint(err); (tc.want == "" && err != nil) || (tc.want != "" && got != tc.want) {
			t.Errorf("%s: sameBars = %v, want %q", tc.name, err, tc.want)
		}
	}
}
