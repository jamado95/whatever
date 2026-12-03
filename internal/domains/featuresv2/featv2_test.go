package featv2

import (
	"math"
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
	f, err := reg.FeatureTypes.Create(typ, opts)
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

// TestFeatures covers each type's ID, lookback and shape: one stream, the dependency types it reads, and
// a Bind of its value type.
func TestFeatures(t *testing.T) {
	deps := map[string][]string{ZScoreID: {RSIID}} // by type; none reads candles only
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
	} {
		f := create(t, tc.typ, tc.opts)
		if f.ID != tc.id || f.Lookback != tc.lookback {
			t.Errorf("%s %v: ID, Lookback = %q, %d, want %q, %d", tc.typ, tc.opts, f.ID, f.Lookback, tc.id, tc.lookback)
		}
		if strings.Contains(f.ID, "-") {
			t.Errorf("%s: ID contains '-'", f.ID)
		}
		if f.Pair || !slices.Equal(f.Deps, deps[tc.typ]) {
			t.Errorf("%s: Pair, Deps = %v, %v, want false, %v", f.ID, f.Pair, f.Deps, deps[tc.typ])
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
	for _, typ := range []string{SMAID, EMAID, RSIID, VWAPID, ReturnsID, ZScoreID} {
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
	)
	for _, r := range rows {
		if f, err := reg.FeatureTypes.Create(r.typ, r.opts); err == nil {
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

// bindOver binds f on one stream whose candles close at closes, newest first, every one Fresh.
func bindOver[T any](t *testing.T, f feature.Feature, closes []float64) func() (T, bool) {
	t.Helper()
	n := int64(len(closes))
	buf := frame.NewBuffer[proto.Candle]([]frame.Shape{{Slots: n, Period: 1, Window: 1, Bars: n}})
	for col := range n {
		c := closes[n-1-col]
		buf.Ring(0).Put(col, proto.Candle{Open: c, High: c, Low: c, Close: c}, frame.Fresh)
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
		got, ok := bindOver[Returns](t, f, tc.closes)()
		if ok != tc.ok || math.Abs(got.Simple-tc.want.Simple) > 1e-12 || math.Abs(got.Log-tc.want.Log) > 1e-12 {
			t.Errorf("%s over %v = %+v %v, want %+v %v", f.ID, tc.closes, got, ok, tc.want, tc.ok)
		}
	}
}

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

	b := feature.NewBinder([2]int{0, -1}, nil, nil, map[string]any{RSIID: &rv})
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
