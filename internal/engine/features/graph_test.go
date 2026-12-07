package features

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	feat "whatever/internal/domains/features"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
	reg "whatever/internal/registry"
)

// pair is the coordinate of the pair (a, b).
func pair(a, b int) [2]int { return [2]int{a, b} }

/*
TestGraphNoRings covers the split between graph and engine: newGraph binds every node and allocates no
ring or copy, and New allocates them, the nodes then reading and writing without being bound again.
*/
func TestGraphNoRings(t *testing.T) {
	st := testStreams()
	g, err := newGraph(st, slices.Concat(
		over(diff(), "diff-last", map[string]string{"last": "last"}, stream(btc5m)),
		on(last(), stream(btc5m)),
	))
	if err != nil {
		t.Fatal(err)
	}

	lastCol := resultsOf[float64](t, g.columns["last"]) // diff reads its history: a copy on btc5m
	diffCol := g.columns["diff-last"].(*results[float64])
	if lastCol.buf != nil || diffCol.buf != nil {
		t.Fatalf("newGraph allocated a buffer")
	}
	if lastCol.cellv.Copies[btc5m].Vals != nil {
		t.Fatalf("newGraph allocated a copy")
	}
	if lastCol.nodes[btc5m] == nil || diffCol.nodes[btc5m] == nil {
		t.Errorf("a node on btc5m is not bound")
	}
	if lastCol.nodes[eth5m] != nil {
		t.Errorf("a node is bound on a stream the ID does not run on")
	}

	e := New(g, quietLog())
	if c := lastCol.cellv.Copies[btc5m].Vals; cap(c) != 2 {
		t.Fatalf("New allocated a copy of capacity %d, want 2", cap(c))
	}
	buf := streamCandles(st, 3)
	for col := int64(0); col < 3; col++ {
		e.pin(at(buf, col))
		g.columns["last"].fire(btc5m, col)
		diffCol.fire(btc5m, col)
	}
	want := closeAt(btc5m, 2) - closeAt(btc5m, 1)
	if v, s, _ := diffCol.view.Latest(btc5m); v != want || s != frame.Fresh {
		t.Errorf("diff = %v %d, want %v Fresh", v, s, want)
	}
}

/*
TestGraphDepths covers candle copy sizes: a stream's depth is the longest Lookback among the instances
reading its candles, a pair's counting for both ends and a dependent's not at all; newGraph allocates
no copy, and New allocates one per stream with a depth, as deep as it.
*/
func TestGraphDepths(t *testing.T) {
	wide := spread()
	wide.Lookback = 7
	g, err := newGraph(testStreams(), slices.Concat(
		on(sum(5), stream(eth5m)),
		on(sum(2), stream(eth5m)),
		on(wide, pair(btc5m, eth5m)),
		on(last(), stream(btc5m), stream(rolling1h)),
		over(diff(), "diff-last", map[string]string{"last": "last"}, stream(rolling1h)),
	))
	if err != nil {
		t.Fatal(err)
	}

	want := make([]int, 4)
	want[btc5m], want[eth5m], want[rolling1h] = 7, 7, 1 // the dependent diff (2) does not count
	if !slices.Equal(g.depth, want) {
		t.Errorf("depths = %v, want %v", g.depth, want)
	}
	for s, h := range g.history {
		if h != nil {
			t.Errorf("stream %d: newGraph allocated a copy", s)
		}
	}

	New(g, quietLog())
	for s, h := range g.history {
		if cap(h) != want[s] || (want[s] == 0) != (h == nil) {
			t.Errorf("stream %d: copy of capacity %d (nil %t), want %d", s, cap(h), h == nil, want[s])
		}
	}
}

/*
TestGraphCopyDepths covers dependency copy sizes: a dependency's depth at a stream is the longest
Lookback among the instances reading it there, a pair's counting on both ends; readers with a Lookback
of 1 leave none, and each dependency of a chain has its own. newGraph makes the columns with a depth
copied, with those depths, and leaves the rest without copies.
*/
func TestGraphCopyDepths(t *testing.T) {
	st := testStreams()
	deps := map[string]string{"last": "last"}
	instances := slices.Concat(
		on(last(), stream(direct1h), stream(btc5m), stream(eth5m), stream(rolling1h)),
		over(window(3), "window_3-last", deps, stream(btc5m)),
		over(window(6), "window_6-last", deps, stream(btc5m), stream(rolling1h)),
		over(pwindow(4), "pwindow_4-last", deps, pair(btc5m, eth5m)),
		over(pdiff(), "pdiff-last", deps, pair(direct1h, rolling1h)), // Lookback 1
		over(seen(), "seen-last", deps, stream(eth5m)),               // Lookback 1
		over(diff(), "diff-last", deps, stream(direct1h)),
		over(ddiff(), "ddiff-diff-last", map[string]string{"diff": "diff-last"}, stream(direct1h)),
	)

	want := map[string][]int{"last": make([]int, 4), "diff-last": make([]int, 4)}
	want["last"][direct1h], want["last"][btc5m], want["last"][eth5m], want["last"][rolling1h] = 2, 6, 4, 6
	want["diff-last"][direct1h] = 2
	got := copyDepths(st, instances)
	if !maps.EqualFunc(got, want, slices.Equal) {
		t.Errorf("depths = %v, want %v", got, want)
	}

	g := mustGraph(t, st, instances)
	for id, c := range g.columns {
		cp, ok := c.(*copied[float64])
		if ok != (want[id] != nil) || ok && !slices.Equal(cp.depths, want[id]) {
			t.Errorf("%s: column %T, want copied %t with depths %v", id, c, want[id] != nil, want[id])
		}
	}
}

// TestGraphShapes covers ring sizes: a stream's ring holds the longest Lookback in bars at its period
// and window, and is empty where the ID does not run.
func TestGraphShapes(t *testing.T) {
	st := testStreams()

	t.Run("the longest lookback, at each stream's period and window", func(t *testing.T) {
		g, err := newGraph(st, slices.Concat(
			on(last(), stream(direct1h), stream(btc5m), stream(rolling1h)),
			on(sum(5), stream(eth5m)),
		))
		if err != nil {
			t.Fatal(err)
		}
		lastCol := g.columns["last"].(*results[float64])
		want := []frame.Shape{
			direct1h:  {Slots: 5, Period: 12, Window: 1, Bars: 5},
			btc5m:     {Slots: 5, Period: 1, Window: 1, Bars: 5},
			eth5m:     {}, // last does not run here
			rolling1h: {Slots: 60, Period: 1, Window: 12, Bars: 5},
		}
		if !slices.Equal(lastCol.shapes, want) {
			t.Errorf("shapes = %+v, want %+v", lastCol.shapes, want)
		}

		New(g, quietLog())
		if n := lastCol.buf.Ring(eth5m).Len(); n != 0 {
			t.Errorf("ring where the ID does not run has %d slots", n)
		}
		if n := lastCol.buf.Ring(rolling1h).Len(); n != 60 {
			t.Errorf("rolling ring has %d slots, want 60", n)
		}
	})

	t.Run("one bar without lookback", func(t *testing.T) {
		f := last()
		f.Lookback = 0
		g, err := newGraph(st, on(f, stream(btc5m)))
		if err != nil {
			t.Fatal(err)
		}
		want := frame.Shape{Slots: 1, Period: 1, Window: 1, Bars: 1}
		if got := g.columns["last"].(*results[float64]).shapes[btc5m]; got != want {
			t.Errorf("shape = %+v, want %+v", got, want)
		}
	})
}

// TestGraphBindErrors covers what binding finds, all of it reported by one call: a value type with no
// case, a dependency read as the wrong type or undeclared, and a Bind at odds with its feature's Pair.
func TestGraphBindErrors(t *testing.T) {
	wrongPair := feature.Feature{ID: "wrongpair", Lookback: 1,
		Bind: func(b *feature.Binder) func() (float64, bool) {
			feature.PairCandles(b)
			return nil
		}}
	wrongSingle := feature.Feature{ID: "wrongsingle", Lookback: 1, Pair: true,
		Bind: func(b *feature.Binder) func() (float64, bool) {
			feature.Candles(b)
			return nil
		}}

	_, err := newGraph(testStreams(), slices.Concat(
		on(last(), stream(btc5m)),
		on(sign(), stream(btc5m)),
		over(diff(), "diff-sign", map[string]string{"last": "sign"}, stream(btc5m)),
		over(diff(), "diff-none", nil, stream(btc5m)),
		on(wrongPair, stream(btc5m)),
		on(wrongSingle, pair(btc5m, eth5m)),
		on(label(), stream(btc5m)),
	))
	if err == nil {
		t.Fatal("no error")
	}

	want := []string{
		"features: label: unsupported Bind func(*feature.Binder) func() (string, bool)",
		`features: diff-sign on BTCUSDT:5m:btc_5m: feature: dependency "last" is not float64`,
		`features: diff-none on BTCUSDT:5m:btc_5m: feature: no dependency of type "last"`,
		"features: wrongpair on BTCUSDT:5m:btc_5m: feature: PairCandles on a single-stream node",
		"features: wrongsingle on BTCUSDT:5m:btc_5m, ETHUSDT:5m:eth_5m: feature: Candles on a pair node",
	}
	if got := strings.Split(err.Error(), "\n"); !slices.Equal(got, want) {
		t.Errorf("errors:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestGraphErrors covers what newGraph checks before binding, each error naming the composed ID and
// coordinate.
func TestGraphErrors(t *testing.T) {
	const (
		btcID     = "BTCUSDT:5m:btc_5m"
		ethID     = "ETHUSDT:5m:eth_5m"
		directID  = "BTCUSDT:1h:btc_1h"
		rollingID = "BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m"
	)
	lastDep := map[string]string{"last": "last"}

	for _, c := range []struct {
		name      string
		instances []instance
		want      string
	}{
		{"an ID twice on one coordinate", on(last(), stream(btc5m), stream(btc5m)),
			"features: last on " + btcID + ": runs twice on one coordinate"},
		{"a dependency not running at the stream", slices.Concat(
			on(last(), stream(eth5m)),
			over(diff(), "diff-last", lastDep, stream(btc5m))),
			`features: diff-last on ` + btcID + `: dependency "last": last does not run on ` + btcID},
		{"a dependency not running on one end", slices.Concat(
			on(last(), stream(direct1h)),
			over(pdiff(), "pdiff-last", lastDep, pair(direct1h, rolling1h))),
			`features: pdiff-last on ` + directID + `, ` + rollingID +
				`: dependency "last": last does not run on ` + rollingID},
		{"a dependency on a pair result", slices.Concat(
			on(spread(), pair(btc5m, eth5m)),
			over(diff(), "diff-spread", map[string]string{"last": "spread"}, stream(btc5m))),
			`features: diff-spread on ` + btcID + `: dependency "last": spread does not run on ` + btcID},
		{"two variants under one ID", slices.Concat(
			over(last(), "x", nil, stream(btc5m)),
			over(sum(2), "x", nil, stream(eth5m))),
			`features: x on ` + ethID + `: variants "last" and "sum_2" under one ID`},
		{"one ID as a stream and a pair feature", slices.Concat(
			over(last(), "x", nil, stream(btc5m)),
			over(feature.Feature{ID: "last", Pair: true, Bind: spread().Bind}, "x", nil, pair(btc5m, eth5m))),
			"features: x on " + btcID + ", " + ethID + `: variants "last" and "last" under one ID`},
		{"a stream outside the table", on(last(), stream(9)),
			"features: last on stream 9: no such stream"},
		{"a pair's ends equal", on(spread(), pair(btc5m, btc5m)),
			"features: spread on " + btcID + ", " + btcID +
				": a pair's ends must be two streams of the table, lower first"},
		{"a pair's ends reversed", on(spread(), pair(eth5m, btc5m)),
			"features: spread on " + ethID + ", " + btcID +
				": a pair's ends must be two streams of the table, lower first"},
		{"a pair's end outside the table", on(spread(), pair(btc5m, 9)),
			"features: spread on " + btcID + ", stream 9" +
				": a pair's ends must be two streams of the table, lower first"},
		{"a pair feature on one stream", on(spread(), stream(btc5m)),
			"features: spread on " + btcID + ": a pair feature on one stream"},
		{"a single-stream feature on a pair", on(last(), pair(btc5m, eth5m)),
			"features: last on " + btcID + ", " + ethID + ": a single-stream feature on a pair"},
		{"a dependent of an unsupported value type reports only its cause", slices.Concat(
			on(label(), stream(btc5m)),
			over(diff(), "diff-label", map[string]string{"last": "label"}, stream(btc5m))),
			"features: label: unsupported Bind func(*feature.Binder) func() (string, bool)"},
	} {
		_, err := newGraph(testStreams(), c.instances)
		if err == nil || err.Error() != c.want {
			t.Errorf("%s:\n got %v\nwant %s", c.name, err, c.want)
		}
	}
}

/*
TestGraphDescribe covers each composed ID's description: its spec's type and universe, a dependency
pulled beyond its own universe keeping its own, a dependency chain, a pair feature with its pairs, int
and struct values, and coordinates by stream ID in table order.
*/
func TestGraphDescribe(t *testing.T) {
	const (
		d1h = "BTCUSDT:1h:btc_1h"
		btc = "BTCUSDT:5m:btc_5m"
		eth = "ETHUSDT:5m:eth_5m"
		r1h = "BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m"
	)
	returns, err := reg.Features.Create(feat.ReturnsID, period(1))
	if err != nil {
		t.Fatal(err)
	}
	g, err := expandTest([]feature.Spec{
		spec("last", "eth", last()),
		spec("diff", "", diff()),
		spec("ddiff", "btc", ddiff()),
		spec("sign", "d1h", sign()),
		spec("pdiff", "pairs", pdiff()),
		spec(feat.ReturnsID, "btc", returns),
	})
	if err != nil {
		t.Fatal(err)
	}

	float := proto.ValueDescription{Kind: "float"}
	every := []string{d1h, btc, eth, r1h}
	want := map[string]proto.FeatureDescription{
		"last": {ID: "last", Type: "last", Variant: "last", Universe: "eth", Lookback: 1, Value: float,
			Streams: every},
		"diff-last": {ID: "diff-last", Type: "diff", Variant: "diff", Lookback: 2, Value: float,
			Deps: map[string]string{"last": "last"}, Streams: every},
		"ddiff-diff-last": {ID: "ddiff-diff-last", Type: "ddiff", Variant: "ddiff", Universe: "btc",
			Lookback: 2, Value: float, Deps: map[string]string{"diff": "diff-last"}, Streams: []string{btc}},
		"sign": {ID: "sign", Type: "sign", Variant: "sign", Universe: "d1h", Lookback: 1,
			Value: proto.ValueDescription{Kind: "int"}, Streams: []string{d1h}},
		"pdiff-last": {ID: "pdiff-last", Type: "pdiff", Variant: "pdiff", Universe: "pairs", Pair: true,
			Lookback: 1, Value: float, Deps: map[string]string{"last": "last"},
			Pairs: [][2]string{{d1h, r1h}, {btc, eth}}},
		"returns_1": {ID: "returns_1", Type: feat.ReturnsID, Variant: "returns_1", Universe: "btc",
			Lookback: 2, Value: proto.ValueDescription{Kind: "struct", Fields: []string{"simple", "log"}},
			Streams: []string{btc}},
	}

	got := g.Describe(testStreams())
	for _, id := range slices.Sorted(maps.Keys(want)) {
		if !reflect.DeepEqual(got[id], want[id]) {
			t.Errorf("%s:\n got %+v\nwant %+v", id, got[id], want[id])
		}
	}
	if !slices.Equal(slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want))) {
		t.Errorf("IDs %v, want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(want)))
	}
}

// TestResultsValue covers a struct value's fields: json names, the field name untagged, "-" and
// unexported fields skipped, an untagged embedded struct's fields promoted and a tagged one named.
func TestResultsValue(t *testing.T) {
	type Stats struct {
		Mean float64 `json:"mean"`
		Std  float64 `json:"std"`
	}
	type Inner struct{ X float64 }
	type value struct {
		A float64 `json:"a,omitempty"`
		Stats
		B      float64
		Hidden float64 `json:"-"`
		c      float64
		*Inner `json:"inner"`
	}
	_ = value{}.c
	got := (&results[value]{}).value()
	want := proto.ValueDescription{Kind: "struct", Fields: []string{"a", "mean", "std", "B", "inner"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("value = %+v, want %+v", got, want)
	}
}
