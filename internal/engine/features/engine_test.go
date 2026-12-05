package features

import (
	"slices"
	"testing"

	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
)

// run is an engine over the test stream table.
type run struct {
	st  *proto.Streams
	g   *Graph
	e   *Engine
	buf *frame.Buffer[proto.Candle]
}

func newRun(t *testing.T, cols int64, instances []instance) *run {
	t.Helper()
	st := testStreams()
	g, err := newGraph(st, instances)
	if err != nil {
		t.Fatal(err)
	}
	return &run{st: st, g: g, e: New(g, quietLog()), buf: streamCandles(st, cols)}
}

// pin pins the engine at col.
func (r *run) pin(col int64) feature.FeaturesView { return r.e.pin(at(r.buf, col)) }

// step steps the engine at col.
func (r *run) step(col int64) feature.FeaturesView { return r.e.Step(at(r.buf, col)) }

// mustView is ViewOf, failing the test on an error.
func mustView[T any](t *testing.T, v feature.FeaturesView, id string) frame.View[T] {
	t.Helper()
	out, err := feature.ViewOf[T](v, id)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// mustPairView is PairViewOf, failing the test on an error.
func mustPairView[T any](t *testing.T, v feature.FeaturesView, id string) frame.View[T] {
	t.Helper()
	out, err := feature.PairViewOf[T](v, id)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestEngineFrame covers one frame end to end on every stream: a dependent reads its dependency's
// result at the same column, consumers read both through ViewOf, and no read sees a later column.
func TestEngineFrame(t *testing.T) {
	all := [][2]int{stream(direct1h), stream(btc5m), stream(eth5m), stream(rolling1h)}
	r := newRun(t, 26, slices.Concat(
		on(last(), all...),
		over(diff(), "diff-last", map[string]string{"last": "last"}, all...),
		on(sign(), all...),
	))
	var v feature.FeaturesView
	for col := int64(0); col <= 24; col++ {
		v = r.step(col)
	}

	lastAt24 := mustView[float64](t, v, "last")
	diffAt24 := mustView[float64](t, v, "diff-last")
	signAt24 := mustView[int](t, v, "sign")
	bars := []int64{direct1h: 12, btc5m: 1, eth5m: 1, rolling1h: 12} // columns per bar
	for i := range all {
		if x, s, age := lastAt24.Latest(i); x != closeAt(i, 24) || s != frame.Fresh || age != 0 {
			t.Errorf("stream %d: last = %v %d %d, want %v Fresh 0", i, x, s, age, closeAt(i, 24))
		}
		want := closeAt(i, 24) - closeAt(i, 24-bars[i])
		if x, s, _ := diffAt24.Latest(i); x != want || s != frame.Fresh {
			t.Errorf("stream %d: diff = %v %d, want %v Fresh", i, x, s, want)
		}
		if x, s, _ := signAt24.Latest(i); x != 1 || s != frame.Fresh { // even columns rise
			t.Errorf("stream %d: sign = %v %d, want 1 Fresh", i, x, s)
		}
	}

	frame24 := v
	v = r.step(25)
	if x, _, _ := lastAt24.Latest(btc5m); x != closeAt(btc5m, 24) {
		t.Errorf("a view pinned at 24 read %v, a later column", x)
	}
	if x, _, _ := mustView[float64](t, frame24, "last").Latest(btc5m); x != closeAt(btc5m, 24) {
		t.Errorf("ViewOf at 24's frame read %v, a later column", x)
	}
	lastAt25 := mustView[float64](t, v, "last")
	if x, _, _ := lastAt25.Latest(btc5m); x != closeAt(btc5m, 25) {
		t.Errorf("last at 25 = %v, want %v", x, closeAt(btc5m, 25))
	}
	if x, s, age := lastAt25.Latest(direct1h); x != closeAt(direct1h, 24) || s != frame.Fresh || age != 1 {
		t.Errorf("a coarse stream between updates = %v %d %d, want its value at 24, Fresh, age 1", x, s, age)
	}
}

// TestEngineGap covers a dependency's skipped column as its dependents read it: Latest sees the Gap
// and Data skips it.
func TestEngineGap(t *testing.T) {
	lastDep := map[string]string{"last": "last"}
	r := newRun(t, 4, slices.Concat(
		on(last(), stream(btc5m)),
		on(sum(3), stream(eth5m)), // three bars readable
		over(seen(), "seen-last", lastDep, stream(btc5m)),
		over(diff(), "diff-last", lastDep, stream(btc5m)),
	))
	for col := int64(0); col < 3; col++ {
		r.step(col)
	}

	v := r.pin(3)
	r.g.columns["last"].skip(btc5m, 3, frame.Gap)
	r.g.columns["seen-last"].fire(btc5m, 3)
	r.g.columns["diff-last"].fire(btc5m, 3)

	if x, _, _ := mustView[int](t, v, "seen-last").Latest(btc5m); frame.State(x) != frame.Gap {
		t.Errorf("seen = %d, want Gap", x)
	}
	want := closeAt(btc5m, 2) - closeAt(btc5m, 1)
	if x, s, _ := mustView[float64](t, v, "diff-last").Latest(btc5m); x != want || s != frame.Fresh {
		t.Errorf("diff = %v %d, want %v Fresh, skipping the gap", x, s, want)
	}
	x, s, age := mustView[float64](t, v, "last").Latest(btc5m)
	if x != closeAt(btc5m, 2) || s != frame.Gap || age != 1 {
		t.Errorf("last = %v %d %d, want the value at 2, Gap, age 1", x, s, age)
	}
}

// TestEngineHistory covers result history stepping one bar like the candles beneath it, on a direct
// stream coarser than the grid and on a rolling one, with a Gap skipped.
func TestEngineHistory(t *testing.T) {
	r := newRun(t, 37, slices.Concat(
		on(last(), stream(direct1h), stream(rolling1h)),
		on(sum(3), stream(eth5m)), // three bars readable
	))
	for col := int64(0); col <= 36; col++ {
		if col == 24 {
			r.pin(col)
			r.g.columns["last"].skip(direct1h, col, frame.Gap)
			r.g.columns["last"].fire(rolling1h, col)
			continue
		}
		r.step(col)
	}

	view := mustView[float64](t, r.pin(36), "last")
	want := []float64{closeAt(direct1h, 36), closeAt(direct1h, 12)} // the gap at 24 skipped
	if got, _ := view.Data(direct1h, 3, nil); !slices.Equal(got, want) {
		t.Errorf("direct: Data = %v, want %v", got, want)
	}
	want = []float64{closeAt(rolling1h, 36), closeAt(rolling1h, 24), closeAt(rolling1h, 12)}
	if got, _ := view.Data(rolling1h, 3, nil); !slices.Equal(got, want) {
		t.Errorf("rolling: Data = %v, want %v", got, want)
	}
}

// TestEnginePairs covers pair results: one sorted pair table shared by every pair ID, a result per
// pair, read on both ends, stepping at the pair's sampling period with its coarser end's bar; the
// view lists the pair IDs and each stream's pairsOf.
func TestEnginePairs(t *testing.T) {
	coarse, fine := pair(direct1h, rolling1h), pair(eth5m, rolling1h)
	r := newRun(t, 25, slices.Concat(
		on(last(), stream(direct1h), stream(rolling1h)),
		on(sum(2), stream(btc5m)), // two bars readable
		on(spread(), fine, coarse),
		over(pdiff(), "pdiff-last", map[string]string{"last": "last"}, coarse),
	))
	var v feature.FeaturesView
	for col := int64(0); col <= 24; col++ {
		v = r.step(col)
	}

	if ids := v.StreamResults(); !slices.Equal(ids, []string{"last", "sum_2"}) {
		t.Errorf("stream results = %v, want [last sum_2], without the pairs'", ids)
	}
	c, ok := v.Pair(direct1h, rolling1h)
	if !ok || c != 0 {
		t.Errorf("Pair(direct, rolling) = %d %t, want 0 true", c, ok)
	}
	f, ok := v.Pair(eth5m, rolling1h)
	if !ok || f != 1 {
		t.Errorf("Pair(eth, rolling) = %d %t, want 1 true", f, ok)
	}
	if rev, ok := v.Pair(rolling1h, eth5m); !ok || rev != f {
		t.Errorf("Pair in the other order = %d %t, want %d true", rev, ok, f)
	}
	if _, ok := v.Pair(btc5m, eth5m); ok {
		t.Errorf("Pair of two streams no instance runs on: found")
	}
	if ids := v.PairResults(); !slices.Equal(ids, []string{"pdiff-last", "spread"}) {
		t.Errorf("pair results = %v, want [pdiff-last spread]", ids)
	}
	pairsOf := map[int][]feature.Pair{
		direct1h:  {{Stream: rolling1h, RingEntry: c}},
		btc5m:     nil,
		eth5m:     {{Stream: rolling1h, RingEntry: f}},
		rolling1h: {{Stream: direct1h, RingEntry: c}, {Stream: eth5m, RingEntry: f}},
	}
	for s, want := range pairsOf {
		if got := v.PairsOf(s); !slices.Equal(got, want) {
			t.Errorf("PairsOf(%d) = %v, want %v", s, got, want)
		}
	}

	spreadCol := r.g.columns["spread"].(*results[float64])
	want := []frame.Shape{
		{Slots: 2, Period: 12, Window: 1, Bars: 2},  // rolling 1h × direct 1h
		{Slots: 24, Period: 1, Window: 12, Bars: 2}, // rolling 1h × 5m
	}
	if !slices.Equal(spreadCol.shapes, want) {
		t.Errorf("shapes = %+v, want %+v", spreadCol.shapes, want)
	}

	pdiffCol := r.g.columns["pdiff-last"].(*results[float64])
	if pdiffCol.buf.Len() != 2 || pdiffCol.buf.Ring(c).Len() != 2 || pdiffCol.buf.Ring(f).Len() != 0 {
		t.Errorf("pdiff's rings do not follow the shared pair table")
	}

	gap := func(col int64, end int) float64 { return closeAt(end, col) - closeAt(rolling1h, col) }
	spreads := mustPairView[float64](t, v, "spread")
	if got, _ := spreads.Data(c, 2, nil); !slices.Equal(got, []float64{gap(24, direct1h), gap(12, direct1h)}) {
		t.Errorf("coarse pair: Data = %v, want %v", got, []float64{gap(24, direct1h), gap(12, direct1h)})
	}
	if got, _ := spreads.Data(f, 2, nil); !slices.Equal(got, []float64{gap(24, eth5m), gap(12, eth5m)}) {
		t.Errorf("fine pair: Data = %v, want %v", got, []float64{gap(24, eth5m), gap(12, eth5m)})
	}
	if x, s, _ := mustPairView[float64](t, v, "pdiff-last").Latest(c); x != gap(24, direct1h) || s != frame.Fresh {
		t.Errorf("pdiff = %v %d, want %v Fresh", x, s, gap(24, direct1h))
	}

	// Between its due columns the coarse pair carries; the fine one has moved on. Column 23 is read,
	// not stepped again: Step takes increasing columns.
	v = r.pin(23)
	spreads = mustPairView[float64](t, v, "spread")
	if x, _, age := spreads.Latest(c); x != gap(12, direct1h) || age != 11 {
		t.Errorf("coarse pair between updates = %v age %d, want its value at 12, age 11", x, age)
	}
	if x, _, age := spreads.Latest(f); x != gap(23, eth5m) || age != 0 {
		t.Errorf("fine pair = %v age %d, want its value at 23, age 0", x, age)
	}
}

// TestViewOf covers the consumers' view: the data view embedded, the errors of ViewOf and PairViewOf,
// and the untyped read, a value boxed as its feature's type.
func TestViewOf(t *testing.T) {
	r := newRun(t, 2, slices.Concat(
		on(last(), stream(btc5m)),
		on(sign(), stream(btc5m)),
		on(spread(), pair(btc5m, eth5m)),
	))
	v := r.step(1)

	if v.Col() != 1 || v.Boundary() != testStride {
		t.Errorf("frame = col %d, boundary %d", v.Col(), v.Boundary())
	}
	if c, s, _ := v.Latest(btc5m); c.Close != closeAt(btc5m, 1) || s != frame.Fresh {
		t.Errorf("candle = %+v %d, want the close at 1, Fresh", c, s)
	}

	for _, c := range []struct {
		err  error
		want string
	}{
		{viewErr[int](v, "last"), `feature: result "last" is not int`},
		{viewErr[float64](v, "sign"), `feature: result "sign" is not float64`},
		{viewErr[float64](v, "nope"), `feature: unknown stream result "nope"`},
		{viewErr[float64](v, "spread"), `feature: unknown stream result "spread"`},
		{pairViewErr[float64](v, "last"), `feature: unknown pair result "last"`},
	} {
		if c.err == nil || c.err.Error() != c.want {
			t.Errorf("err = %v, want %q", c.err, c.want)
		}
	}

	for id, want := range map[string]any{"last": closeAt(btc5m, 1), "sign": -1} {
		if x, s, age, ok := v.LatestAny(id, btc5m); x != want || s != frame.Fresh || age != 0 || !ok {
			t.Errorf("LatestAny(%q) = %v (%T) %d %d %t, want %v Fresh 0 true", id, x, x, s, age, ok, want)
		}
	}
	if x, s, age, ok := v.LatestAny("last", eth5m); x != any(0.0) || s != frame.Gap || age != -1 || !ok {
		t.Errorf("LatestAny where last does not run = %v %d %d %t, want 0 Gap -1 true", x, s, age, ok)
	}
	if _, _, _, ok := v.LatestAny("spread", btc5m); ok {
		t.Error("LatestAny read a pair result")
	}
}

func viewErr[T any](v feature.FeaturesView, id string) error {
	_, err := feature.ViewOf[T](v, id)
	return err
}

func pairViewErr[T any](v feature.FeaturesView, id string) error {
	_, err := feature.PairViewOf[T](v, id)
	return err
}

/*
TestEngineCopies covers the candle copies: pin refills only the streams updated at the frame, and a
node's Last(n) there reads what Data(s, n) does, on a direct stream coarser than the grid and on a
rolling one.
*/
func TestEngineCopies(t *testing.T) {
	coords := [][2]int{stream(direct1h), stream(rolling1h)}
	r := newRun(t, 37, slices.Concat(on(sum(3), coords...), on(last(), coords...)))

	sentinel := proto.Candle{Close: -1}
	for col := int64(0); col <= 36; col++ {
		for _, s := range []int{direct1h, rolling1h} {
			if h := r.g.history[s]; len(h) > 0 {
				h[0] = sentinel
			}
		}
		v := r.step(col)
		data := at(r.buf, col)

		for _, s := range []int{direct1h, rolling1h} {
			h := r.g.history[s]
			updated := col%ringShape(r.st, stream(s), 1).Period == 0
			if refilled := len(h) > 0 && h[0] != sentinel; refilled != updated {
				t.Fatalf("stream %d at %d: refilled %t, updated %t", s, col, refilled, updated)
			}
			if !updated {
				continue
			}

			candles, _ := data.Data(s, 3, nil)
			got, state, _ := mustView[float64](t, v, "sum_3").Latest(s)
			if len(candles) < 3 {
				if state != frame.Gap {
					t.Errorf("stream %d at %d: sum_3 %d with %d candles, want Gap", s, col, state, len(candles))
				}
				continue
			}
			want := candles[0].Close + candles[1].Close + candles[2].Close
			if got != want || state != frame.Fresh {
				t.Errorf("stream %d at %d: sum_3 = %v %d, want %v Fresh", s, col, got, state, want)
			}
		}
	}
}

/*
TestEngineAllocations checks a frame's hot path: Step, which pins, refills the candle copies and fires
every due node with candle reads from the copies and dependency reads into scratch, and consumer reads
through ViewOf, PairViewOf and StreamResults allocate nothing.
*/
func TestEngineAllocations(t *testing.T) {
	coords := [][2]int{stream(btc5m), stream(eth5m)}
	r := newRun(t, 120, slices.Concat(
		on(last(), coords...),
		on(sum(3), coords...),
		on(sign(), coords...),
		over(diff(), "diff-last", map[string]string{"last": "last"}, coords...),
		on(spread(), pair(btc5m, eth5m)),
	))
	col := int64(0)
	for ; col < 7; col++ {
		r.step(col)
	}

	dst := make([]float64, 0, 3)
	allocs := testing.AllocsPerRun(100, func() { // 101 runs, up to column 107
		v := r.step(col)
		col++
		view, _ := feature.ViewOf[float64](v, "last")
		view.Latest(btc5m)
		dst, _ = view.Data(btc5m, 3, dst)
		feature.PairViewOf[float64](v, "spread")
		v.Pair(btc5m, eth5m)
		v.StreamResults()
	})
	if allocs != 0 {
		t.Errorf("%v allocations per frame, want 0", allocs)
	}
}
