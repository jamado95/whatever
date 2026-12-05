package feature

import (
	"math/rand/v2"
	"slices"
	"testing"

	proto "whatever/internal/protocol"
	"whatever/internal/protocol/frame"
)

// val is the test value of stream i at col: its close, and its result.
func val(i int, col int64) float64 { return float64(10*i) + float64(col) }

func closeOf(c proto.Candle) float64 { return c.Close }

func self(x float64) float64 { return x }

// buffers returns a candle buffer and a float64 result buffer over three streams, Fresh at columns 0
// to 3.
func buffers() (*frame.Buffer[proto.Candle], *frame.Buffer[float64]) {
	shapes := slices.Repeat([]frame.Shape{{Slots: 8, Period: 1, Window: 1, Bars: 8}}, 3)
	candles, results := frame.NewBuffer[proto.Candle](shapes), frame.NewBuffer[float64](shapes)
	for i := range shapes {
		for col := int64(0); col <= 3; col++ {
			candles.Ring(i).Put(col, proto.Candle{Close: val(i, col)}, frame.Fresh)
			results.Ring(i).Put(col, val(i, col), frame.Fresh)
		}
	}
	return candles, results
}

// reads fails unless in reads stream i at col: its latest value Fresh there, and its history from
// col down to 0.
func reads[T any](t *testing.T, name string, in Input[T], value func(T) float64, i int, col int64) {
	t.Helper()
	if x, s, age := in.Latest(); value(x) != val(i, col) || s != frame.Fresh || age != 0 {
		t.Errorf("%s at %d: Latest = %v %d %d, want %v Fresh 0", name, col, value(x), s, age, val(i, col))
	}
	var got, want []float64
	xs, walked := in.Data(10, nil)
	for _, x := range xs {
		got = append(got, value(x))
	}
	for c := col; c >= 0; c-- {
		want = append(want, val(i, c))
	}
	if !slices.Equal(got, want) || walked != len(want) {
		t.Errorf("%s at %d: Data = %v in %d bars, want %v in %d", name, col, got, walked, want, len(want))
	}
}

// lasts fails unless in.Last reads stream i's candle copy at col: its first n candles, newest first,
// and nothing for n of zero.
func lasts(t *testing.T, name string, in Input[proto.Candle], i int, col int64) {
	t.Helper()
	for _, n := range []int{2, 10} {
		var got, want []float64
		for _, c := range in.Last(n) {
			got = append(got, c.Close)
		}
		for c := col; c >= 0 && len(want) < n; c-- {
			want = append(want, val(i, c))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s at %d: Last(%d) = %v, want %v", name, col, n, got, want)
		}
	}
	if got := in.Last(0); got != nil {
		t.Errorf("%s at %d: Last(0) = %v, want nil", name, col, got)
	}
}

/*
TestBindInputs covers the inputs a binder hands out: taken before any frame exists, each reads its
own ring at the frame its view is pinned at, following the view as the engine re-pins it; candle
inputs also read their stream's copy as the engine refills it, and dependency inputs have none.
*/
func TestBindInputs(t *testing.T) {
	candles, results := buffers()
	var cv frame.View[proto.Candle]
	var rv frame.View[float64]
	deps := map[string]any{"rsi": &Cell[float64]{View: &rv}}
	history := make([][]proto.Candle, 3)

	single := NewBinder([2]int{1, -1}, &cv, history, deps)
	c := Candles(single)
	d := Dep[float64](single, "rsi")

	pair := NewBinder([2]int{0, 2}, &cv, history, deps)
	ca, cb := PairCandles(pair)
	da, db := PairDep[float64](pair, "rsi")

	for _, b := range []*Binder{single, pair} {
		if err := b.Err(); err != nil {
			t.Fatalf("Err = %v, want nil", err)
		}
	}

	for _, col := range []int64{2, 3} {
		cv = frame.NewView(col, 300_000, frame.Current, true, candles)
		rv = frame.Pin(cv, results)
		for i := range history { // the engine's refill
			history[i], _ = cv.Data(i, 10, history[i])
		}
		reads(t, "Candles", c, closeOf, 1, col)
		reads(t, "Dep", d, self, 1, col)
		reads(t, "PairCandles first", ca, closeOf, 0, col)
		reads(t, "PairCandles second", cb, closeOf, 2, col)
		reads(t, "PairDep first", da, self, 0, col)
		reads(t, "PairDep second", db, self, 2, col)
		lasts(t, "Candles", c, 1, col)
		lasts(t, "PairCandles first", ca, 0, col)
		lasts(t, "PairCandles second", cb, 2, col)
		if d.Last(10) != nil || da.Last(10) != nil || db.Last(10) != nil {
			t.Errorf("at %d: Last on a dependency input is not nil", col)
		}
	}
}

/*
TestPairDataBars covers what a pair feature reading history relies on: with a gap on one end, the two
reads return as many values, and only the bars walked tell that they do not line up.
*/
func TestPairDataBars(t *testing.T) {
	candles, results := buffers()
	for col := int64(4); col <= 6; col++ {
		results.Ring(0).Put(col, val(0, col), frame.Fresh)
		state := frame.Fresh
		if col == 5 {
			state = frame.Gap
		}
		results.Ring(2).Put(col, val(2, col), state)
	}
	cv := frame.NewView(6, 300_000, frame.Current, true, candles)
	rv := frame.Pin(cv, results)
	deps := map[string]any{"rsi": &Cell[float64]{View: &rv}}
	a, b := PairDep[float64](NewBinder([2]int{0, 2}, &cv, nil, deps), "rsi")

	xa, na := a.Data(3, nil)
	xb, nb := b.Data(3, nil)
	if want := []float64{val(0, 6), val(0, 5), val(0, 4)}; !slices.Equal(xa, want) || na != 3 {
		t.Errorf("first end: Data = %v in %d bars, want %v in 3", xa, na, want)
	}
	if want := []float64{val(2, 6), val(2, 4), val(2, 3)}; !slices.Equal(xb, want) || nb != 4 {
		t.Errorf("second end: Data = %v in %d bars, want %v in 4", xb, nb, want)
	}
}

/*
TestInputCopy checks a dependency input reading the engine's copy against frame.Ring.Data, over random
rings — direct and rolling; Fresh, Gap and missing updates; an end; writes wrapping past the slots —
with a copy of random depth refilled at each written column as the engine refills it. Every read equals
the ring's, in values and bars walked. It is the copy's exactly when no bar of the copy was skipped and
n is within its depth, and is in dst otherwise.
*/
func TestInputCopy(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	reads := [2]int{} // by whether the copy was read; empty reads not counted
	for trial := range 300 {
		period, window := int64(1+rng.IntN(3)), int64(1)
		if rng.IntN(2) == 0 {
			period, window = 1, int64(2+rng.IntN(3)) // rolling
		}
		bars := int64(2 + rng.IntN(12))
		sh := frame.Shape{Slots: bars * window, Period: period, Window: window, Bars: bars}
		buf := frame.NewBuffer[float64]([]frame.Shape{sh})
		ring := buf.Ring(0)
		first := period * int64(rng.IntN(3))
		ring.Start(first)

		var rv frame.View[float64]
		depth := 1 + rng.IntN(int(bars)+2) // beyond the ring's bars at times
		cell := &Cell[float64]{View: &rv, Copies: []Copy[float64]{{Vals: make([]float64, 0, depth)}}}
		in := Dep[float64](NewBinder([2]int{0, -1}, nil, nil, map[string]any{"rsi": cell}), "rsi")
		cp := &cell.Copies[0]

		end := first + period*int64(rng.IntN(int(3*bars*window)))
		for col := first; col <= end; col += period {
			state := frame.Fresh
			switch r := rng.IntN(10); {
			case col == end && rng.IntN(3) == 0:
				state = frame.Ended
			case r < 2:
				state = frame.Gap
			case r < 3:
				continue // no update: its slot holds an older column
			}
			ring.Put(col, float64(col), state)
			rv = frame.NewView(col, 300_000, frame.Current, true, buf)
			cp.Vals, cp.Walked = ring.Data(col, depth, cp.Vals) // the engine's refill

			for n := 0; n <= depth+1; n++ {
				got, walked := in.Data(n, make([]float64, 0, n))
				want, wantWalked := ring.Data(col, n, nil)
				if !slices.Equal(got, want) || walked != wantWalked {
					t.Fatalf("trial %d, col %d, depth %d: Data(%d) = %v in %d bars, want %v in %d",
						trial, col, depth, n, got, walked, want, wantWalked)
				}
				if len(got) == 0 {
					continue
				}
				fromCopy := &got[0] == &cp.Vals[:1][0]
				if want := cp.Walked == len(cp.Vals) && n <= depth; fromCopy != want {
					t.Fatalf("trial %d, col %d, depth %d: Data(%d) read the copy: %v, want %v",
						trial, col, depth, n, fromCopy, want)
				}
				if fromCopy {
					reads[1]++
				} else {
					reads[0]++
				}
			}
		}
	}
	if reads[0] == 0 || reads[1] == 0 {
		t.Errorf("reads from the ring and the copy: %v, want both", reads)
	}
}

/*
TestInputCopyEnds covers which copy an input reads: a pair node's ends each read their own stream's, a
stream whose copy has no depth reads the ring, and so does a dependency without copies.
*/
func TestInputCopyEnds(t *testing.T) {
	candles, results := buffers()
	cv := frame.NewView(3, 300_000, frame.Current, true, candles)
	rv := frame.Pin(cv, results)
	copies := make([]Copy[float64], 3) // stream 1 has no depth
	for _, s := range []int{0, 2} {
		copies[s].Vals, copies[s].Walked = rv.Data(s, 3, make([]float64, 0, 3))
	}
	withCopies := map[string]any{"rsi": &Cell[float64]{View: &rv, Copies: copies}}
	without := map[string]any{"rsi": &Cell[float64]{View: &rv}}

	a, b := PairDep[float64](NewBinder([2]int{0, 2}, &cv, nil, withCopies), "rsi")
	for _, c := range []struct {
		name string
		in   Input[float64]
		s    int
		copy *Copy[float64] // nil when read from the ring
	}{
		{"first end", a, 0, &copies[0]},
		{"second end", b, 2, &copies[2]},
		{"a stream without depth", Dep[float64](NewBinder([2]int{1, -1}, &cv, nil, withCopies), "rsi"), 1, nil},
		{"no copies", Dep[float64](NewBinder([2]int{0, -1}, &cv, nil, without), "rsi"), 0, nil},
	} {
		dst := make([]float64, 0, 3)
		got, walked := c.in.Data(3, dst)
		want := []float64{val(c.s, 3), val(c.s, 2), val(c.s, 1)}
		if !slices.Equal(got, want) || walked != 3 {
			t.Errorf("%s: Data = %v in %d bars, want %v in 3", c.name, got, walked, want)
			continue
		}
		if c.copy != nil && &got[0] != &c.copy.Vals[0] {
			t.Errorf("%s: read stream %d's copy", c.name, c.s)
		}
		if c.copy == nil && &got[0] != &dst[:1][0] {
			t.Errorf("%s: did not read the ring into dst", c.name)
		}
	}
}

// TestBindErrors covers what a binder records: the wrong arity's function, an undeclared dependency,
// a dependency read as the wrong value type, and a dependency not held in a Cell.
func TestBindErrors(t *testing.T) {
	var cv frame.View[proto.Candle]
	var rv frame.View[float64]
	deps := map[string]any{"rsi": &Cell[float64]{View: &rv}}
	single, pair := [2]int{1, -1}, [2]int{0, 2}

	for _, c := range []struct {
		name string
		at   [2]int
		bind func(b *Binder)
		want string
	}{
		{"Candles on a pair node", pair,
			func(b *Binder) { Candles(b) },
			"feature: Candles on a pair node"},
		{"Dep on a pair node", pair,
			func(b *Binder) { Dep[float64](b, "rsi") },
			`feature: Dep "rsi" on a pair node`},
		{"PairCandles on a single-stream node", single,
			func(b *Binder) { PairCandles(b) },
			"feature: PairCandles on a single-stream node"},
		{"PairDep on a single-stream node", single,
			func(b *Binder) { PairDep[float64](b, "rsi") },
			`feature: PairDep "rsi" on a single-stream node`},
		{"an undeclared dependency", single,
			func(b *Binder) { Dep[float64](b, "ema") },
			`feature: no dependency of type "ema"`},
		{"an undeclared pair dependency", pair,
			func(b *Binder) { PairDep[float64](b, "ema") },
			`feature: no dependency of type "ema"`},
		{"a dependency read as the wrong type", single,
			func(b *Binder) { Dep[int](b, "rsi") },
			`feature: dependency "rsi" is not int`},
		{"a pair dependency read as the wrong type", pair,
			func(b *Binder) { PairDep[int](b, "rsi") },
			`feature: dependency "rsi" is not int`},
		{"the first error is kept", single,
			func(b *Binder) {
				Dep[float64](b, "ema")
				PairCandles(b)
				Dep[int](b, "rsi")
			},
			`feature: no dependency of type "ema"`},
		{"an arity error comes before the dependency's", pair,
			func(b *Binder) { Dep[float64](b, "ema") },
			`feature: Dep "ema" on a pair node`},
	} {
		b := NewBinder(c.at, &cv, nil, deps)
		c.bind(b)
		if err := b.Err(); err == nil || err.Error() != c.want {
			t.Errorf("%s: Err = %v, want %q", c.name, err, c.want)
		}
	}

	b := NewBinder(single, &cv, nil, map[string]any{"rsi": &rv})
	Dep[float64](b, "rsi")
	if err, want := b.Err(), `feature: dependency "rsi" is not float64`; err == nil || err.Error() != want {
		t.Errorf("a view instead of a cell: Err = %v, want %q", err, want)
	}
}

// TestValidate covers the checks on one variant: an empty ID, a '-' in it, and an empty or repeated
// dependency type; a valid variant passes, with and without Deps.
func TestValidate(t *testing.T) {
	for _, c := range []struct {
		name string
		f    Feature
		want string // "" when valid
	}{
		{"valid, without Deps", Feature{ID: "rsi_14"}, ""},
		{"valid, with Deps", Feature{ID: "zscore_50", Deps: []string{"rsi", "vwap"}}, ""},
		{"an empty ID", Feature{}, "feature: empty ID"},
		{"a '-' in the ID", Feature{ID: "x-1"}, `feature: ID "x-1" contains '-'`},
		{"an empty dependency type", Feature{ID: "x_1", Deps: []string{"rsi", ""}},
			"feature: x_1: empty dependency type"},
		{"a dependency type twice", Feature{ID: "x_1", Deps: []string{"rsi", "vwap", "rsi"}},
			`feature: x_1: dependency type "rsi" listed twice`},
	} {
		err := c.f.Validate()
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: %v", c.name, err)
		case c.want != "" && (err == nil || err.Error() != c.want):
			t.Errorf("%s: Validate = %v, want %q", c.name, err, c.want)
		}
	}
}

// TestInputAllocations checks the hot path: with dst capacity, input reads allocate nothing, nor do
// reads of a candle copy or of a dependency's copy.
func TestInputAllocations(t *testing.T) {
	candles, results := buffers()
	cv := frame.NewView(3, 300_000, frame.Current, true, candles)
	rv := frame.Pin(cv, results)
	copied, _ := cv.Data(1, 4, nil)
	history := [][]proto.Candle{nil, copied, nil}
	b := NewBinder([2]int{1, -1}, &cv, history, map[string]any{"rsi": &Cell[float64]{View: &rv}})
	c := Candles(b)
	d := Dep[float64](b, "rsi")

	copies := make([]Copy[float64], 3)
	copies[1].Vals, copies[1].Walked = rv.Data(1, 4, make([]float64, 0, 4))
	cb := NewBinder([2]int{1, -1}, &cv, nil, map[string]any{"rsi": &Cell[float64]{View: &rv, Copies: copies}})
	cd := Dep[float64](cb, "rsi")

	cdst := make([]proto.Candle, 0, 4)
	ddst := make([]float64, 0, 4)
	allocs := testing.AllocsPerRun(100, func() {
		cdst, _ = c.Data(4, cdst)
		c.Last(4)
		c.Latest()
		ddst, _ = d.Data(4, ddst)
		d.Latest()
		cd.Data(4, nil)
	})
	if allocs != 0 {
		t.Errorf("%v allocations per read, want 0", allocs)
	}
}
