package feature

import (
	"slices"
	"testing"

	"whatever/internal/protocol/frame"
)

/*
TestFeaturesView covers the consumer reads: ViewOf pins a stream result at its view's frame, so views
sharing one index each read their own, and PairViewOf a pair result; each rejects the other's IDs, an
unknown ID and another value type. LatestAny reads a stream result without its type, and Pair finds a
pair in either order. Only LatestAny may allocate.
*/
func TestFeaturesView(t *testing.T) {
	candles, results := buffers()
	pairBuf := frame.NewBuffer[float64]([]frame.Shape{{Slots: 8, Period: 1, Window: 1, Bars: 8}})
	pairBuf.Ring(0).Put(3, 42, frame.Fresh)
	cv := frame.NewView(3, 300_000, frame.Current, true, candles)
	index := &Results{
		Streams: map[string]any{"x": results},
		Pairs:   map[string]any{"p": pairBuf},
		Table:   map[[2]int]int{{0, 2}: 0},
		IDs:     []string{"x"},
	}
	fv := NewFeaturesView(cv, index)

	if fv.Col() != 3 {
		t.Errorf("col = %d, want the data view's 3", fv.Col())
	}
	got, err := ViewOf[float64](fv, "x")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if v, s, _ := got.Latest(i); v != val(i, 3) || s != frame.Fresh {
			t.Errorf("stream %d latest = %v %d, want %v Fresh", i, v, s, val(i, 3))
		}
		d, walked := got.Data(i, 4, nil)
		if want, bars := frame.Pin(cv, results).Data(i, 4, nil); !slices.Equal(d, want) || walked != bars {
			t.Errorf("stream %d data = %v in %d bars, want %v in %d", i, d, walked, want, bars)
		}
	}

	earlier := NewFeaturesView(frame.NewView(2, 300_000, frame.Current, true, candles), index)
	if got, _ := ViewOf[float64](earlier, "x"); got.Col() != 2 {
		t.Errorf("an earlier frame's col = %d, want 2", got.Col())
	}
	if got, _ := ViewOf[float64](fv, "x"); got.Col() != 3 {
		t.Errorf("col = %d after an earlier frame's read, want 3", got.Col())
	}

	pv, err := PairViewOf[float64](fv, "p")
	if err != nil {
		t.Fatal(err)
	}
	if v, s, _ := pv.Latest(0); v != 42 || s != frame.Fresh {
		t.Errorf("pair latest = %v %d, want 42 Fresh", v, s)
	}

	for _, c := range []struct {
		err  error
		want string
	}{
		{viewErr[int](fv, "x"), `feature: result "x" is not int`},
		{viewErr[float64](fv, "y"), `feature: unknown stream result "y"`},
		{viewErr[float64](fv, "p"), `feature: unknown stream result "p"`},
		{pairViewErr[int](fv, "p"), `feature: result "p" is not int`},
		{pairViewErr[float64](fv, "y"), `feature: unknown pair result "y"`},
		{pairViewErr[float64](fv, "x"), `feature: unknown pair result "x"`},
	} {
		if c.err == nil || c.err.Error() != c.want {
			t.Errorf("err = %v, want %q", c.err, c.want)
		}
	}

	if ids := fv.StreamResults(); !slices.Equal(ids, []string{"x"}) {
		t.Errorf("stream results = %v, want [x]", ids)
	}
	for i := range 3 {
		if v, s, age, ok := fv.LatestAny("x", i); v != any(val(i, 3)) || s != frame.Fresh || age != 0 || !ok {
			t.Errorf("stream %d LatestAny = %v %d %d %t, want %v Fresh 0 true", i, v, s, age, ok, val(i, 3))
		}
	}
	if v, _, _, _ := earlier.LatestAny("x", 1); v != any(val(1, 2)) {
		t.Errorf("an earlier frame's LatestAny = %v, want %v", v, val(1, 2))
	}
	for _, id := range []string{"p", "y"} {
		if v, s, age, ok := fv.LatestAny(id, 0); v != nil || s != frame.Gap || age != -1 || ok {
			t.Errorf("LatestAny(%q) = %v %d %d %t, want nil Gap -1 false", id, v, s, age, ok)
		}
	}

	for _, p := range [][2]int{{0, 2}, {2, 0}} {
		if i, ok := fv.Pair(p[0], p[1]); !ok || i != 0 {
			t.Errorf("Pair%v = %d, %v; want 0, true", p, i, ok)
		}
	}
	if _, ok := fv.Pair(0, 1); ok {
		t.Error("Pair(0, 1) found, want none")
	}

	allocs := testing.AllocsPerRun(100, func() {
		ViewOf[float64](fv, "x")
		PairViewOf[float64](fv, "p")
		fv.Pair(2, 0)
		fv.StreamResults()
	})
	if allocs != 0 {
		t.Errorf("%v allocations per read, want 0", allocs)
	}
}

func viewErr[T any](v FeaturesView, id string) error {
	_, err := ViewOf[T](v, id)
	return err
}

func pairViewErr[T any](v FeaturesView, id string) error {
	_, err := PairViewOf[T](v, id)
	return err
}
