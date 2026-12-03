package features

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	featv2 "whatever/internal/domains/featuresv2"
	"whatever/internal/engine/data"
	"whatever/internal/engine/data/datatest"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
	reg "whatever/internal/registry"
)

/*
reference is a brute-force evaluation of one composed ID. At a coordinate updated at the frame — a
stream, or for a pair feature (pair) a pair whose ends both are — eval returns the result read there and
its state, the brute force's value, false where the result must be Gap, and whether the two values are
equal.
*/
type reference struct {
	id   string
	pair bool
	eval func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, at [2]int) (
		got any, state frame.State, want any, ok, equal bool)
}

// specOf builds a variant of typ from reg.FeatureTypes as a spec without a universe.
func specOf(t *testing.T, typ string, opts map[string]any) feature.Spec {
	t.Helper()
	f, err := reg.FeatureTypes.Create(typ, opts)
	if err != nil {
		t.Fatalf("%s %v: %v", typ, opts, err)
	}
	return feature.Spec{Type: typ, Feature: f}
}

// returnsReference evaluates returns_<p> from the stream's last p+1 closes.
func returnsReference(p int) reference {
	id := fmt.Sprintf("returns_%d", p)
	var closes []proto.Candle
	return reference{id, false, func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, at [2]int) (
		any, frame.State, any, bool, bool) {
		s := at[0]
		got, state, _ := mustView[featv2.Returns](t, fv, id).Latest(s)
		closes, _ = v.Data(s, p+1, closes)
		var want featv2.Returns
		ok := len(closes) == p+1 && closes[0].Close > 0 && closes[p].Close > 0
		if ok {
			r := closes[0].Close / closes[p].Close
			want = featv2.Returns{Simple: r - 1, Log: math.Log(r)}
		}
		return got, state, want, ok, got == want
	}}
}

/*
zscoreReference evaluates zscore_<p>-rsi_<q> from the rsi_<q> results the engine wrote, recorded by
column at each update of each stream of st: over the newest p Fresh among the bars a ring holds, one
bar (Period × Window) back per step, with the population deviation; within 1e-9.
*/
func zscoreReference(p, q int, st *proto.Streams, bars int) reference {
	id, rsiID := fmt.Sprintf("zscore_%d-rsi_%d", p, q), fmt.Sprintf("rsi_%d", q)
	written := make([]map[int64]float64, len(st.All)) // by stream: rsi's Fresh results by column
	xs := make([]float64, 0, p)
	return reference{id, false, func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, at [2]int) (
		any, frame.State, any, bool, bool) {
		s := at[0]
		if written[s] == nil {
			written[s] = make(map[int64]float64)
		}
		if x, state, age := mustView[float64](t, fv, rsiID).Latest(s); state == frame.Fresh && age == 0 {
			written[s][v.Col()] = x
		}

		step := st.All[s].Period * st.All[s].Window
		xs = xs[:0]
		for k := range int64(bars) {
			if x, ok := written[s][v.Col()-k*step]; ok && len(xs) < p {
				xs = append(xs, x)
			}
		}

		got, state, _ := mustView[float64](t, fv, id).Latest(s)
		want, ok := 0.0, len(xs) == p && slices.Min(xs) != slices.Max(xs)
		if ok {
			mean := 0.0
			for _, x := range xs {
				mean += x / float64(p)
			}
			variance := 0.0
			for _, x := range xs {
				variance += (x - mean) * (x - mean) / float64(p)
			}
			want = (xs[0] - mean) / math.Sqrt(variance)
		}
		return got, state, want, ok, math.Abs(got-want) <= 1e-9
	}}
}

/*
corrReference evaluates corr_<p>-<returnsID> from the returnsID results the engine wrote, recorded by
column at each update of a pair's ends: with the textbook one-pass formula, over the Log of the last p
bars from the pair's column, one bar (Period × Window) back per step, when both ends recorded all p and
neither's are all equal; within 1e-9.
*/
func corrReference(p int, returnsID string, st *proto.Streams) reference {
	id := fmt.Sprintf("corr_%d-%s", p, returnsID)
	written := make([]map[int64]float64, len(st.All)) // by stream: returns' Fresh Log by column
	xs, ys := make([]float64, 0, p), make([]float64, 0, p)
	return reference{id, true, func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, at [2]int) (
		any, frame.State, any, bool, bool) {
		for _, s := range at {
			if written[s] == nil {
				written[s] = make(map[int64]float64)
			}
			if r, state, age := mustView[featv2.Returns](t, fv, returnsID).Latest(s); state == frame.Fresh && age == 0 {
				written[s][v.Col()] = r.Log
			}
		}

		step := st.All[at[0]].Period * st.All[at[0]].Window
		xs, ys = xs[:0], ys[:0]
		for k := range int64(p) {
			x, okx := written[at[0]][v.Col()-k*step]
			y, oky := written[at[1]][v.Col()-k*step]
			if !okx || !oky {
				break
			}
			xs, ys = append(xs, x), append(ys, y)
		}

		i, _ := fv.Pair(at[0], at[1])
		got, state, _ := mustPairView[float64](t, fv, id).Latest(i)
		want := 0.0
		ok := len(xs) == p && slices.Min(xs) != slices.Max(xs) && slices.Min(ys) != slices.Max(ys)
		if ok {
			n := float64(p)
			var sx, sy, sxx, syy, sxy float64
			for k := range xs {
				sx, sy = sx+xs[k], sy+ys[k]
				sxx, syy, sxy = sxx+xs[k]*xs[k], syy+ys[k]*ys[k], sxy+xs[k]*ys[k]
			}
			want = (n*sxy - sx*sy) / math.Sqrt((n*sxx-sx*sx)*(n*syy-sy*sy))
		}
		return got, state, want, ok, math.Abs(got-want) <= 1e-9
	}}
}

/*
TestFeaturesReference runs the feature types without an original through Expand, New and Step over a
random four-month sample of the BTCUSDT and ETHUSDT reference dataset, each 5m deriving 1h beside a
direct 1h, with corr on every pair of streams of one bar length. It checks each result at every frame
and coordinate updated there, a stream or a pair whose ends both are, against its brute-force
evaluation. Every result is checked on at least one value and one absence on every coordinate. Skipped
without data/BTCUSDT or data/ETHUSDT.
*/
func TestFeaturesReference(t *testing.T) {
	sample := datatest.ReferenceOf(t, []string{"BTCUSDT", "ETHUSDT"}, proto.Timeframe5m, proto.Timeframe1h)

	hourly := proto.NewTimeframeDerivationSet(proto.Timeframe1h)
	subs := []proto.Subscription{
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe5m, Provider: "btc_5m", Derive: hourly},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe5m, Provider: "eth_5m", Derive: hourly},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe1h, Provider: "eth_1h"},
	}
	st := proto.NewStreams(subs)

	// every pair of one bar length: the two 5m streams, and the six of the four 1h-bar streams
	u := proto.Universe{Streams: st}
	bar := func(s int) int64 { return st.All[s].Period * st.All[s].Window }
	for a := range st.All {
		u.Index = append(u.Index, a)
		for b := a + 1; b < len(st.All); b++ {
			if bar(a) == bar(b) {
				u.Pairs = append(u.Pairs, [2]int{a, b})
			}
		}
	}
	if errs := u.Validate(); len(errs) > 0 || len(u.Pairs) != 7 {
		t.Fatalf("universe pairs %v, errors %v; want 7 pairs", u.Pairs, errs)
	}

	specs := []feature.Spec{
		specOf(t, featv2.ReturnsID, period(1)),
		specOf(t, featv2.ReturnsID, period(12)),
		specOf(t, featv2.RSIID, period(14)),
		specOf(t, featv2.RSIID, period(3)),
		specOf(t, featv2.ZScoreID, period(50)),
		specOf(t, featv2.ZScoreID, period(5)),
	}
	for _, p := range []int{20, 100} {
		s := specOf(t, featv2.CorrID, map[string]any{"period": p, "_universe": u}) // as the composition root does
		s.Universe = "same_bars"
		specs = append(specs, s)
	}

	g, err := Expand(st, map[string]proto.Universe{"same_bars": u}, specs)
	if err != nil {
		t.Fatal(err)
	}
	e := New(g, quietLog())

	refs := []reference{returnsReference(1), returnsReference(12)}
	for _, p := range []int{50, 5} {
		for _, q := range []int{14, 3} {
			refs = append(refs, zscoreReference(p, q, st, g.Lookback()))
		}
	}
	for _, p := range []int{20, 100} {
		for _, returnsID := range []string{"returns_1", "returns_12"} {
			refs = append(refs, corrReference(p, returnsID, st))
		}
	}

	streams := make([][2]int, len(st.All))
	for s := range streams {
		streams[s] = [2]int{s, -1}
	}
	coords := func(r reference) [][2]int {
		if r.pair {
			return u.Pairs
		}
		return streams
	}
	name := func(at [2]int) string {
		if at[1] < 0 {
			return st.All[at[0]].Sub.ID()
		}
		return st.All[at[0]].Sub.ID() + " / " + st.All[at[1]].Sub.ID()
	}

	provs := make(map[proto.Subscription]proto.DataProvider, len(subs))
	for _, s := range subs {
		provs[s] = sample.Provider(t, s)
	}
	dp, err := data.New(st, provs, g.Lookback(), quietLog())
	if err != nil {
		t.Fatal(err)
	}
	if err := dp.Start(); err != nil {
		t.Fatal(err)
	}
	defer dp.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	type key struct {
		id string
		at [2]int
	}
	seen := make(map[key]*[2]int)
	fresh := make([]bool, len(st.All)) // by stream: updated at the frame
	frames := 0
	for {
		v, err := dp.Next(ctx)
		if errors.Is(err, data.ErrDone) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}

		fv := e.Step(v)
		for s := range fresh {
			_, state, age := v.Latest(s)
			fresh[s] = state == frame.Fresh && age == 0
		}
		for _, r := range refs {
			for _, at := range coords(r) {
				if !fresh[at[0]] || at[1] >= 0 && !fresh[at[1]] {
					continue
				}
				got, state, want, ok, equal := r.eval(t, v, fv, at)
				switch {
				case ok && (state != frame.Fresh || !equal):
					t.Fatalf("%s %s %s: got %v (state %d), want %v",
						time.UnixMilli(v.Boundary()).UTC(), name(at), r.id, got, state, want)
				case !ok && state != frame.Gap:
					t.Fatalf("%s %s %s: got %v (state %d), want absent",
						time.UnixMilli(v.Boundary()).UTC(), name(at), r.id, got, state)
				}

				k := key{r.id, at}
				if seen[k] == nil {
					seen[k] = new([2]int)
				}
				if ok {
					seen[k][0]++
				} else {
					seen[k][1]++
				}
			}
		}
		frames++
	}

	for _, r := range refs {
		for _, at := range coords(r) {
			if n := seen[key{r.id, at}]; n == nil || n[0] == 0 || n[1] == 0 {
				t.Errorf("%s on %s: checked on %v values and absences, want both", r.id, name(at), n)
			}
		}
	}
	t.Logf("%d frames, %d results on %d streams and %d pairs", frames, len(refs), len(st.All), len(u.Pairs))
}
