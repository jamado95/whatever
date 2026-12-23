package features

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	feat "whatever/internal/domains/features"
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

// specOf builds a variant of typ from reg.Features as a spec without a universe.
func specOf(t *testing.T, typ string, opts map[string]any) feature.Spec {
	t.Helper()
	f, err := reg.Features.Create(typ, opts)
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
		got, state, _ := mustView[feat.Returns](t, fv, id).Latest(s)
		closes, _ = v.Data(s, p+1, closes)
		var want feat.Returns
		ok := len(closes) == p+1 && closes[0].Close > 0 && closes[p].Close > 0
		if ok {
			r := closes[0].Close / closes[p].Close
			want = feat.Returns{Simple: r - 1, Log: math.Log(r)}
		}
		return got, state, want, ok, got == want
	}}
}

/*
candleReference evaluates id, a result over its stream's last n candles, from the candles the view holds:
absent with fewer than least, otherwise f's value; compared exactly.
*/
func candleReference[T comparable](id string, n, least int, f func(candles []proto.Candle) (T, bool)) reference {
	var candles []proto.Candle
	return reference{id, false, func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, at [2]int) (
		any, frame.State, any, bool, bool) {
		got, state, _ := mustView[T](t, fv, id).Latest(at[0])
		candles, _ = v.Data(at[0], n, candles)
		var want T
		ok := len(candles) >= least
		if ok {
			want, ok = f(candles)
		}
		return got, state, want, ok, got == want
	}}
}

// smaReference evaluates f, sma_<p>: the mean of the last p closes.
func smaReference(f feature.Feature, p int) reference {
	return candleReference(f.ID, p, p, func(c []proto.Candle) (float64, bool) {
		sum := 0.0
		for _, x := range c {
			sum += x.Close
		}
		return sum / float64(p), true
	})
}

/*
emaReference evaluates f, ema_<p>_s<smoothing>: seeded with the SMA of the oldest p of the last 2p
closes, or of those there are, then stepped to the newest with multiplier smoothing / (p + 1).
*/
func emaReference(f feature.Feature, p int, smoothing float64) reference {
	return candleReference(f.ID, 2*p, p, func(c []proto.Candle) (float64, bool) {
		k := smoothing / float64(p+1)
		oldest := len(c) - 1
		sum := 0.0
		for i := oldest; i > oldest-p; i-- {
			sum += c[i].Close
		}
		ema := sum / float64(p)
		for i := oldest - p; i >= 0; i-- {
			ema = c[i].Close*k + ema*(1-k)
		}
		return ema, true
	})
}

// rsiReference evaluates f, rsi_<p>: from simple averages of the last p changes' gains and losses.
func rsiReference(f feature.Feature, p int) reference {
	return candleReference(f.ID, p+1, p+1, func(c []proto.Candle) (float64, bool) {
		var gains, losses float64
		for i := range p {
			if d := c[i].Close - c[i+1].Close; d > 0 {
				gains += d
			} else {
				losses -= d
			}
		}
		if losses == 0 {
			return 100, true
		}
		rs := (gains / float64(p)) / (losses / float64(p))
		return 100 - 100/(1+rs), true
	})
}

// vwapReference evaluates f, vwap_<p>: the last p typical prices weighted by volume; absent at none.
func vwapReference(f feature.Feature, p int) reference {
	return candleReference(f.ID, p, p, func(c []proto.Candle) (float64, bool) {
		var pv, volume float64
		for _, x := range c {
			pv += (x.High + x.Low + x.Close) / 3 * x.Volume
			volume += x.Volume
		}
		if volume == 0 {
			return 0, false
		}
		return pv / volume, true
	})
}

// engulfingReference evaluates f, engulfing_candle: a body strictly engulfing the opposite one before it.
func engulfingReference(f feature.Feature) reference {
	return candleReference(f.ID, 2, 2, func(c []proto.Candle) (int, bool) {
		curr, prev := c[0], c[1]
		up, wasUp := curr.Close > curr.Open, prev.Close > prev.Open
		switch {
		case up && !wasUp && curr.Open < prev.Close && curr.Close > prev.Open:
			return feat.DirectionalMarkerUp, true
		case !up && wasUp && curr.Open > prev.Close && curr.Close < prev.Open:
			return feat.DirectionalMarkerDown, true
		}
		return feat.DirectionalMarkerNoop, true
	})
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
			if r, state, age := mustView[feat.Returns](t, fv, returnsID).Latest(s); state == frame.Fresh && age == 0 {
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
TestFeaturesReference runs every feature type through Expand, New and Step over a random four-month
sample of the BTCUSDT and ETHUSDT reference dataset, each 5m deriving 1h and 1d beside a direct 1h and
1d, with corr on every pair of streams of one bar length below a day; sma_100 reads 100 bars of a
rolling 1d through the feature engine's candle copies. It checks each result at every frame and
coordinate updated there, a stream or a pair whose ends both are, against its brute-force evaluation.
Every result is checked on at least one value and one absence on every coordinate. Skipped without
data/binance/BTCUSDT or data/binance/ETHUSDT.
*/
func TestFeaturesReference(t *testing.T) {
	sample := datatest.ReferenceOf(t, []string{"BTCUSDT", "ETHUSDT"},
		proto.Timeframe5m, proto.Timeframe1h, proto.Timeframe1d)

	derived := map[proto.Timeframe]proto.TimeframeDerivationSet{
		proto.Timeframe5m: proto.NewTimeframeDerivationSet(proto.Timeframe1h, proto.Timeframe1d)}
	st := proto.NewStreams([]proto.Stream{
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe5m, Provider: "btc_5m"},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1d, Provider: "btc_1d"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe5m, Provider: "eth_5m"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe1h, Provider: "eth_1h"},
		{Symbol: "ETHUSDT", Timeframe: proto.Timeframe1d, Provider: "eth_1d"},
	}, map[string]map[proto.Timeframe]proto.TimeframeDerivationSet{"btc_5m": derived, "eth_5m": derived})

	// every pair of one bar length below a day: the two 5m streams, and the six of the four 1h-bar streams
	u := proto.Universe{Streams: st}
	bar := func(s int) int64 { return st.All[s].Period * st.All[s].Window }
	day := (24 * time.Hour).Milliseconds() / st.Stride
	for a := range st.All {
		if bar(a) >= day {
			continue
		}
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

	var specs []feature.Spec
	add := func(typ string, opts map[string]any) feature.Feature {
		s := specOf(t, typ, opts)
		specs = append(specs, s)
		return s.Feature
	}
	var refs []reference
	for _, p := range []int{20, 50, 100, 3} {
		refs = append(refs, smaReference(add(feat.SMAID, period(p)), p))
	}
	for _, p := range []int{20, 50, 3} {
		refs = append(refs, emaReference(add(feat.EMAID, period(p)), p, feat.DefaultEMASmoothing))
	}
	refs = append(refs, emaReference(add(feat.EMAID, map[string]any{"period": 20, "smoothing": 3.0}), 20, 3))
	rsiPeriods := []int{14, 21, 3}
	for _, p := range rsiPeriods {
		refs = append(refs, rsiReference(add(feat.RSIID, period(p)), p))
	}
	for _, p := range []int{20, 50, 3} {
		refs = append(refs, vwapReference(add(feat.VWAPID, period(p)), p))
	}
	refs = append(refs, engulfingReference(add(feat.EngulfingID, nil)))
	add(feat.ReturnsID, period(1))
	add(feat.ReturnsID, period(12))
	refs = append(refs, returnsReference(1), returnsReference(12))
	add(feat.ZScoreID, period(50))
	add(feat.ZScoreID, period(5))
	for _, p := range []int{20, 100} {
		s := specOf(t, feat.CorrID, map[string]any{"period": p, "_universe": u}) // as the composition root does
		s.Universe = "same_bars"
		specs = append(specs, s)
	}

	g, err := Expand(st, map[string]proto.Universe{"same_bars": u}, specs)
	if err != nil {
		t.Fatal(err)
	}
	e := New(g, quietLog())

	for _, p := range []int{50, 5} {
		for _, q := range rsiPeriods {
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
			return st.All[at[0]].ID()
		}
		return st.All[at[0]].ID() + " / " + st.All[at[1]].ID()
	}

	provs := make([]proto.DataProvider, st.Directs)
	for i, s := range st.All[:st.Directs] {
		provs[i] = sample.Provider(t, proto.Asset{Symbol: s.Symbol, Timeframe: s.Timeframe})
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
