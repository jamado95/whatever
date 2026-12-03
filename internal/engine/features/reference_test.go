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
reference is a brute-force evaluation of one composed ID. At a stream updated at the frame, eval returns
the result read there and its state, the brute force's value, false where the result must be Gap, and
whether the two values are equal.
*/
type reference struct {
	id   string
	eval func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, s int) (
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
	return reference{id, func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, s int) (
		any, frame.State, any, bool, bool) {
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
	return reference{id, func(t *testing.T, v frame.View[proto.Candle], fv feature.FeaturesView, s int) (
		any, frame.State, any, bool, bool) {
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
TestFeaturesReference runs the feature types without an original through Expand, New and Step over a
random four-month sample of the BTCUSDT reference dataset, on TestPortedReference's streams, and checks
each result at every frame and stream updated there against its brute-force evaluation. Every variant
is checked on at least one value and one absence on every stream. Skipped without data/BTCUSDT.
*/
func TestFeaturesReference(t *testing.T) {
	sample := datatest.Reference(t, proto.Timeframe5m, proto.Timeframe1h, proto.Timeframe1d)

	subs := []proto.Subscription{
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe5m, Provider: "btc_5m",
			Derive: proto.NewTimeframeDerivationSet(proto.Timeframe1h, proto.Timeframe1d)},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"},
		{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1d, Provider: "btc_1d"},
	}
	st := proto.NewStreams(subs)
	specs := []feature.Spec{
		specOf(t, featv2.ReturnsID, period(1)),
		specOf(t, featv2.ReturnsID, period(12)),
		specOf(t, featv2.RSIID, period(14)),
		specOf(t, featv2.RSIID, period(3)),
		specOf(t, featv2.ZScoreID, period(50)),
		specOf(t, featv2.ZScoreID, period(5)),
	}

	g, err := Expand(st, nil, specs)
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
	seen := make(map[seenKey]*[2]int)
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
		for s, stream := range st.All {
			if _, state, age := v.Latest(s); state != frame.Fresh || age != 0 {
				continue
			}
			for _, r := range refs {
				got, state, want, ok, equal := r.eval(t, v, fv, s)
				switch {
				case ok && (state != frame.Fresh || !equal):
					t.Fatalf("%s %s %s: got %v (state %d), want %v",
						time.UnixMilli(v.Boundary()).UTC(), stream.Sub.ID(), r.id, got, state, want)
				case !ok && state != frame.Gap:
					t.Fatalf("%s %s %s: got %v (state %d), want absent",
						time.UnixMilli(v.Boundary()).UTC(), stream.Sub.ID(), r.id, got, state)
				}

				k := seenKey{r.id, s}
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
		for s, stream := range st.All {
			if n := seen[seenKey{r.id, s}]; n == nil || n[0] == 0 || n[1] == 0 {
				t.Errorf("%s on %s: checked on %v values and absences, want both", r.id, stream.Sub.ID(), n)
			}
		}
	}
	t.Logf("%d frames, %d results on %d streams", frames, len(refs), len(st.All))
}
