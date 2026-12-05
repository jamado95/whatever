package features

import (
	"fmt"
	"slices"
	"testing"

	feat "whatever/internal/domains/features"
	featv2 "whatever/internal/domains/featuresv2"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
	reg "whatever/internal/registry"
)

// benchVariants are the enabled variants of stage 7's configs/data_logger_v2.json, which the stage 7
// and stage 9 numbers measured. The longest lookback is 100.
var benchVariants = []variant{
	{feat.EngulfingID, nil},
	{feat.VWAPID, period(20)}, {feat.VWAPID, period(50)},
	{feat.EMAID, period(20)}, {feat.EMAID, period(50)},
}

// graphVariants add a dependency chain to benchVariants: returns_1 for corr, and zscore_50-rsi_14.
var graphVariants = append(slices.Clone(benchVariants),
	variant{featv2.ReturnsID, period(1)}, variant{featv2.RSIID, period(14)}, variant{featv2.ZScoreID, period(50)})

/*
BenchmarkStep measures a frame with n direct 5m streams, each running benchVariants' ports, all of them
updated at every column. Each iteration puts every stream's next Fresh candle, then steps the column,
past every feature's warm-up. ns/stream is the time per frame divided by n.
*/
func BenchmarkStep(b *testing.B) {
	specs := benchSpecs(b, benchVariants)
	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) { benchFrames(b, n, specs, nil, "") })
	}
}

/*
BenchmarkStepGraph measures BenchmarkStep's frame with graphVariants on every stream and
corr_100-returns_1 over a universe of all n streams, paired as refs (each stream with streams 0 to 4,
5n−15 pairs) or all (n(n−1)/2 pairs). ns/pair is the time per frame divided by the pairs.
*/
func BenchmarkStepGraph(b *testing.B) {
	specs := benchSpecs(b, graphVariants)
	corr, err := reg.FeatureTypes.Create(featv2.CorrID, period(100))
	if err != nil {
		b.Fatal(err)
	}
	specs = append(specs, feature.Spec{Type: featv2.CorrID, Universe: "bench", Feature: corr})

	for _, layout := range []struct {
		name  string
		pairs func(n int) [][2]int
		ns    []int
	}{
		{"refs", func(n int) [][2]int { return benchPairs(n, 5) }, []int{10, 100, 1000}},
		{"all", func(n int) [][2]int { return benchPairs(n, n) }, []int{10, 100}},
	} {
		for _, n := range layout.ns {
			b.Run(fmt.Sprintf("%s/n=%d", layout.name, n), func(b *testing.B) {
				benchFrames(b, n, specs, layout.pairs(n), "corr_100-returns_1")
			})
		}
	}
}

// benchSpecs builds variants from reg.FeatureTypes as specs without a universe.
func benchSpecs(b *testing.B, variants []variant) []feature.Spec {
	specs := make([]feature.Spec, len(variants))
	for i, v := range variants {
		f, err := reg.FeatureTypes.Create(v.typ, v.opts)
		if err != nil {
			b.Fatal(err)
		}
		specs[i] = feature.Spec{Type: v.typ, Feature: f}
	}
	return specs
}

// benchPairs pairs each of n streams with streams 0 to refs−1: every pair a < b with a < refs.
func benchPairs(n, refs int) [][2]int {
	var pairs [][2]int
	for a := range min(n, refs) {
		for b := a + 1; b < n; b++ {
			pairs = append(pairs, [2]int{a, b})
		}
	}
	return pairs
}

/*
benchFrames measures a frame with n direct 5m streams running specs, all of them updated at every
column, on universe "bench" of every stream and pairs when there are any. It warms up for twice the
longest lookback and fails unless every stream result, and pairID on every pair, is then Fresh. Each
iteration puts every stream's next Fresh candle, then steps the column. ns/stream is the time per
frame divided by n, and ns/pair by the pairs.
*/
func benchFrames(b *testing.B, n int, specs []feature.Spec, pairs [][2]int, pairID string) {
	subs := make([]proto.Subscription, n)
	for i := range subs {
		subs[i] = proto.Subscription{Symbol: fmt.Sprintf("S%04d", i), Timeframe: proto.Timeframe5m, Provider: "bench"}
	}
	st := proto.NewStreams(subs)
	var universes map[string]proto.Universe
	if len(pairs) > 0 {
		u := proto.Universe{Streams: st, Index: make([]int, n), Pairs: pairs}
		for i := range u.Index {
			u.Index[i] = i
		}
		universes = map[string]proto.Universe{"bench": u}
	}
	g, err := Expand(st, universes, specs)
	if err != nil {
		b.Fatal(err)
	}
	e := New(g, quietLog())

	bars := int64(g.Lookback())
	sh := make([]frame.Shape, n)
	for i, s := range st.All {
		sh[i] = frame.Shape{Slots: bars, Period: s.Period, Window: s.Window, Bars: bars}
	}
	buf := frame.NewBuffer[proto.Candle](sh)
	step := func(col int64) feature.FeaturesView {
		for s := range n {
			c := 100 + float64((7*col+int64(s))%13)
			buf.Ring(s).Put(col, proto.Candle{Open: c - 1, High: c + 1, Low: c - 2, Close: c, Volume: 10}, frame.Fresh)
		}
		return e.Step(at(buf, col))
	}

	warmup := 2 * bars // past a dependency chain's lookbacks
	var v feature.FeaturesView
	for col := range warmup {
		v = step(col)
	}
	for _, id := range v.StreamResults() {
		for s := range n {
			if _, state, age, _ := v.LatestAny(id, s); state != frame.Fresh || age != 0 {
				b.Fatalf("%s on stream %d is still warming up", id, s)
			}
		}
	}
	if len(pairs) > 0 {
		pv, err := feature.PairViewOf[float64](v, pairID)
		if err != nil {
			b.Fatal(err)
		}
		for _, p := range pairs {
			i, _ := v.Pair(p[0], p[1])
			if _, state, age := pv.Latest(i); state != frame.Fresh || age != 0 {
				b.Fatalf("%s on pair %v is still warming up", pairID, p)
			}
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := range int64(b.N) {
		step(warmup + i)
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/stream")
	if len(pairs) > 0 {
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(pairs)), "ns/pair")
	}
}
