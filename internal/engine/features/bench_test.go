package features

import (
	"fmt"
	"testing"

	feat "whatever/internal/domains/features"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
	reg "whatever/internal/registry"
)

// benchVariants are configs/data_logger_v2.json's enabled variants. The longest lookback is 100.
var benchVariants = []variant{
	{feat.EngulfingID, nil},
	{feat.VWAPID, period(20)}, {feat.VWAPID, period(50)},
	{feat.EMAID, period(20)}, {feat.EMAID, period(50)},
}

/*
BenchmarkStep measures a frame with n direct 5m streams, each running benchVariants' ports, all of them
updated at every column. Each iteration puts every stream's next Fresh candle, then steps the column,
past every feature's warm-up. ns/stream is the time per frame divided by n.
*/
func BenchmarkStep(b *testing.B) {
	specs := make([]feature.Spec, len(benchVariants))
	for i, v := range benchVariants {
		f, err := reg.FeatureTypes.Create(v.typ, v.opts)
		if err != nil {
			b.Fatal(err)
		}
		specs[i] = feature.Spec{Type: v.typ, Feature: f}
	}

	for _, n := range []int{10, 100, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			subs := make([]proto.Subscription, n)
			for i := range subs {
				subs[i] = proto.Subscription{Symbol: fmt.Sprintf("S%04d", i), Timeframe: proto.Timeframe5m, Provider: "bench"}
			}
			st := proto.NewStreams(subs)
			g, err := Expand(st, nil, specs)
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

			var v feature.FeaturesView
			for col := range bars {
				v = step(col)
			}
			for _, id := range v.StreamResults() {
				for s := range n {
					if _, state, age, _ := v.LatestAny(id, s); state != frame.Fresh || age != 0 {
						b.Fatalf("%s on stream %d is still warming up", id, s)
					}
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for i := range int64(b.N) {
				step(bars + i)
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/stream")
		})
	}
}
