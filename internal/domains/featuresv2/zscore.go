package featv2

import (
	"fmt"
	"math"

	"whatever/internal/config"
	"whatever/internal/protocol/feature"
	reg "whatever/internal/registry"
)

const ZScoreID = "zscore"

type ZScoreConfig struct {
	PeriodConfig
}

// Validate requires two results at least: one has no deviation.
func (c *ZScoreConfig) Validate() error {
	if err := c.PeriodConfig.Validate(); err != nil {
		return err
	}
	if c.Period < 2 {
		return fmt.Errorf("'period' must be at least 2")
	}
	return nil
}

func init() {
	reg.FeatureTypes.Register(ZScoreID, newZScore)
}

/*
newZScore builds zscore_<period>: the z-score of its rsi dependency's newest result among its last
period Fresh results, with the population deviation, unrounded. One instance runs per rsi variant
(zscore_50-rsi_14). Its node returns false with fewer than period results or when they are all equal.
*/
func newZScore(opts map[string]any) (feature.Feature, error) {
	cfg := ZScoreConfig{}
	if err := config.Decode(opts, &cfg); err != nil {
		return feature.Feature{}, err
	}

	p := cfg.Period
	return feature.Feature{
		ID:       variantID(ZScoreID, cfg),
		Lookback: p, // rsi results
		Deps:     []string{RSIID},
		Bind: func(b *feature.Binder) func() (float64, bool) {
			in := feature.Dep[float64](b, RSIID)
			scratch := make([]float64, 0, p)
			return func() (float64, bool) {
				xs, _ := in.Data(p, scratch)
				if len(xs) < p {
					return 0, false
				}
				return zscore(xs)
			}
		},
	}, nil
}

// zscore is xs[0]'s z-score among xs, with the population deviation; false when xs are all equal.
func zscore(xs []float64) (float64, bool) {
	lo, hi, sum := xs[0], xs[0], 0.0
	for _, x := range xs {
		lo, hi, sum = min(lo, x), max(hi, x), sum+x
	}
	if lo == hi {
		return 0, false
	}

	n := float64(len(xs))
	mean := sum / n
	ss := 0.0
	for _, x := range xs {
		d := x - mean
		ss += d * d
	}
	return (xs[0] - mean) / math.Sqrt(ss/n), true
}
