package featv2

import (
	"fmt"
	"math"

	"whatever/internal/config"
	"whatever/internal/protocol/feature"
	reg "whatever/internal/registry"
)

const CorrID = "corr"

type CorrConfig struct {
	PeriodConfig
}

// Validate requires two bars at least: one has no variance.
func (c *CorrConfig) Validate() error {
	if err := c.PeriodConfig.Validate(); err != nil {
		return err
	}
	if c.Period < 2 {
		return fmt.Errorf("'period' must be at least 2")
	}
	return nil
}

func init() {
	reg.FeatureTypes.Register(CorrID, newCorr)
}

/*
newCorr builds corr_<period>, a pair feature: the Pearson correlation of its ends' returns over the Log
returns of their last period bars, unrounded. One instance runs per returns variant
(corr_100-returns_1). Its node returns false unless both ends read period results in period bars, which
are then the same bars, or when either end's are all equal. The pairs of the universe it is given must
share a bar length (sameBars).
*/
func newCorr(opts map[string]any) (feature.Feature, error) {
	cfg := CorrConfig{}
	if err := config.Decode(opts, &cfg); err != nil {
		return feature.Feature{}, err
	}
	if err := sameBars(opts); err != nil {
		return feature.Feature{}, err
	}

	p := cfg.Period
	return feature.Feature{
		ID:       variantID(CorrID, cfg),
		Lookback: p, // returns results
		Pair:     true,
		Deps:     []string{ReturnsID},
		Bind: func(b *feature.Binder) func() (float64, bool) {
			x, y := feature.PairDep[Returns](b, ReturnsID)
			sx, sy := make([]Returns, 0, p), make([]Returns, 0, p)
			return func() (float64, bool) {
				xs, nx := x.Data(p, sx)
				ys, ny := y.Data(p, sy)
				if len(xs) != p || len(ys) != p || nx != p || ny != p {
					return 0, false
				}
				return corr(xs, ys)
			}
		},
	}, nil
}

// corr is the Pearson correlation of xs' and ys' Log returns, of one length; false when either's are
// all equal.
func corr(xs, ys []Returns) (float64, bool) {
	xlo, xhi, ylo, yhi := xs[0].Log, xs[0].Log, ys[0].Log, ys[0].Log
	mx, my := 0.0, 0.0
	for i := range xs {
		x, y := xs[i].Log, ys[i].Log
		xlo, xhi, ylo, yhi = min(xlo, x), max(xhi, x), min(ylo, y), max(yhi, y)
		mx, my = mx+x, my+y
	}
	if xlo == xhi || ylo == yhi {
		return 0, false
	}

	n := float64(len(xs))
	mx, my = mx/n, my/n
	var sxy, sxx, syy float64
	for i := range xs {
		dx, dy := xs[i].Log-mx, ys[i].Log-my
		sxy, sxx, syy = sxy+dx*dy, sxx+dx*dx, syy+dy*dy
	}
	return sxy / math.Sqrt(sxx*syy), true
}
