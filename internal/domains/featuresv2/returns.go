package featv2

import (
	"math"

	"whatever/internal/config"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	reg "whatever/internal/registry"
)

const ReturnsID = "returns"

type ReturnsConfig struct {
	PeriodConfig
}

// Returns is returns_<p>'s value: a close against the close p bars before it.
type Returns struct {
	Simple float64 `json:"simple"` // c_0 / c_p − 1
	Log    float64 `json:"log"`    // ln(c_0 / c_p)
}

func init() {
	reg.FeatureTypes.Register(ReturnsID, newReturns)
}

/*
newReturns builds returns_<period>: the simple and log returns of the newest close against the close
period Fresh bars before it, unrounded. Its node returns false when either close is not positive.
*/
func newReturns(opts map[string]any) (feature.Feature, error) {
	cfg := ReturnsConfig{}
	if err := config.Decode(opts, &cfg); err != nil {
		return feature.Feature{}, err
	}

	lb := cfg.Period + 1
	return feature.Feature{
		ID:       variantID(ReturnsID, cfg),
		Lookback: lb, // the newest close and the one period bars before it
		Bind: overCandles(lb, lb, func(candles []proto.Candle) (Returns, bool) {
			return returns(candles[0].Close, candles[cfg.Period].Close)
		}),
	}, nil
}

// returns is now against then; false when either is not positive.
func returns(now, then float64) (Returns, bool) {
	if now <= 0 || then <= 0 {
		return Returns{}, false
	}
	r := now / then
	return Returns{Simple: r - 1, Log: math.Log(r)}, true
}
