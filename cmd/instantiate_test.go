package main

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"whatever/internal/config"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	reg "whatever/internal/registry"
)

func TestInstantiateAccumulatesErrors(t *testing.T) {
	cfg := &config.Config{
		Data: []config.DataConfig{{Name: "p", Provider: config.ComponentConfig{Type: "ghost_provider"},
			Symbol: btc, Timeframe: []proto.Timeframe{proto.Timeframe1h}}},
		Features: []config.FeatureConfig{{Type: "ghost_feature"}},
	}
	c, errs := instantiate(cfg, testLogger())
	if c == nil {
		t.Fatal("expected non-nil components")
	}
	for _, want := range []string{
		`data[0] (p).provider: type "ghost_provider" not registered`,
		`feature "ghost_feature" not registered`,
	} {
		if !hasError(errs, want) {
			t.Errorf("missing error %q, got: %v", want, errs)
		}
	}
}

func TestInstantiateSkipsDisabled(t *testing.T) {
	cfg := &config.Config{
		Features: []config.FeatureConfig{{Type: "ghost_feature", Disabled: true}},
	}
	c, errs := instantiate(cfg, testLogger())
	if len(errs) != 0 {
		t.Fatalf("expected disabled components to be skipped, got: %v", errs)
	}
	if len(c.features) != 0 {
		t.Fatal("expected no instantiated components")
	}
}

func TestInstantiateExporterFailure(t *testing.T) {
	cfg := &config.Config{
		Engine: config.EngineConfig{Exporter: map[string]any{"type": "ghost_exporter"}},
	}
	c, errs := instantiate(cfg, testLogger())
	if !hasError(errs, `exporter "ghost_exporter" not registered`) {
		t.Fatalf("expected an exporter error, got: %v", errs)
	}
	if c.exporter != nil {
		t.Fatal("expected no exporter")
	}

	cfg.Engine.Exporter = map[string]any{"type": "jsonl"}
	_, errs = instantiate(cfg, testLogger())
	n := 0
	for _, err := range errs {
		if strings.Contains(err.Error(), `exporter "jsonl": 'output_dir' is required`) {
			n++
		}
	}
	if n != 1 {
		t.Errorf("option error reported %d times, want once: %v", n, errs)
	}
}

// TestInstantiateExporter covers the exporter: built from reg.Exporters, and not when disabled.
func TestInstantiateExporter(t *testing.T) {
	cfg := &config.Config{
		Engine: config.EngineConfig{Exporter: map[string]any{"type": "jsonl", "output_dir": "out"}},
	}
	c, errs := instantiate(cfg, testLogger())
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if c.exporter == nil {
		t.Error("no exporter, want one")
	}

	cfg.Engine.Exporter["disabled"] = true
	c, errs = instantiate(cfg, testLogger())
	if len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
	if c.exporter != nil {
		t.Errorf("disabled: exporter %v, want none", c.exporter)
	}
}

/*
TestInstantiateSpecs covers the feature engine's variants: one spec per enabled variant with its type
and universe, none for a disabled entry, none on a universe that failed to resolve; an unregistered
type and a variant failing Validate are reported, once each.
*/
func TestInstantiateSpecs(t *testing.T) {
	reg.Features.Register("dash_test", func(map[string]any) (feature.Feature, error) {
		return feature.Feature{ID: "dash-1"}, nil
	})

	cfg := &config.Config{
		Data: []config.DataConfig{dataEntry("p", btc, proto.Timeframe1h)},
		Universes: []config.UniverseConfig{
			rulesUniverse("btc", map[string]any{"symbol": []string{"BTC*"}}),
			rulesUniverse("typo", map[string]any{"references": []string{"BTCUSDT:1h:ghost"}}),
		},
		Features: []config.FeatureConfig{
			{Type: "rsi", Universe: "btc", Variants: []map[string]any{{"period": 14}, {"period": 21}}},
			{Type: "engulfing_candle"},
			{Type: "ema", Disabled: true, Variants: []map[string]any{{"period": 20}}},
			{Type: "vwap", Universe: "typo", Variants: []map[string]any{{"period": 20}}},
			{Type: "dash_test"},
			{Type: "ghost"},
		},
	}
	c, errs := instantiate(cfg, testLogger())

	got := make([]string, len(c.features))
	for i, s := range c.features {
		got[i] = s.Type + " " + s.Feature.ID + " " + s.Universe
	}
	want := []string{"rsi rsi_14 btc", "rsi rsi_21 btc", "engulfing_candle engulfing_candle "}
	if !slices.Equal(got, want) {
		t.Errorf("specs %q, want %q", got, want)
	}
	if _, ok := c.universes["typo"]; ok {
		t.Error("a universe that failed to resolve is in the map")
	}

	for want, n := range map[string]int{
		`feature "ghost" not registered`:                                   1,
		`feature "dash_test" variant 0: feature: ID "dash-1" contains '-'`: 1,
	} {
		if got := countErrors(errs, want); got != n {
			t.Errorf("%d errors with %q, want %d; got: %v", got, want, n, errs)
		}
	}
}

// countErrors counts the errors containing substr.
func countErrors(errs []error, substr string) int {
	n := 0
	for _, e := range errs {
		if strings.Contains(e.Error(), substr) {
			n++
		}
	}
	return n
}

/*
TestInstantiateUniverseDep covers the universe a feature factory is given: a variant on a resolved
universe gets it as _universe, the configured options left as they are; one without a universe, or on
one that failed to resolve, gets none. corr's factory rejects a universe pairing different bar lengths,
naming the first such pair, and builds on one that does not.
*/
func TestInstantiateUniverseDep(t *testing.T) {
	given := make(map[string]any) // by variant tag: its _universe, nil when it had none
	reg.Features.Register("universe_dep_test", func(opts map[string]any) (feature.Feature, error) {
		tag, _ := opts["tag"].(string)
		given[tag] = opts["_universe"]
		return feature.Feature{ID: "universe_dep_" + tag}, nil
	})

	cfg := &config.Config{
		Data: []config.DataConfig{
			dataEntry("p", btc, proto.Timeframe5m, proto.Timeframe1h),
			dataEntry("q", []string{"ETHUSDT"}, proto.Timeframe1h),
		},
		Universes: []config.UniverseConfig{
			rulesUniverse("all", map[string]any{"symbol": []string{"*"}, "pairs": "*"}),
			rulesUniverse("hourly", map[string]any{"timeframe": []string{"1h"}, "pairs": "*"}),
			rulesUniverse("typo", map[string]any{"references": []string{"BTCUSDT:1h:ghost"}}),
		},
		Features: []config.FeatureConfig{
			{Type: "universe_dep_test", Universe: "all", Variants: []map[string]any{{"tag": "all"}}},
			{Type: "universe_dep_test", Variants: []map[string]any{{"tag": "none"}}},
			{Type: "universe_dep_test", Universe: "typo", Variants: []map[string]any{{"tag": "typo"}}},
			{Type: "corr", Universe: "all", Variants: []map[string]any{{"period": 20}}},
			{Type: "corr", Universe: "hourly", Variants: []map[string]any{{"period": 20}}},
		},
	}
	c, errs := instantiate(cfg, testLogger())

	all, ok := c.universes["all"]
	if !ok {
		t.Fatalf("universe all not built: %v", errs)
	}
	if u, ok := given["all"].(proto.Universe); !ok || u.Streams != all.Streams ||
		!slices.Equal(u.Index, all.Index) || !slices.Equal(u.Pairs, all.Pairs) {
		t.Errorf("on all: _universe = %+v, want %+v", given["all"], all)
	}
	for _, tag := range []string{"none", "typo"} {
		if u, ok := given[tag]; !ok || u != nil {
			t.Errorf("%s: _universe = %+v (called %v), want none", tag, u, ok)
		}
	}
	if _, ok := cfg.Features[0].Variants[0]["_universe"]; ok {
		t.Error("_universe written into the configured options")
	}

	want := `feature "corr" variant 0: pairs must share a bar length, but 2 of 3 do not; ` +
		`the first: BTCUSDT:1h:p (1h) and BTCUSDT:5m:p (5m)` // the table sorts by ID
	if n := countErrors(errs, want); n != 1 || len(errs) != 2 {
		t.Errorf("%d errors with %q, want 1 beside typo's; got: %v", n, want, errs)
	}
	var specs []string
	for _, s := range c.features {
		specs = append(specs, s.Feature.ID+" "+s.Universe)
	}
	if want := []string{"universe_dep_all all", "universe_dep_none ", "corr_20 hourly"}; !slices.Equal(specs, want) {
		t.Errorf("specs %q, want %q", specs, want)
	}
}

// rulesUniverse is a rules universe entry, as Load decodes it.
func rulesUniverse(name string, rules ...map[string]any) config.UniverseConfig {
	return config.UniverseConfig{Name: name, Type: "rules", Opts: map[string]any{"rules": rules}}
}

/*
TestInstantiateUniverses covers building universes: an unregistered type, a universe breaking its
contract, shape errors, an unmatched name and a used universe selecting no stream are errors, each
prefixed with its universe, a joined error per part, and kept out of the map; an unused or
disabled-only empty universe is built.
*/
func TestInstantiateUniverses(t *testing.T) {
	btc := proto.Subscription{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"}
	eth := proto.Subscription{Symbol: "ETHUSDT", Timeframe: proto.Timeframe1h, Provider: "eth_1h"}
	c := &components{
		streams:   proto.NewStreams([]proto.Subscription{btc, eth}),
		universes: make(map[string]proto.Universe),
	}
	// a type breaking the universe contract: its index not ascending
	reg.Universes.Register("unsorted_test", func(opts map[string]any) (proto.Universe, error) {
		st, err := config.Dep[*proto.Streams](opts, "_streams")
		return proto.Universe{Streams: st, Index: []int{1, 0}}, err
	})
	sol := map[string]any{"symbol": []string{"SOL*"}}
	universes := []config.UniverseConfig{
		rulesUniverse("btc", map[string]any{"symbol": []string{"BTC*"}}),
		{Name: "ghost", Type: "ghost_type"},
		{Name: "unsorted", Type: "unsorted_test"},
		rulesUniverse("shape", map[string]any{"symbol": []string{}}, map[string]any{"references": []string{"x"}, "pairs": "*"}),
		rulesUniverse("typo", map[string]any{"references": []string{"BTCUSDT:1h:binance"}}),
		rulesUniverse("empty", sol),
		rulesUniverse("unused", sol),
		rulesUniverse("disabled_only", sol),
	}
	features := []config.FeatureConfig{
		{Type: "rsi", Universe: "btc"},
		{Type: "sma", Universe: "typo"},
		{Type: "ema", Universe: "empty"},
		{Type: "ema", Universe: "empty"}, // reported once
		{Type: "vwap", Universe: "disabled_only", Disabled: true},
	}

	var got []string
	for _, u := range universes {
		for _, err := range c.addUniverse(u, features) {
			got = append(got, err.Error())
		}
	}
	want := []string{
		`universe "ghost": type "ghost_type" not registered`,
		`universe "unsorted": index not ascending and unique at 1`,
		`universe "shape": rules[0].symbol: empty list`,
		`universe "shape": rules[1]: references and pairs are exclusive`,
		`universe "typo": rules[0].references[0]: no stream has ID "BTCUSDT:1h:binance"`,
		`universe "empty": selects no streams`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("errors %q, want %q", got, want)
	}

	if names := slices.Sorted(maps.Keys(c.universes)); !slices.Equal(names, []string{"btc", "disabled_only", "unused"}) {
		t.Errorf("resolved %v, want btc, disabled_only and unused", names)
	}
	if i, _ := c.streams.Index(btc.ID()); c.universes["btc"].Streams != c.streams || !slices.Equal(c.universes["btc"].Index, []int{i}) {
		t.Errorf("btc = %+v, want stream %d over the components' table", c.universes["btc"], i)
	}
}

/*
TestInstantiateData covers building data entries: subscriptions in order, symbol by symbol across the
timeframes, named by their entry, with derive per timeframe, the stream table and universes over
them, and one provider instance per direct stream at its index. A subscription failing leaves no
subscriptions, table, providers or universes; a provider failing is reported once per entry, which
then has none.
*/
func TestInstantiateData(t *testing.T) {
	btcUniverse := []config.UniverseConfig{rulesUniverse("btc", map[string]any{"symbol": []string{"BTC*"}})}
	derive1h := proto.NewTimeframeDerivationSet(proto.Timeframe1h)

	t.Run("built", func(t *testing.T) {
		a := dataEntry("a", []string{"BTCUSDT", "ETHUSDT"}, proto.Timeframe5m, proto.Timeframe1h)
		a.Derive = map[proto.Timeframe]proto.TimeframeDerivationSet{proto.Timeframe5m: derive1h}
		cfg := &config.Config{
			Data:      []config.DataConfig{a, dataEntry("b", btc, proto.Timeframe1d)},
			Universes: btcUniverse,
		}
		c, errs := instantiate(cfg, testLogger())
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}

		ids := make([]string, len(c.subscriptions))
		for i, s := range c.subscriptions {
			ids[i] = s.ID()
			if want := map[proto.Timeframe]proto.TimeframeDerivationSet{proto.Timeframe5m: derive1h}[s.Timeframe]; s.Derive != want {
				t.Errorf("%s: derive %v, want %v", s.ID(), s.Derive.List(), want.List())
			}
		}
		want := []string{"BTCUSDT:5m:a", "BTCUSDT:1h:a", "ETHUSDT:5m:a", "ETHUSDT:1h:a", "BTCUSDT:1d:b"}
		if !slices.Equal(ids, want) {
			t.Errorf("subscriptions %v, want %v", ids, want)
		}
		if c.streams == nil || len(c.streams.All) != 7 {
			t.Fatalf("stream table %+v, want 7 streams", c.streams)
		}
		instances := make(map[proto.DataProvider]bool)
		for _, p := range c.providers {
			instances[p] = true
		}
		if delete(instances, nil); len(c.providers) != c.streams.Directs || len(instances) != len(want) {
			t.Errorf("%d providers, %d distinct; want one instance per direct stream", len(c.providers), len(instances))
		}
		if _, ok := c.universes["btc"]; !ok {
			t.Error("universe btc not resolved")
		}
	})

	t.Run("a subscription failing", func(t *testing.T) {
		bad := dataEntry("a", btc, proto.Timeframe1h)
		bad.Derive = map[proto.Timeframe]proto.TimeframeDerivationSet{proto.Timeframe1h: proto.NewTimeframeDerivationSet(proto.Timeframe5m)}
		c, errs := instantiate(&config.Config{
			Data:      []config.DataConfig{bad, dataEntry("", btc, proto.Timeframe1h)},
			Universes: btcUniverse,
		}, testLogger())

		wantErrs(t, errs,
			`data[0] (a): derive "5m" of BTCUSDT:1h:a must be coarser than "1h"`,
			"data[1]: missing required 'provider' field")
		if c.subscriptions != nil || c.streams != nil || c.providers != nil || len(c.universes) != 0 {
			t.Errorf("subscriptions %v, table %v, providers %v, universes %v; want none",
				c.subscriptions, c.streams, c.providers, c.universes)
		}
	})

	t.Run("providers failing", func(t *testing.T) {
		ghost := dataEntry("a", btc, proto.Timeframe1h, proto.Timeframe1d)
		ghost.Provider.Type = "ghost"
		noFile := dataEntry("b", btc, proto.Timeframe1h, proto.Timeframe1d)
		noFile.Provider.Opts = nil
		c, errs := instantiate(&config.Config{Data: []config.DataConfig{ghost, noFile}}, testLogger())

		wantErrs(t, errs,
			`data[0] (a).provider: type "ghost" not registered`,
			`data[1] (b).provider: 'file' is required`)
		if len(c.subscriptions) != 4 || slices.ContainsFunc(c.providers, func(p proto.DataProvider) bool { return p != nil }) {
			t.Errorf("%d subscriptions, providers %v; want 4 and none", len(c.subscriptions), c.providers)
		}
	})

	t.Run("a provider declared twice", func(t *testing.T) {
		other := dataEntry("c", btc, proto.Timeframe1h)
		other.Provider.Opts = map[string]any{"file": "y.csv"}
		_, errs := instantiate(&config.Config{Data: []config.DataConfig{
			dataEntry("a", btc, proto.Timeframe5m, proto.Timeframe1h),
			dataEntry("b", []string{"BTCUSDT", "ETHUSDT"}, proto.Timeframe1h),
			other,
		}}, testLogger())

		wantErrs(t, errs, "data[1] (b): BTCUSDT 1h is declared by data[0] (a) too")
	})
}

// wantErrs fails unless errs are exactly want, in order.
func wantErrs(t *testing.T, errs []error, want ...string) {
	t.Helper()
	got := make([]string, len(errs))
	for i, err := range errs {
		got[i] = err.Error()
	}
	if !slices.Equal(got, want) {
		t.Errorf("errors %q, want %q", got, want)
	}
}
