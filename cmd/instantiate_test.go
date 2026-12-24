package main

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"whatever/internal/config"
	"whatever/internal/logger"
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
		`features[0] (ghost_feature): type not registered`,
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

// TestInstantiateExporterCheck covers an exporter that could not write: reported beside a data entry's
// error, and not checked when disabled.
func TestInstantiateExporterCheck(t *testing.T) {
	const dir = "testdata/describe.json" // a file
	cfg := &config.Config{
		Data:   []config.DataConfig{dataEntry("a", []string{"SOL*"}, proto.Timeframe1h)},
		Engine: config.EngineConfig{Exporter: map[string]any{"type": "jsonl", "output_dir": dir}},
	}
	c, errs := instantiate(cfg, testLogger())
	wantErrs(t, errs,
		`data[0] (a).symbol[0]: "SOL*" matches no asset at [1h]`,
		`exporter "jsonl": output_dir `+dir+`: `+dir+` is not a directory`)
	if c.exporter != nil {
		t.Error("an exporter that failed its check was kept")
	}

	cfg.Data = nil
	cfg.Engine.Exporter["disabled"] = true
	_, errs = instantiate(cfg, testLogger())
	wantErrs(t, errs)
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
and where it runs, its universe's streams, every stream without one, or its universe's pairs; none for a
disabled entry, none on a universe that failed to resolve. An unregistered type, a variant failing
Validate and bad options are reported, once each, by their entry, two entries of one type apart; a pair
feature without a pair once per entry.
*/
func TestInstantiateSpecs(t *testing.T) {
	reg.Features.Register("dash_test", func(map[string]any) (feature.Feature, error) {
		return feature.Feature{ID: "dash-1"}, nil
	})

	cfg := &config.Config{
		Data: []config.DataConfig{dataEntry("p", []string{"BTCUSDT", "ETHUSDT"}, proto.Timeframe1h)},
		Universes: []config.UniverseConfig{
			rulesUniverse("btc", map[string]any{"symbol": []string{"BTC*"}}),
			rulesUniverse("typo", map[string]any{"references": []string{"BTCUSDT:1h:ghost"}}),
			rulesUniverse("pairs", map[string]any{"pairs": "*"}),
		},
		Features: []config.FeatureConfig{
			{Type: "rsi", Universe: "btc", Variants: []map[string]any{{"period": 14}, {"period": 21}}},
			{Type: "engulfing_candle"},
			{Type: "ema", Disabled: true, Variants: []map[string]any{{"period": 20}}},
			{Type: "vwap", Universe: "typo", Variants: []map[string]any{{"period": 20}}},
			{Type: "dash_test"},
			{Type: "ghost"},
			{Type: "sma", Variants: []map[string]any{{"period": 20}, {"periodd": 50}}},
			{Type: "sma", Variants: []map[string]any{{"periodd": 50}}},
			{Type: "sma"},
			{Type: "corr", Universe: "pairs", Variants: []map[string]any{{"period": 20}}},
			{Type: "corr", Universe: "btc", Variants: []map[string]any{{"period": 50}, {"period": 100}}},
			{Type: "corr", Variants: []map[string]any{{"period": 30}}},
		},
	}
	c, errs := instantiate(cfg, testLogger())

	wantSpecs(t, c, "rsi rsi_14 [[0 -1]]", "rsi rsi_21 [[0 -1]]",
		"engulfing_candle engulfing_candle [[0 -1] [1 -1]]", "sma sma_20 [[0 -1] [1 -1]]", "corr corr_20 [[0 1]]")
	if _, ok := c.universes["typo"]; ok {
		t.Error("a universe that failed to resolve is in the map")
	}

	for want, n := range map[string]int{
		`features[4] (dash_test): feature: ID "dash-1" contains '-'`:   1,
		`features[5] (ghost): type not registered`:                     1,
		`features[6] (sma).variants[1]: json: unknown field "periodd"`: 1,
		`features[7] (sma).variants[0]: json: unknown field "periodd"`: 1,
		`features[8] (sma): 'period' is required`:                      1,
		`features[10] (corr): a pair feature, but no pair is selected`: 1,
		`features[11] (corr): a pair feature, but no pair is selected`: 1,
		`no pair is selected`: 2,
	} {
		if got := countErrors(errs, want); got != n {
			t.Errorf("%d errors with %q, want %d; got: %v", got, want, n, errs)
		}
	}
}

// wantSpecs fails unless c's specs are exactly want, in order, each as its type, ID and coordinates.
func wantSpecs(t *testing.T, c *components, want ...string) {
	t.Helper()
	got := make([]string, len(c.features))
	for i, s := range c.features {
		got[i] = fmt.Sprintf("%s %s %v", s.Type, s.Feature.ID, s.At)
	}
	if !slices.Equal(got, want) {
		t.Errorf("specs %q, want %q", got, want)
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

	want := `features[3] (corr).variants[0]: pairs must share a bar length, but 2 of 3 do not; ` +
		`the first: BTCUSDT:1h:p (1h) and BTCUSDT:5m:p (5m)` // the table sorts by ID
	if n := countErrors(errs, want); n != 1 || len(errs) != 2 {
		t.Errorf("%d errors with %q, want 1 beside typo's; got: %v", n, want, errs)
	}
	wantSpecs(t, c, "universe_dep_test universe_dep_all [[0 -1] [1 -1] [2 -1]]",
		"universe_dep_test universe_dep_none [[0 -1] [1 -1] [2 -1]]", "corr corr_20 [[0 2]]")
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
	c := &components{
		streams: proto.NewStreams([]proto.Stream{
			{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"},
			{Symbol: "ETHUSDT", Timeframe: proto.Timeframe1h, Provider: "eth_1h"},
		}, nil),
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
	if i, _ := c.streams.Index("BTCUSDT:1h:btc_1h"); c.universes["btc"].Streams != c.streams || !slices.Equal(c.universes["btc"].Index, []int{i}) {
		t.Errorf("btc = %+v, want stream %d over the components' table", c.universes["btc"], i)
	}
}

/*
TestInstantiateData covers building data entries: the direct streams their filters choose, named by
their entry, and the windows each entry's derive gives them, in the stream table, the universes over it,
and one provider instance per direct stream at its index. A glob without an asset at some timeframe is a
warning. An entry failing, once per cause, leaves no table, no provider, no universe error and no
missing pair.
*/
func TestInstantiateData(t *testing.T) {
	btcUniverse := []config.UniverseConfig{rulesUniverse("btc", map[string]any{"symbol": []string{"BTC*"}})}
	derive1h := proto.NewTimeframeDerivationSet(proto.Timeframe1h)

	t.Run("built", func(t *testing.T) {
		a := dataEntry("a", []string{"BTCUSDT", "*USDT"}, proto.Timeframe5m, proto.Timeframe1h)
		a.Derive = map[proto.Timeframe]proto.TimeframeDerivationSet{proto.Timeframe5m: derive1h}
		cfg := &config.Config{
			Data:      []config.DataConfig{a, dataEntry("b", btc, proto.Timeframe1d)},
			Universes: btcUniverse,
		}
		c, errs := instantiate(cfg, testLogger())
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}

		if c.streams == nil {
			t.Fatal("no stream table")
		}
		var ids []string
		for _, s := range c.streams.All {
			ids = append(ids, s.ID())
		}
		want := []string{"BTCUSDT:1d:b", "BTCUSDT:1h:a", "BTCUSDT:5m:a", "ETHUSDT:1h:a", "ETHUSDT:5m:a",
			"BTCUSDT:1h:derived_BTCUSDT:5m:a", "ETHUSDT:1h:derived_ETHUSDT:5m:a"}
		if !slices.Equal(ids, want) || c.streams.Directs != 5 {
			t.Errorf("streams %v, %d direct; want %v, 5 direct", ids, c.streams.Directs, want)
		}
		instances := make(map[proto.DataProvider]bool)
		for _, p := range c.providers {
			instances[p] = true
		}
		if delete(instances, nil); len(c.providers) != c.streams.Directs || len(instances) != c.streams.Directs {
			t.Errorf("%d providers, %d distinct; want one instance per direct stream", len(c.providers), len(instances))
		}
		if _, ok := c.universes["btc"]; !ok {
			t.Error("universe btc not resolved")
		}
	})

	t.Run("providers failing", func(t *testing.T) {
		ghost := dataEntry("a", btc, proto.Timeframe1h, proto.Timeframe1d)
		ghost.Provider.Type = "ghost"
		noFile := dataEntry("b", btc, proto.Timeframe1h, proto.Timeframe1d)
		noFile.Provider.Opts = nil
		noList := dataEntry("c", btc, proto.Timeframe1h, proto.Timeframe1d)
		noList.Provider = config.ComponentConfig{Type: "binance_historical"}
		c, errs := instantiate(&config.Config{Data: []config.DataConfig{ghost, noFile, noList}}, testLogger())

		wantErrs(t, errs,
			`data[0] (a).provider: type "ghost" not registered`,
			`data[1] (b).provider: 'file' is required`,
			`data[2] (c).provider: listing assets is not supported yet`)
		if c.streams != nil || c.providers != nil {
			t.Errorf("table %v, providers %v; want neither", c.streams, c.providers)
		}
	})

	t.Run("assets missing", func(t *testing.T) {
		noFiles := dataEntry("b", btc, proto.Timeframe1h)
		noFiles.Provider.Opts = map[string]any{"file": "testdata/none/{symbol}-{timeframe}.csv"}
		c, errs := instantiate(&config.Config{
			Data: []config.DataConfig{
				dataEntry("a", []string{"BTCUSDT", "SOL*"}, proto.Timeframe1h),
				noFiles,
				dataEntry("c", []string{"ETHUSDT"}, proto.Timeframe1h),
			},
			Universes: []config.UniverseConfig{rulesUniverse("solo", map[string]any{"references": []string{"BTCUSDT:1h:b"}})},
			Features:  []config.FeatureConfig{{Type: "ghost"}, {Type: "corr", Variants: []map[string]any{{"period": 20}}}},
		}, testLogger())

		wantErrs(t, errs,
			`data[0] (a).symbol[1]: "SOL*" matches no asset at [1h]`,
			"data[1] (b).provider: no file matches testdata/none/{symbol}-{timeframe}.csv",
			`features[0] (ghost): type not registered`)
		if c.streams != nil || c.providers != nil {
			t.Errorf("table %v, providers %v; want neither", c.streams, c.providers)
		}
	})

	t.Run("a timeframe missing", func(t *testing.T) {
		var out bytes.Buffer
		log := logger.NewLogger(logger.LoggerConfig{Level: "info", Output: &out})
		c, errs := instantiate(&config.Config{Data: []config.DataConfig{
			dataEntry("a", []string{"BTCUSDT", "ETHUSDT"}, proto.Timeframe5m, proto.Timeframe1d),
		}}, log)
		wantErrs(t, errs)

		want := []string{`data[0] (a).symbol[1]: "ETHUSDT" matches no asset at [1d], skipped`}
		if got := logLines(t, &out, "warn"); !slices.Equal(got, want) {
			t.Errorf("warnings %q, want %q", got, want)
		}
		if c.streams == nil || c.streams.Directs != 3 || len(c.providers) != 3 {
			t.Errorf("table %v, %d providers; want 3 direct streams, each with its provider", c.streams, len(c.providers))
		}
	})

	t.Run("a provider declared twice", func(t *testing.T) {
		other := dataEntry("c", btc, proto.Timeframe1h)
		other.Provider.Opts = map[string]any{"file": "testdata/{symbol}-{timeframe}.csv"} // as written, another option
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
