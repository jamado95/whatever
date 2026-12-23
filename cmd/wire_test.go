package main

import (
	"errors"
	"reflect"
	"slices"
	"testing"

	"whatever/internal/config"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	reg "whatever/internal/registry"
)

type stubProvider struct{}

func (stubProvider) ID() string                     { return "stub" }
func (stubProvider) Assets() ([]proto.Asset, error) { return nil, nil }
func (stubProvider) Open(proto.Asset) (<-chan proto.MarketData, <-chan error, error) {
	return nil, nil, nil
}
func (stubProvider) Close() {}

func stubComponents() *components {
	return &components{
		streams:   proto.NewStreams([]proto.Stream{{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "p"}}, nil),
		providers: []proto.DataProvider{stubProvider{}},
	}
}

func wireConfig() *config.Config {
	return &config.Config{
		Engine: config.EngineConfig{Type: "data_logger"},
	}
}

func TestWireResolved(t *testing.T) {
	eng, errs := wire(wireConfig(), stubComponents(), testLogger())
	if len(errs) != 0 {
		t.Fatalf("wire errors: %v", errs)
	}
	if eng == nil {
		t.Fatal("expected a constructed engine")
	}
}

// A direct stream without its provider skips the engine: the provider's error is already reported.
func TestWireStreamWithoutProvider(t *testing.T) {
	c := stubComponents()
	clear(c.providers)

	eng, errs := wire(wireConfig(), c, testLogger())
	if len(errs) != 0 {
		t.Errorf("errors %v, want none", errs)
	}
	if eng != nil {
		t.Fatal("expected no engine")
	}
}

// TestWireSplitsEngineErrors covers an engine factory's error: a joined one becomes one error per
// part, each prefixed with the engine's type, and a single one stays one.
func TestWireSplitsEngineErrors(t *testing.T) {
	reg.Engines.Register("joined_errors_test", func(map[string]any) (reg.Runnable, error) {
		return nil, errors.Join(errors.New("first"), errors.New("second"))
	})
	reg.Engines.Register("single_error_test", func(map[string]any) (reg.Runnable, error) {
		return nil, errors.New("only")
	})

	for engine, want := range map[string][]string{
		"joined_errors_test": {`engine "joined_errors_test": first`, `engine "joined_errors_test": second`},
		"single_error_test":  {`engine "single_error_test": only`},
	} {
		cfg := wireConfig()
		cfg.Engine.Type = engine

		eng, errs := wire(cfg, stubComponents(), testLogger())
		got := make([]string, len(errs))
		for i, err := range errs {
			got[i] = err.Error()
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: errors %q, want %q", engine, got, want)
		}
		if eng != nil {
			t.Errorf("%s: expected no engine", engine)
		}
	}
}

// TestWireInjectsSpecs covers the feature engine's inputs: the components' specs reach the engine's
// options as _features, and their universes as _universes.
func TestWireInjectsSpecs(t *testing.T) {
	var opts map[string]any
	reg.Engines.Register("recording_test", func(o map[string]any) (reg.Runnable, error) {
		opts = o
		return nil, nil
	})

	c := stubComponents()
	c.features = []feature.Spec{{Type: "rsi", Universe: "btc", Feature: feature.Feature{ID: "rsi_14"}}}
	c.universes = map[string]proto.Universe{"btc": {Streams: c.streams, Index: []int{0}}}
	cfg := wireConfig()
	cfg.Engine.Type = "recording_test"

	if _, errs := wire(cfg, c, testLogger()); len(errs) != 0 {
		t.Fatalf("wire errors: %v", errs)
	}
	if !reflect.DeepEqual(opts["_features"], c.features) {
		t.Errorf("_features = %v, want %v", opts["_features"], c.features)
	}
	if !reflect.DeepEqual(opts["_universes"], c.universes) {
		t.Errorf("_universes = %v, want %v", opts["_universes"], c.universes)
	}
}

// TestWireInjectsExporter covers the exporter reaching the engine's options as _exporter.
func TestWireInjectsExporter(t *testing.T) {
	var opts map[string]any
	reg.Engines.Register("recording_exporters_test", func(o map[string]any) (reg.Runnable, error) {
		opts = o
		return nil, nil
	})

	exp, err := reg.Exporters.Create("jsonl", map[string]any{"type": "jsonl", "output_dir": "out"})
	if err != nil {
		t.Fatal(err)
	}
	c := stubComponents()
	c.exporter = exp
	cfg := wireConfig()
	cfg.Engine.Type = "recording_exporters_test"

	if _, errs := wire(cfg, c, testLogger()); len(errs) != 0 {
		t.Fatalf("wire errors: %v", errs)
	}
	if opts["_exporter"] != exp {
		t.Errorf("_exporter = %v, want %v", opts["_exporter"], exp)
	}
}

// No stream table, as for a config without direct streams, which Load rejects, skips the engine.
func TestWireWithoutStreamTable(t *testing.T) {
	c := stubComponents()
	c.streams = nil
	eng, errs := wire(wireConfig(), c, testLogger())
	if len(errs) != 0 {
		t.Errorf("errors %v, want none", errs)
	}
	if eng != nil {
		t.Error("expected no engine")
	}
}
