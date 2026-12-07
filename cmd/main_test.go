package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"whatever/internal/config"
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
)

func testLogger() *logger.Logger {
	return logger.NewLogger(logger.DefaultLoggerConfig())
}

func csvProvider(name string) config.ComponentConfig {
	return config.ComponentConfig{
		Type: "binance_csv",
		Name: name,
		Opts: map[string]any{"file": "x.csv"},
	}
}

func hasError(errs []error, substr string) bool {
	for _, e := range errs {
		if strings.Contains(e.Error(), substr) {
			return true
		}
	}
	return false
}

func TestBuildSingleSubscription(t *testing.T) {
	cfg := &config.Config{
		Providers:     []config.ComponentConfig{csvProvider("binance_csv")},
		Subscriptions: []config.SubscriptionConfig{{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "binance_csv"}},
		Engine:        config.EngineConfig{Type: "data_logger"},
	}
	eng, errs := build(cfg, testLogger())
	if len(errs) != 0 {
		t.Fatalf("build errors: %v", errs)
	}
	if eng == nil {
		t.Fatal("expected a constructed engine")
	}
}

func TestBuildMultiSubscription(t *testing.T) {
	cfg := &config.Config{
		Providers: []config.ComponentConfig{csvProvider("btcusdt_1m"), csvProvider("btcusdt_1h")},
		Subscriptions: []config.SubscriptionConfig{
			{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1m, Provider: "btcusdt_1m"},
			{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btcusdt_1h"},
		},
		Engine: config.EngineConfig{Type: "data_logger"},
	}
	eng, errs := build(cfg, testLogger())
	if len(errs) != 0 {
		t.Fatalf("build errors: %v", errs)
	}
	if eng == nil {
		t.Fatal("expected a constructed engine for a multi-subscription config")
	}
}

func TestBuildUnresolvedSubscriptionProvider(t *testing.T) {
	cfg := &config.Config{
		Providers:     []config.ComponentConfig{csvProvider("binance_csv")},
		Subscriptions: []config.SubscriptionConfig{{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "ghost"}},
		Engine:        config.EngineConfig{Type: "data_logger"},
	}
	_, errs := build(cfg, testLogger())
	if !hasError(errs, `references provider "ghost"`) {
		t.Fatalf("expected an unresolved-provider error, got: %v", errs)
	}
}

func TestBuildDataLoggerAcceptsDerivations(t *testing.T) {
	cfg := &config.Config{
		Providers: []config.ComponentConfig{csvProvider("binance_csv")},
		Subscriptions: []config.SubscriptionConfig{{Symbol: "BTCUSDT", Timeframe: proto.Timeframe5m, Provider: "binance_csv",
			Derive: proto.NewTimeframeDerivationSet(proto.Timeframe1h)}},
		Engine: config.EngineConfig{Type: "data_logger"},
	}
	eng, errs := build(cfg, testLogger())
	if len(errs) > 0 || eng == nil {
		t.Fatalf("expected data_logger to build with derivations, got: %v", errs)
	}
}

// TestBuildReportsExpandErrors covers the feature graph's errors reaching build through the engine's
// factory, a variant configured twice across entries or within one, each its own error.
func TestBuildReportsExpandErrors(t *testing.T) {
	period := func(p int) map[string]any { return map[string]any{"period": p} }
	cfg := &config.Config{
		Providers:     []config.ComponentConfig{csvProvider("binance_csv")},
		Subscriptions: []config.SubscriptionConfig{{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "binance_csv"}},
		Features: []config.FeatureConfig{
			{Type: "rsi", Variants: []map[string]any{period(14)}},
			{Type: "rsi", Variants: []map[string]any{period(14)}},
			{Type: "sma", Variants: []map[string]any{period(20), period(20)}},
		},
		Engine: config.EngineConfig{Type: "data_logger"},
	}
	eng, errs := build(cfg, testLogger())

	got := make([]string, len(errs))
	for i, err := range errs {
		got[i] = err.Error()
	}
	want := []string{
		`engine "data_logger": features: rsi_14 is configured twice`,
		`engine "data_logger": features: sma_20 is configured twice`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("errors %q, want %q", got, want)
	}
	if eng != nil {
		t.Error("expected no engine")
	}
}

// TestBuildReportsExporterAndEngineErrors covers a failed exporter: the engine is still built,
// without it, so its own option errors are reported in the same pass.
func TestBuildReportsExporterAndEngineErrors(t *testing.T) {
	cfg := &config.Config{
		Providers:     []config.ComponentConfig{csvProvider("binance_csv")},
		Subscriptions: []config.SubscriptionConfig{{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "binance_csv"}},
		Engine: config.EngineConfig{
			Type:     "data_logger",
			Exporter: map[string]any{"type": "ghost_exporter"},
			Options:  map[string]any{"limit": float64(-1)},
		},
	}
	eng, errs := build(cfg, testLogger())
	for _, want := range []string{
		`exporter "ghost_exporter" not registered`,
		`engine "data_logger": limit must not be negative`,
	} {
		if !hasError(errs, want) {
			t.Errorf("missing error %q, got: %v", want, errs)
		}
	}
	if eng != nil {
		t.Error("expected no engine")
	}
}

func TestReportErrorsSplitsJoined(t *testing.T) {
	var out bytes.Buffer
	log := logger.NewLogger(logger.LoggerConfig{Level: "debug", Output: &out})
	reportErrors(log, "c.json", []error{errors.Join(errors.New("first"), errors.New("second")), errors.New("third")})

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	want := []string{"c.json: first", "c.json: second", "c.json: third", "c.json: 3 config error(s)"}
	if len(lines) != len(want) {
		t.Fatalf("got %d lines, want %d:\n%s", len(lines), len(want), out.String())
	}
	for i, w := range want {
		if !strings.Contains(lines[i], w) {
			t.Errorf("line %d = %s, want it to contain %q", i, lines[i], w)
		}
	}
}

func TestParts(t *testing.T) {
	first, second := errors.New("first"), errors.New("second")
	if got := parts(errors.Join(first, second)); len(got) != 2 || got[0] != first || got[1] != second {
		t.Errorf("parts of a joined error = %v, want [first second]", got)
	}
	if got := parts(first); len(got) != 1 || got[0] != first {
		t.Errorf("parts of a plain error = %v, want [first]", got)
	}
}

func TestBuildReportsUniverseErrors(t *testing.T) {
	cfg := &config.Config{
		Providers: []config.ComponentConfig{csvProvider("binance_csv")},
		Features:  []config.FeatureConfig{{Type: "ghost_feature", Universe: "btc"}},
		Universes: []config.UniverseConfig{
			rulesUniverse("btc", map[string]any{"references": []string{"BTCUSDT:1h:ghost"}}),
		},
		Subscriptions: []config.SubscriptionConfig{{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "binance_csv"}},
		Engine:        config.EngineConfig{Type: "data_logger"},
	}
	_, errs := build(cfg, testLogger())
	for _, want := range []string{
		`universe "btc": rules[0].references[0]: no stream has ID "BTCUSDT:1h:ghost"`,
		`feature "ghost_feature" not registered`,
	} {
		if !hasError(errs, want) {
			t.Errorf("missing error %q, got: %v", want, errs)
		}
	}
}

var update = flag.Bool("update", false, "rewrite the golden manifest")

// errorLines are the messages of the error lines a logger wrote to out as JSON.
func errorLines(t *testing.T, out *bytes.Buffer) []string {
	t.Helper()
	var msgs []string
	for line := range strings.Lines(out.String()) {
		var l struct{ Level, Message string }
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if l.Level == "error" {
			msgs = append(msgs, l.Message)
		}
	}
	return msgs
}

// TestDescribe covers --describe over the fixture config: the manifest written matches the golden.
// -update rewrites the golden.
func TestDescribe(t *testing.T) {
	const golden = "testdata/describe.manifest.json"
	path := filepath.Join(t.TempDir(), "manifests", "describe.manifest.json")
	var out bytes.Buffer
	log := logger.NewLogger(logger.LoggerConfig{Level: "info", Output: &out})
	if code := run([]string{"--config", "testdata/describe.json", "--describe", path}, log); code != 0 {
		t.Fatalf("run = %d, want 0; log:\n%s", code, out.String())
	}

	if fi, err := os.Stat(path); err != nil {
		t.Fatal(err)
	} else if fi.Mode().Perm() != 0o600 {
		t.Errorf("manifest mode %v, want 0600", fi.Mode().Perm())
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if *update {
		if err := os.WriteFile(golden, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("manifest differs from %s (rerun with -update to accept):\n%s", golden, got)
	}
}

// TestDescribeInvalidConfig covers --describe over an invalid config: its errors reported as
// --validate-only reports them, exit code 1 and no file written.
func TestDescribeInvalidConfig(t *testing.T) {
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config.json")
	body := `{
  "providers": [{ "type": "binance_csv", "file": "x.csv" }],
  "subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "ghost" }],
  "engine": { "type": "data_logger" }
}`
	if err := os.WriteFile(cfg, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}

	logs := make(map[string][]string)
	path := filepath.Join(dir, "m.json")
	for _, flags := range [][]string{{"--describe", path}, {"--validate-only"}} {
		var out bytes.Buffer
		log := logger.NewLogger(logger.LoggerConfig{Level: "info", Output: &out})
		if code := run(append([]string{"--config", cfg}, flags...), log); code != 1 {
			t.Errorf("%s: run = %d, want 1", flags[0], code)
		}
		logs[flags[0]] = errorLines(t, &out)
	}

	if d, v := logs["--describe"], logs["--validate-only"]; !slices.Equal(d, v) || !hasLine(d, `references provider "ghost"`) {
		t.Errorf("--describe errors %q, want --validate-only's %q, naming the ghost provider", d, v)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("manifest written: stat err %v", err)
	}
}

// hasLine reports whether a line contains substr.
func hasLine(lines []string, substr string) bool {
	return slices.ContainsFunc(lines, func(l string) bool { return strings.Contains(l, substr) })
}
