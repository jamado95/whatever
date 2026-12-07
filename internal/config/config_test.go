package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	proto "whatever/internal/protocol"
)

// wantErrs fails unless errs are exactly one per want, in order, each containing it.
func wantErrs(t *testing.T, errs []error, want ...string) {
	t.Helper()
	if len(errs) != len(want) {
		t.Fatalf("got %d errors %v, want %d %q", len(errs), errs, len(want), want)
	}
	for i, err := range errs {
		if !strings.Contains(err.Error(), want[i]) {
			t.Errorf("error %d = %q, want it to contain %q", i, err, want[i])
		}
	}
}

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

const validConfig = `{
  "providers": [{ "type": "binance_csv", "file": "x.csv" }],
  "features": [],
  "subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "binance_csv" }],
  "engine": { "type": "data_logger" }
}`

func TestLoadSubscriptions(t *testing.T) {
	cfg, err := Load(writeConfig(t, validConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Subscriptions) != 1 {
		t.Fatalf("got %d subscriptions, want 1", len(cfg.Subscriptions))
	}
	s := cfg.Subscriptions[0]
	if s.Symbol != "BTCUSDT" || s.Timeframe != proto.Timeframe1h || s.Provider != "binance_csv" {
		t.Errorf("subscription = %+v, want BTCUSDT/1h/binance_csv", s)
	}
}

// TestLoadKeepsRaw covers Raw: the file's bytes unchanged, whitespace and key order included.
func TestLoadKeepsRaw(t *testing.T) {
	body := "{\"engine\":{\"type\":\"data_logger\"},\n\n  \"subscriptions\": [{ \"symbol\": \"BTCUSDT\", " +
		"\"timeframe\": \"1h\", \"provider\": \"binance_csv\" }]}\n"
	cfg, err := Load(writeConfig(t, body))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(cfg.Raw) != body {
		t.Errorf("Raw = %q, want %q", cfg.Raw, body)
	}
}

// TestLoadRejectsTrailingContent covers content after the config object: an error, since Raw must
// stay valid JSON; trailing whitespace is accepted.
func TestLoadRejectsTrailingContent(t *testing.T) {
	for _, tail := range []string{"\n// notes\n", "\n{}\n"} {
		if _, err := Load(writeConfig(t, validConfig+tail)); err == nil ||
			!strings.Contains(err.Error(), "content after the config object") {
			t.Errorf("tail %q: error %v, want content after the config object", tail, err)
		}
	}
	if _, err := Load(writeConfig(t, validConfig+"\n\n  \n")); err != nil {
		t.Errorf("trailing whitespace: %v", err)
	}
}

func TestSubscriptionID(t *testing.T) {
	s := proto.Subscription{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "binance_csv"}
	if got := s.ID(); got != "BTCUSDT:1h:binance_csv" {
		t.Errorf("ID() = %q, want BTCUSDT:1h:binance_csv", got)
	}
}

func TestProviderNameDefaultsToType(t *testing.T) {
	cfg, err := Load(writeConfig(t, validConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Providers[0].Name != "binance_csv" {
		t.Errorf("provider name = %q, want the type as default", cfg.Providers[0].Name)
	}
}

func TestProviderExplicitNameStrippedFromOpts(t *testing.T) {
	body := `{
      "providers": [{ "type": "binance_csv", "name": "primary", "file": "x.csv" }],
      "subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "primary" }],
      "engine": { "type": "data_logger" }
    }`
	cfg, err := Load(writeConfig(t, body))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Providers[0].Name != "primary" {
		t.Errorf("provider name = %q, want primary", cfg.Providers[0].Name)
	}
	if _, ok := cfg.Providers[0].Opts["name"]; ok {
		t.Error("'name' should be a reserved key, not left in Opts")
	}
	if _, ok := cfg.Providers[0].Opts["file"]; !ok {
		t.Error("'file' should remain in Opts for the factory")
	}
}

// TestStrategiesRejected covers the retired strategies blocks: each is an unknown field.
func TestStrategiesRejected(t *testing.T) {
	for _, block := range []string{
		`"strategies": [{ "type": "pairs" }],`,
		`"engine": { "type": "data_logger", "strategies": [] },`,
	} {
		body := `{
      "providers": [{ "type": "binance_csv", "file": "x.csv" }],
      "subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "binance_csv" }],
      ` + block + `
      "features": []
    }`
		_, err := Load(writeConfig(t, body))
		if err == nil || !strings.Contains(err.Error(), `unknown field "strategies"`) {
			t.Errorf("%s: %v, want an unknown-field error", block, err)
		}
	}
}

func TestEngineProviderKeyRejected(t *testing.T) {
	body := `{
      "providers": [{ "type": "binance_csv", "file": "x.csv" }],
      "subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "binance_csv" }],
      "engine": { "type": "data_logger", "provider": "binance_csv" }
    }`
	_, err := Load(writeConfig(t, body))
	if err == nil || !strings.Contains(err.Error(), "provider") {
		t.Fatalf("expected engine.provider to be rejected as an unknown field, got: %v", err)
	}
}

func TestNoSubscriptionsRejected(t *testing.T) {
	body := `{
      "providers": [{ "type": "binance_csv", "file": "x.csv" }],
      "subscriptions": [],
      "engine": { "type": "data_logger" }
    }`
	_, err := Load(writeConfig(t, body))
	if err == nil || !strings.Contains(err.Error(), "at least one subscription") {
		t.Fatalf("expected an empty-subscriptions error, got: %v", err)
	}
}

func TestLoadDerive(t *testing.T) {
	body := `{
      "providers": [{ "type": "binance_csv", "file": "x.csv" }],
      "subscriptions": [
        { "symbol": "BTCUSDT", "timeframe": "5m", "provider": "binance_csv", "derive": ["1h", "1d"] },
        { "symbol": "ETHUSDT", "timeframe": "5m", "provider": "binance_csv" }
      ],
      "engine": { "type": "data_logger" }
    }`
	cfg, err := Load(writeConfig(t, body))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got, want := cfg.Subscriptions[0].Derive, proto.NewTimeframeDerivationSet(proto.Timeframe1h, proto.Timeframe1d); got != want {
		t.Errorf("derive = %v, want %v", got.List(), want.List())
	}
	if got := cfg.Subscriptions[1].Derive; got != 0 {
		t.Errorf("absent derive = %v, want empty", got.List())
	}
}

func TestDerivedProviderPrefixRejected(t *testing.T) {
	body := `{
      "providers": [{ "type": "binance_csv", "name": "derived_x", "file": "x.csv" }],
      "subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "derived_x" }],
      "engine": { "type": "data_logger" }
    }`
	_, err := Load(writeConfig(t, body))
	if err == nil || !strings.Contains(err.Error(), "must not start with") {
		t.Fatalf("expected a reserved-prefix error, got: %v", err)
	}
}

// universeConfig is a valid config around a universes block and a features block.
func universeConfig(universes, features string) string {
	return `{
      "providers": [{ "type": "binance_csv", "file": "x.csv" }],
      "subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "binance_csv" }],
      "universes": ` + universes + `,
      "features": ` + features + `,
      "engine": { "type": "data_logger" }
    }`
}

func TestLoadUniverses(t *testing.T) {
	body := universeConfig(`[
      { "name": "usdt", "type": "rules", "rules": [{ "symbol": ["*USDT"], "kind": ["direct"] }] },
      { "name": "all_pairs", "type": "rules", "rules": [{ "pairs": "*" }] }
    ]`, `[{ "type": "rsi", "universe": "usdt" }]`)
	cfg, err := Load(writeConfig(t, body))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if len(cfg.Universes) != 2 {
		t.Fatalf("got %d universes, want 2", len(cfg.Universes))
	}
	for i, name := range []string{"usdt", "all_pairs"} {
		u := cfg.Universes[i]
		if u.Name != name || u.Type != "rules" {
			t.Errorf("universes[%d] = %s %s, want %s rules", i, u.Name, u.Type, name)
		}
		if _, ok := u.Opts["rules"]; !ok {
			t.Errorf("%s: 'rules' should remain in Opts for the factory", name)
		}
		for _, key := range []string{"name", "type"} {
			if _, ok := u.Opts[key]; ok {
				t.Errorf("%s: '%s' should be a reserved key, not left in Opts", name, key)
			}
		}
	}
	if cfg.Features[0].Universe != "usdt" {
		t.Errorf("feature universe = %q, want usdt", cfg.Features[0].Universe)
	}
}

// A universe's options are its type's: Load leaves a misspelt rule key to the factory.
func TestUniverseOptionsLeftToFactory(t *testing.T) {
	body := universeConfig(`[{ "name": "u", "type": "rules", "rules": [{ "refrences": ["BTCUSDT:1h:binance_csv"] }] }]`, `[]`)
	cfg, err := Load(writeConfig(t, body))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if _, ok := cfg.Universes[0].Opts["rules"]; !ok {
		t.Error("'rules' should remain in Opts for the factory")
	}
}

func TestUniverseNameNotString(t *testing.T) {
	body := universeConfig(`[{ "name": 3, "type": "rules", "rules": [{}] }]`, `[]`)
	_, err := Load(writeConfig(t, body))
	if err == nil || !strings.Contains(err.Error(), "universe 'name' must be a string") {
		t.Fatalf("expected a non-string name to fail the parse, got: %v", err)
	}
}

func TestUniverseErrors(t *testing.T) {
	cases := []struct {
		name      string
		universes string
		features  string
		want      []string
	}{
		{"empty and duplicate names",
			`[{ "type": "rules" }, { "name": "u", "type": "rules" }, { "name": "u", "type": "rules" }]`, `[]`,
			[]string{"universes[0]: missing required 'name' field", `universes[2]: duplicate universe name "u"`}},
		{"a missing type", `[{ "name": "u", "rules": [{}] }, { "type": "", "rules": [{}] }]`, `[]`,
			[]string{
				"universes[0] (u): missing required 'type' field",
				"universes[1]: missing required 'name' field",
				"universes[1]: missing required 'type' field",
			}},
		{"an unknown universe on an enabled feature",
			`[]`, `[{ "type": "rsi", "universe": "usdt" }, { "type": "ema", "universe": "usdt", "disabled": true }]`,
			[]string{`features[0] (rsi): unknown universe "usdt"`}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, universeConfig(tc.universes, tc.features)))
			if err == nil {
				t.Fatal("Load succeeded, want errors")
			}
			wantErrs(t, err.(interface{ Unwrap() []error }).Unwrap(), tc.want...)
		})
	}
}

// TestValidateCollectsErrors covers Load's checks reported together; subscriptions are checked when
// built, so its invalid ones are not reported here.
func TestValidateCollectsErrors(t *testing.T) {
	body := `{
      "providers": [
        { "type": "binance_csv", "name": "p", "file": "x.csv" },
        { "type": "binance_csv", "name": "p", "file": "y.csv" }
      ],
      "features": [{ "type": "" }],
      "universes": [{ "name": "u", "rules": [{ "kind": [] }] }],
      "subscriptions": [
        { "symbol": "BTCUSDT", "timeframe": "1h" },
        { "symbol": "BTCUSDT", "timeframe": "1h", "provider": "p", "derive": ["5m"] }
      ],
      "engine": {}
    }`
	_, err := Load(writeConfig(t, body))
	if err == nil {
		t.Fatal("Load succeeded, want errors")
	}
	wantErrs(t, err.(interface{ Unwrap() []error }).Unwrap(),
		"features[0]: missing required 'type' field",
		`providers[1]: duplicate provider name "p"`,
		"universes[0] (u): missing required 'type' field",
		"engine: missing required 'type' field")
}
