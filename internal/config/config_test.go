package config

import (
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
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
  "data": [{ "name": "binance", "provider": { "type": "binance_csv", "file": "x.csv" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] }],
  "features": [],
  "engine": { "type": "data_logger" }
}`

// dataConfig is a valid config around a data block.
func dataConfig(data string) string {
	return `{ "data": ` + data + `, "engine": { "type": "data_logger" } }`
}

// TestLoadData covers a full entry: the provider block's type apart from its options, the lists in
// order, and derive per direct timeframe.
func TestLoadData(t *testing.T) {
	body := dataConfig(`[{
      "name": "binance",
      "provider": { "type": "binance_csv", "file": "./{symbol}-{timeframe}.csv" },
      "symbol": ["BTCUSDT", "ETHUSDT"],
      "timeframe": ["5m", "1h", "1d"],
      "derive": { "5m": ["1h", "1d"], "1h": ["1d"] }
    }]`)
	cfg, err := Load(writeConfig(t, body))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	d := cfg.Data[0]
	if d.Name != "binance" || d.Provider.Type != "binance_csv" {
		t.Errorf("name, type = %q, %q; want binance, binance_csv", d.Name, d.Provider.Type)
	}
	if want := map[string]any{"file": "./{symbol}-{timeframe}.csv"}; !maps.Equal(d.Provider.Opts, want) {
		t.Errorf("provider options = %v, want %v", d.Provider.Opts, want)
	}
	if !slices.Equal(d.Symbol, []string{"BTCUSDT", "ETHUSDT"}) ||
		!slices.Equal(d.Timeframe, []proto.Timeframe{proto.Timeframe5m, proto.Timeframe1h, proto.Timeframe1d}) {
		t.Errorf("lists = %v %v, want them as written", d.Symbol, d.Timeframe)
	}
	want := map[proto.Timeframe]proto.TimeframeDerivationSet{
		proto.Timeframe5m: proto.NewTimeframeDerivationSet(proto.Timeframe1h, proto.Timeframe1d),
		proto.Timeframe1h: proto.NewTimeframeDerivationSet(proto.Timeframe1d),
	}
	if !maps.Equal(d.Derive, want) {
		t.Errorf("derive = %v, want %v", d.Derive, want)
	}
}

// TestProviderBlockKeysLeftToFactory covers type as the provider block's only reserved key: name and
// disabled are its factory's to reject.
func TestProviderBlockKeysLeftToFactory(t *testing.T) {
	body := dataConfig(`[{ "name": "b", "provider": { "type": "binance_csv", "name": "p", "disabled": true },
      "symbol": ["BTCUSDT"], "timeframe": ["1h"] }]`)
	cfg, err := Load(writeConfig(t, body))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if want := map[string]any{"name": "p", "disabled": true}; !maps.Equal(cfg.Data[0].Provider.Opts, want) {
		t.Errorf("provider options = %v, want %v", cfg.Data[0].Provider.Opts, want)
	}
}

// TestLoadKeepsRaw covers Raw: the file's bytes unchanged, whitespace and key order included.
func TestLoadKeepsRaw(t *testing.T) {
	body := "{\"engine\":{\"type\":\"data_logger\"},\n\n  \"data\": [{ \"name\": \"b\", \"provider\": " +
		"{ \"type\": \"binance_csv\" }, \"symbol\": [\"BTCUSDT\"], \"timeframe\": [\"1h\"] }]}\n"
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

// TestRetiredBlocksRejected covers blocks and keys the config no longer has: each is an unknown field.
func TestRetiredBlocksRejected(t *testing.T) {
	for block, field := range map[string]string{
		`"strategies": [{ "type": "pairs" }],`:                                                  "strategies",
		`"engine": { "type": "data_logger", "strategies": [] },`:                                "strategies",
		`"providers": [{ "type": "binance_csv", "file": "x.csv" }],`:                            "providers",
		`"subscriptions": [{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "binance" }],`: "subscriptions",
		`"universes": [{ "name": "u", "type": "rules", "rules": [{}] }],`:                       "universes",
		`"features": [{ "type": "rsi", "universe": "u" }],`:                                     "universe",
	} {
		body := `{
      "data": [{ "name": "b", "provider": { "type": "binance_csv" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] }],
      ` + block + `
      "features": []
    }`
		_, err := Load(writeConfig(t, body))
		if err == nil || !strings.Contains(err.Error(), `unknown field "`+field+`"`) {
			t.Errorf("%s: %v, want an unknown-field error", block, err)
		}
	}
}

func TestEngineProviderKeyRejected(t *testing.T) {
	body := `{
      "data": [{ "name": "b", "provider": { "type": "binance_csv" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] }],
      "engine": { "type": "data_logger", "provider": "binance_csv" }
    }`
	_, err := Load(writeConfig(t, body))
	if err == nil || !strings.Contains(err.Error(), "provider") {
		t.Fatalf("expected engine.provider to be rejected as an unknown field, got: %v", err)
	}
}

func TestDataErrors(t *testing.T) {
	cases := []struct {
		name string
		data string
		want []string
	}{
		{"no entries", `[]`, []string{"data: at least one entry is required"}},
		{"names: missing, reserved, duplicate", `[
          { "provider": { "type": "t" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] },
          { "name": "derived_x", "provider": { "type": "t" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] },
          { "name": "b", "provider": { "type": "t" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] },
          { "name": "b", "provider": { "type": "t" }, "symbol": ["ETHUSDT"], "timeframe": ["1h"] }]`,
			[]string{
				"data[0]: missing required 'name' field",
				`data[1] (derived_x): name must not start with "derived_"`,
				`data[3] (b): duplicate name "b"`,
			}},
		{"a provider without type", `[
          { "name": "a", "provider": { "file": "x.csv" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] },
          { "name": "b", "symbol": ["BTCUSDT"], "timeframe": ["1h"] }]`,
			[]string{
				"data[0] (a).provider: missing required 'type' field",
				"data[1] (b).provider: missing required 'type' field",
			}},
		{"lists: absent, empty, empty and repeated values", `[
          { "name": "a", "provider": { "type": "t" }, "timeframe": [] },
          { "name": "b", "provider": { "type": "t" }, "symbol": ["BTCUSDT", "", "BTCUSDT"], "timeframe": ["1h", "1h"] }]`,
			[]string{
				"data[0] (a).symbol: at least one value is required",
				"data[0] (a).timeframe: at least one value is required",
				"data[1] (b).symbol[1]: empty value",
				`data[1] (b).symbol[2]: repeated value "BTCUSDT"`,
				`data[1] (b).timeframe[1]: repeated value "1h"`,
			}},
		{"invalid globs among valid ones", `[{ "name": "a", "provider": { "type": "t" }, "symbol": ["*USDT", "[A", "[A]X", "BTC[]"], "timeframe": ["1h"] }]`,
			[]string{
				`data[0] (a).symbol[1]: invalid glob "[A"`,
				`data[0] (a).symbol[3]: invalid glob "BTC[]"`,
			}},
		{"derive: keys outside the timeframes, windows not coarser", `[{ "name": "a", "provider": { "type": "t" },
          "symbol": ["BTCUSDT"], "timeframe": ["5m", "1h"], "derive": { "1hr": ["1d"], "1d": [], "1h": ["5m", "1h", "1d"] } }]`,
			[]string{
				`data[0] (a).derive: "1d" is not one of the entry's timeframes`,
				`data[0] (a).derive: "1hr" is not one of the entry's timeframes`,
				`data[0] (a).derive.1h: "5m" must be coarser than "1h"`,
				`data[0] (a).derive.1h: "1h" must be coarser than "1h"`,
			}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, dataConfig(tc.data)))
			if err == nil {
				t.Fatal("Load succeeded, want errors")
			}
			wantErrs(t, err.(interface{ Unwrap() []error }).Unwrap(), tc.want...)
		})
	}
}

/*
TestDirects covers a data entry's streams over its provider's assets: each asset a glob matches at one
of the entry's timeframes, once, named by the entry; a glob matching nothing at every timeframe an
error, at some a warning, both naming those timeframes, all reported together.
*/
func TestDirects(t *testing.T) {
	const m5, h1, d1 = proto.Timeframe5m, proto.Timeframe1h, proto.Timeframe1d
	assets := []proto.Asset{
		{Symbol: "BTCUSDT", Timeframe: m5}, {Symbol: "ETHUSDT", Timeframe: m5}, {Symbol: "ETHBTC", Timeframe: m5},
		{Symbol: "BTCUSDT", Timeframe: h1}, {Symbol: "ETHUSDT", Timeframe: h1},
		{Symbol: "BTCUSDT", Timeframe: d1},
	}
	tests := []struct {
		name       string
		symbols    []string
		timeframes []proto.Timeframe
		want       []string // stream IDs
		warnings   []string
		errs       []string
	}{
		{"a literal", []string{"BTCUSDT"}, []proto.Timeframe{m5, h1},
			[]string{"BTCUSDT:5m:e", "BTCUSDT:1h:e"}, nil, nil},
		{"a glob", []string{"*USDT"}, []proto.Timeframe{h1},
			[]string{"BTCUSDT:1h:e", "ETHUSDT:1h:e"}, nil, nil},
		{"overlapping globs", []string{"BTC*", "*USDT", "ETHUSDT"}, []proto.Timeframe{h1},
			[]string{"BTCUSDT:1h:e", "ETHUSDT:1h:e"}, nil, nil},
		{"a glob one symbol meets at a timeframe", []string{"*USDT"}, []proto.Timeframe{h1, d1},
			[]string{"BTCUSDT:1h:e", "ETHUSDT:1h:e", "BTCUSDT:1d:e"}, nil, nil},
		{"nothing at some timeframes", []string{"BTCUSDT", "ETHBTC"}, []proto.Timeframe{m5, h1, d1},
			[]string{"BTCUSDT:5m:e", "BTCUSDT:1h:e", "BTCUSDT:1d:e", "ETHBTC:5m:e"},
			[]string{`at.symbol[1]: "ETHBTC" matches no asset at [1h 1d], skipped`}, nil},
		{"nothing at every timeframe", []string{"SOL*", "BTCUSDT", "ETHUSDT", "ETHBTC"}, []proto.Timeframe{h1, d1},
			[]string{"BTCUSDT:1h:e", "BTCUSDT:1d:e", "ETHUSDT:1h:e"},
			[]string{`at.symbol[2]: "ETHUSDT" matches no asset at [1d], skipped`},
			[]string{
				`at.symbol[0]: "SOL*" matches no asset at [1h 1d]`,
				`at.symbol[3]: "ETHBTC" matches no asset at [1h 1d]`,
			}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := DataConfig{Name: "e", Symbol: tc.symbols, Timeframe: tc.timeframes}
			directs, warnings, errs := d.Directs("at", assets)

			var ids []string
			for _, s := range directs {
				ids = append(ids, s.ID())
			}
			if !slices.Equal(ids, tc.want) {
				t.Errorf("streams %q, want %q", ids, tc.want)
			}
			if !slices.Equal(warnings, tc.warnings) {
				t.Errorf("warnings %q, want %q", warnings, tc.warnings)
			}
			wantErrs(t, errs, tc.errs...)
		})
	}
}

// featuresConfig is a valid config around a features block.
func featuresConfig(features string) string {
	return strings.Replace(validConfig, `"features": []`, `"features": `+features, 1)
}

// TestLoadRules covers an entry's rules: decoded in order, none when absent or null, and a disabled
// entry's left unread.
func TestLoadRules(t *testing.T) {
	cfg, err := Load(writeConfig(t, featuresConfig(`[
      { "type": "corr", "rules": [{ "pairs": "*", "timeframe": ["5m"] }, { "references": ["BTCUSDT:1h:binance"] }] },
      { "type": "rsi" },
      { "type": "sma", "rules": null },
      { "type": "ema", "disabled": true, "rules": [{ "refrences": [] }] }
    ]`)))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	want := []Rule{
		{Timeframe: []proto.Timeframe{proto.Timeframe5m}, Pairs: &Pairs{All: true}},
		{References: []string{"BTCUSDT:1h:binance"}},
	}
	if got := cfg.Features[0].Rules; !reflect.DeepEqual(got, want) {
		t.Errorf("rules = %+v, want %+v", got, want)
	}
	for _, f := range cfg.Features[1:] {
		if f.Rules != nil {
			t.Errorf("%s: rules = %+v, want none", f.Type, f.Rules)
		}
	}
}

// TestLoadRulesErrors covers the bad rules of every entry reported in one pass, by path, an empty list
// among them.
func TestLoadRulesErrors(t *testing.T) {
	_, err := Load(writeConfig(t, featuresConfig(`[
      { "type": "corr", "rules": [{ "refrences": ["BTCUSDT:1h:binance"] }, {}, { "symbol": [] }] },
      { "type": "rsi", "rules": [{ "provider": ["binance"] }] },
      { "type": "sma", "rules": [] }
    ]`)))
	if err == nil {
		t.Fatal("Load succeeded, want errors")
	}
	wantErrs(t, err.(interface{ Unwrap() []error }).Unwrap(),
		`features[0] (corr).rules[0]: json: unknown field "refrences"`,
		"features[0] (corr).rules[2].symbol: at least one value is required",
		`features[1] (rsi).rules[0]: json: unknown field "provider"`,
		"features[2] (sma).rules: at least one rule is required")
}

// TestValidateCollectsErrors covers Load's checks reported together, in block order.
func TestValidateCollectsErrors(t *testing.T) {
	body := `{
      "data": [
        { "name": "p", "provider": { "type": "binance_csv" }, "symbol": ["BTCUSDT"], "timeframe": ["1h"] },
        { "name": "p", "provider": {}, "symbol": ["BTCUSDT"], "timeframe": ["1h"], "derive": { "1h": ["5m"] } }
      ],
      "features": [{ "type": "", "rules": [{ "kind": [] }] }],
      "engine": {}
    }`
	_, err := Load(writeConfig(t, body))
	if err == nil {
		t.Fatal("Load succeeded, want errors")
	}
	wantErrs(t, err.(interface{ Unwrap() []error }).Unwrap(),
		"features[0]: missing required 'type' field",
		"features[0].rules[0].kind: at least one value is required",
		"data[1] (p).provider: missing required 'type' field",
		`data[1] (p).derive.1h: "5m" must be coarser than "1h"`,
		`data[1] (p): duplicate name "p"`,
		"engine: missing required 'type' field")
}
