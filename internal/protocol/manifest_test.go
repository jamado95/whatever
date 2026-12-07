package proto

import (
	"encoding/json"
	"testing"
)

// TestManifestJSON covers the manifest's field names, and its config embedded as JSON, not base64.
func TestManifestJSON(t *testing.T) {
	m := Manifest{
		Version: ManifestVersion,
		Config:  json.RawMessage(`{"engine": {"type": "data_logger"}}`),
		Engine: EngineDescription{
			Type:     "data_logger",
			Options:  map[string]any{"limit": 10},
			Lookback: 3,
			StrideMs: 300000,
			Streams: []StreamDescription{{ID: "BTCUSDT:5m:p", Symbol: "BTCUSDT", Timeframe: Timeframe5m,
				Provider: "p", Kind: StreamDirect, Period: 1, Window: 1}},
			Universes: map[string]UniverseDescription{"u": {Name: "u", Streams: []string{"BTCUSDT:5m:p"}}},
			Features: map[string]FeatureDescription{"returns_1": {ID: "returns_1", Type: "returns",
				Variant: "returns_1", Lookback: 2, Streams: []string{"BTCUSDT:5m:p"},
				Value: ValueDescription{Kind: "struct", Fields: []string{"simple", "log"}}}},
		},
	}

	b, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	want := `{"version":1,"config":{"engine":{"type":"data_logger"}},"engine":{"type":"data_logger",` +
		`"options":{"limit":10},"lookback":3,"stride_ms":300000,"streams":[{"id":"BTCUSDT:5m:p",` +
		`"symbol":"BTCUSDT","timeframe":"5m","provider":"p","kind":"direct","source":"","period":1,` +
		`"window":1}],"universes":{"u":{"name":"u","streams":["BTCUSDT:5m:p"],"pairs":null}},` +
		`"features":{"returns_1":{"id":"returns_1","type":"returns","variant":"returns_1",` +
		`"universe":"","pair":false,"lookback":2,"value":{"kind":"struct","fields":["simple","log"]},` +
		`"streams":["BTCUSDT:5m:p"]}}}}`
	if string(b) != want {
		t.Errorf("manifest:\n%s\nwant:\n%s", b, want)
	}
}

// TestManifestEncode covers the file form: indented by two spaces, newline-terminated.
func TestManifestEncode(t *testing.T) {
	m := Manifest{Version: ManifestVersion, Config: json.RawMessage(`{"a":1}`),
		Engine: EngineDescription{Type: "e", Lookback: 1}}
	b, err := m.Encode()
	if err != nil {
		t.Fatal(err)
	}
	want := `{
  "version": 1,
  "config": {
    "a": 1
  },
  "engine": {
    "type": "e",
    "options": null,
    "lookback": 1,
    "stride_ms": 0,
    "streams": null,
    "universes": null,
    "features": null
  }
}
`
	if string(b) != want {
		t.Errorf("Encode:\n%s\nwant:\n%s", b, want)
	}
}
