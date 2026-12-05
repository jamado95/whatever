package exporter

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"
)

// returns is a struct value as a feature returns one.
type returns struct {
	Simple float64 `json:"simple"`
	Log    float64 `json:"log"`
}

func newJSONLV2(t *testing.T, dir string) proto.ExporterV2 {
	t.Helper()
	e, err := reg.ExportersV2.Create(JSONLExporterID,
		map[string]any{"type": JSONLExporterID, "output_dir": dir, "_engine": "eng"})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

/*
TestJSONLExporterV2 covers the row record: one line per row, its sections in order, a struct value
and a pair feature's object keyed by the other stream, features {} when nil, nothing kept from the
row's maps after Export, and one file named after the engine and the first and last close.
*/
func TestJSONLExporterV2(t *testing.T) {
	dir := t.TempDir()
	e := newJSONLV2(t, dir)
	if err := e.Export(proto.Row{}); err == nil {
		t.Error("Export before Init: no error")
	}
	if err := e.Init(); err != nil {
		t.Fatal(err)
	}

	sub := proto.Subscription{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"}
	features := map[string]any{
		"x":    1.5,
		"r":    returns{Simple: 0.1, Log: 0.09},
		"corr": map[string]any{"ETHUSDT:1h:eth_1h": 0.5},
	}
	rows := []proto.Row{
		{Sub: sub, Candle: proto.Candle{CloseTs: 100, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10}, Features: features},
		{Sub: sub, Candle: proto.Candle{CloseTs: 200, Open: 1.5, High: 1.5, Low: 1.5, Close: 1.5}},
	}
	for _, r := range rows {
		if err := e.Export(r); err != nil {
			t.Fatal(err)
		}
		clear(features)
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "eng_100_200.jsonl" {
		t.Fatalf("files = %v, want eng_100_200.jsonl only", entries)
	}
	b, err := os.ReadFile(filepath.Join(dir, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`{"stream":"BTCUSDT:1h:btc_1h","symbol":"BTCUSDT","timeframe":"1h","timestamp":100,` +
			`"open":1,"high":2,"low":0.5,"close":1.5,"volume":10,` +
			`"features":{"corr":{"ETHUSDT:1h:eth_1h":0.5},"r":{"simple":0.1,"log":0.09},"x":1.5}}`,
		`{"stream":"BTCUSDT:1h:btc_1h","symbol":"BTCUSDT","timeframe":"1h","timestamp":200,` +
			`"open":1.5,"high":1.5,"low":1.5,"close":1.5,"volume":0,"features":{}}`,
	}
	got := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	if len(got) != len(want) {
		t.Fatalf("%d lines, want %d:\n%s", len(got), len(want), b)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("line %d:\n got %s\nwant %s", i, got[i], want[i])
		}
	}
}
