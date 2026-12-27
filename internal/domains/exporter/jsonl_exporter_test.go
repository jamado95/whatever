package exporter

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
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

func newJSONL(t *testing.T, dir string) proto.Exporter {
	t.Helper()
	e, err := reg.Exporters.Create(JSONLExporterID,
		map[string]any{"type": JSONLExporterID, "output_dir": dir, "_engine": "eng"})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

/*
TestJSONLExporter covers the row record: one line per row, its sections in order, a struct value
and a pair feature's object keyed by the other stream, features {} when nil, nothing kept from the
row's maps after Export, and one file named after the engine and the first and last close.
*/
func TestJSONLExporter(t *testing.T) {
	dir := t.TempDir()
	e := newJSONL(t, dir)
	if err := e.Export(proto.Row{}); err == nil {
		t.Error("Export before Init: no error")
	}
	if err := e.Init(); err != nil {
		t.Fatal(err)
	}

	st := proto.Stream{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"}
	features := map[string]any{
		"x":    1.5,
		"r":    returns{Simple: 0.1, Log: 0.09},
		"corr": map[string]any{"ETHUSDT:1h:eth_1h": 0.5},
	}
	rows := []proto.Row{
		{Stream: st, Candle: proto.Candle{CloseTs: 100, Open: 1, High: 2, Low: 0.5, Close: 1.5, Volume: 10}, Features: features},
		{Stream: st, Candle: proto.Candle{CloseTs: 200, Open: 1.5, High: 1.5, Low: 1.5, Close: 1.5}},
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

/*
TestJSONLExporterManifest covers the manifest beside the rows: under their base name, decoding to
what was stored, its config compared as JSON since it is re-indented; and no file without a row
exported, the temp file removed, nor after Manifest and Close without Init. TestJSONLExporter covers no manifest file without Manifest.
*/
func TestJSONLExporterManifest(t *testing.T) {
	m := proto.Manifest{
		Version: proto.ManifestVersion,
		Config:  json.RawMessage(`{"engine": {"type": "eng"}}`),
		Engine: proto.EngineDescription{
			Type:     "eng",
			Options:  map[string]any{"limit": float64(5)},
			Lookback: 2,
			StrideMs: 3_600_000,
			Streams: []proto.StreamDescription{{ID: "BTCUSDT:1h:btc_1h", Symbol: "BTCUSDT",
				Timeframe: proto.Timeframe1h, Provider: "btc_1h", Kind: proto.StreamDirect, Period: 1, Window: 1}},
		},
	}

	t.Run("beside the rows", func(t *testing.T) {
		dir := t.TempDir()
		e := newJSONL(t, dir)
		e.Manifest(m)
		if err := e.Init(); err != nil {
			t.Fatal(err)
		}
		st := proto.Stream{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "btc_1h"}
		for _, ts := range []int64{100, 200} {
			if err := e.Export(proto.Row{Stream: st, Candle: proto.Candle{CloseTs: ts}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}

		var names []string
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, en := range entries {
			names = append(names, en.Name())
		}
		if want := []string{"eng_100_200.jsonl", "eng_100_200.manifest.json"}; !slices.Equal(names, want) {
			t.Fatalf("files = %v, want %v", names, want)
		}

		if fi, err := os.Stat(filepath.Join(dir, "eng_100_200.manifest.json")); err != nil {
			t.Fatal(err)
		} else if fi.Mode().Perm() != 0o600 {
			t.Errorf("manifest mode %v, want 0600", fi.Mode().Perm())
		}
		b, err := os.ReadFile(filepath.Join(dir, "eng_100_200.manifest.json"))
		if err != nil {
			t.Fatal(err)
		}
		var got proto.Manifest
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		var gotCfg, wantCfg any
		if err := json.Unmarshal(got.Config, &gotCfg); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(m.Config, &wantCfg); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(gotCfg, wantCfg) {
			t.Errorf("config = %v, want %v", gotCfg, wantCfg)
		}
		want := m
		got.Config, want.Config = nil, nil
		if !reflect.DeepEqual(got, want) {
			t.Errorf("manifest = %+v, want %+v", got, want)
		}
	})

	t.Run("not without a row", func(t *testing.T) {
		dir := t.TempDir()
		e := newJSONL(t, dir)
		e.Manifest(m)
		if err := e.Init(); err != nil {
			t.Fatal(err)
		}
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("files = %v (err %v), want none, the temp file removed", entries, err)
		}
	})

	t.Run("not without Init", func(t *testing.T) {
		dir := t.TempDir()
		e := newJSONL(t, dir)
		e.Manifest(m)
		if err := e.Close(); err != nil {
			t.Fatal(err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Errorf("files = %v (err %v), want none", entries, err)
		}
	})
}

/*
TestJSONLExporterCheck covers output_dir before a run: a directory, or a missing one under a directory,
that files can be created in passes, creating nothing; one that is read-only, under a read-only one, or
a file is an error naming it.
*/
func TestJSONLExporterCheck(t *testing.T) {
	root := t.TempDir()
	readOnly := filepath.Join(root, "ro")
	if err := os.Mkdir(readOnly, 0o500); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name, dir string
		want      string // in the error; empty: none
	}{
		{"a directory", root, ""},
		{"a missing directory", filepath.Join(root, "new", "deep"), ""},
		{"a read-only directory", readOnly, readOnly + " is not writable"},
		{"a missing directory in a read-only one", filepath.Join(readOnly, "new", "deep"), readOnly + " is not writable"},
		{"a file", file, file + " is not a directory"},
		{"a path through a file", filepath.Join(file, "new"), "not a directory"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if strings.HasSuffix(tc.want, "not writable") && os.Geteuid() == 0 {
				t.Skip("root writes to read-only directories")
			}

			err := newJSONL(t, tc.dir).Check()
			switch {
			case tc.want == "" && err != nil:
				t.Errorf("Check = %v, want nil", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), "output_dir "+tc.dir+": ") || !strings.Contains(err.Error(), tc.want)):
				t.Errorf("Check = %v, want an error naming output_dir %s and %q", err, tc.dir, tc.want)
			}
		})
	}

	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Errorf("%d entries after Check, want the 2 made here", len(entries))
	}
}
