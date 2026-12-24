package provider

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"
)

/*
TestParseCsvRecordToCandle covers the timestamp unit: archives up to 2024 carry ms and pass through;
archives from 2025-01 carry µs and are scaled to ms.
*/
func TestParseCsvRecordToCandle(t *testing.T) {
	tests := []struct {
		name          string
		row           string
		open, closeTs int64
	}{
		{"ms record unchanged",
			"1704067200000,42274.27,42390.63,42255.49,42390.63,3.60936,1704067499999,152835.49,123,3.34,141690.42,0",
			1704067200000, 1704067499999},
		{"µs record scaled to ms",
			"1735689600000000,93390.63,93512.00,93352.00,93466.76,6.184,1735689899999999,577888.68,364,3.93,368066.55,0",
			1735689600000, 1735689899999},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, err := parseCsvRecordToCandle(strings.Split(tc.row, ","))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if c.OpenTs != tc.open || c.CloseTs != tc.closeTs {
				t.Fatalf("OpenTs, CloseTs = %d, %d; want %d, %d", c.OpenTs, c.CloseTs, tc.open, tc.closeTs)
			}
		})
	}
}

const csvRow = "1704067200000,42274.27,42390.63,42255.49,42390.63,3.60936,1704067499999,152835.49,123,3.34,141690.42,0\n"

// newCSVProvider builds a binance_csv provider from the registry with file as its option.
func newCSVProvider(t *testing.T, file string) proto.DataProvider {
	t.Helper()
	p, err := reg.Providers.Create(BinanceCSVID, map[string]any{"file": file})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	return p
}

// listCSV lists binance_csv's assets, its index built from the registry with file as its option.
func listCSV(t *testing.T, file string) ([]proto.Asset, error) {
	t.Helper()
	index, err := reg.Providers.CreateAssetIndex(BinanceCSVID, map[string]any{"file": file})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	return index.List()
}

// firstCandle opens p for a and returns the first candle it sends.
func firstCandle(t *testing.T, p proto.DataProvider, a proto.Asset) proto.Candle {
	t.Helper()
	data, errs, err := p.Open(a)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer p.Close()

	select {
	case md, ok := <-data:
		if !ok {
			t.Fatalf("data closed before a candle: %v", <-errs)
		}
		return md.Candle
	case <-time.After(time.Second):
		t.Fatal("no candle within 1s")
	}
	return proto.Candle{}
}

// writeCSV writes a one-row CSV at each of paths under dir, creating their directories.
func writeCSV(t *testing.T, dir string, paths ...string) {
	t.Helper()
	for _, p := range paths {
		file := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(csvRow), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

/*
TestAssets covers the assets a template's files declare: by timeframe, then path, a repeated symbol
agreeing with itself, no unknown timeframe; the template's own glob characters are literal and its path
need not be clean. Each opens. A template matching no file is an error naming it.
*/
func TestAssets(t *testing.T) {
	asset := func(symbol string, tf proto.Timeframe) proto.Asset { return proto.Asset{Symbol: symbol, Timeframe: tf} }
	tests := []struct {
		name     string
		files    []string
		template string // under the test's directory, the working one
		want     []proto.Asset
	}{
		{"a repeated symbol",
			[]string{"ETH/ETH-1h-2024.csv", "BTC/BTC-1h-2024.csv", "BTC/BTC-5m-2024.csv", "BTC/BTC-5m-2025.csv", "ADA/XRP-1h-2024.csv"},
			"{symbol}/{symbol}-{timeframe}-2024.csv",
			[]proto.Asset{asset("BTC", proto.Timeframe5m), asset("BTC", proto.Timeframe1h), asset("ETH", proto.Timeframe1h)}},
		{"a symbol holding the separator, timeframes sharing a suffix",
			[]string{"BTC-USD-5m.csv", "BTC-USD-15m.csv"},
			"{symbol}-{timeframe}.csv",
			[]proto.Asset{asset("BTC-USD", proto.Timeframe5m), asset("BTC-USD", proto.Timeframe15m)}},
		{"the timeframe first, repeated",
			[]string{"1h/BTC_1h.csv", "1h/ETH_5m.csv"},
			"{timeframe}/{symbol}_{timeframe}.csv",
			[]proto.Asset{asset("BTC", proto.Timeframe1h)}},
		{"an unknown timeframe and no symbol left out",
			[]string{"BTC-4h.csv", "-1h.csv", "BTC-1d.csv"},
			"{symbol}-{timeframe}.csv",
			[]proto.Asset{asset("BTC", proto.Timeframe1d)}},
		{"an unclean path",
			[]string{"a/BTC-1h.csv"},
			"./a//{symbol}-{timeframe}.csv",
			[]proto.Asset{asset("BTC", proto.Timeframe1h)}},
		{"glob characters in the path",
			[]string{"a[b*/BTC-1h.csv", "a[bc/ETH-1h.csv"},
			"a[b*/{symbol}-{timeframe}.csv",
			[]proto.Asset{asset("BTC", proto.Timeframe1h)}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			writeCSV(t, ".", tc.files...)

			got, err := listCSV(t, tc.template)
			if err != nil {
				t.Fatalf("List: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("assets %v, want %v", got, tc.want)
			}
			for _, a := range got {
				firstCandle(t, newCSVProvider(t, tc.template), a)
			}
		})
	}

	t.Run("no file", func(t *testing.T) {
		template := filepath.Join(t.TempDir(), "{symbol}-{timeframe}.csv")
		if got, err := listCSV(t, template); err == nil || !strings.Contains(err.Error(), template) {
			t.Errorf("assets %v, error %v; want an error naming %s", got, err, template)
		}
	})
}

// TestOpenFillsTemplate covers the file template: filled from the asset.
func TestOpenFillsTemplate(t *testing.T) {
	dir := t.TempDir()
	writeCSV(t, dir, "BTCUSDT-1h.csv")

	p := newCSVProvider(t, filepath.Join(dir, "{symbol}-{timeframe}.csv"))
	if c := firstCandle(t, p, proto.Asset{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h}); c.OpenTs != 1704067200000 {
		t.Fatalf("OpenTs = %d, want 1704067200000", c.OpenTs)
	}
}

// TestOpenMissingFilledFile names the filled path, not the template.
func TestOpenMissingFilledFile(t *testing.T) {
	dir := t.TempDir()
	p := newCSVProvider(t, filepath.Join(dir, "{symbol}-{timeframe}.csv"))

	_, _, err := p.Open(proto.Asset{Symbol: "ETHUSDT", Timeframe: proto.Timeframe5m})
	want := filepath.Join(dir, "ETHUSDT-5m.csv")
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("open error = %v, want it to name %s", err, want)
	}
}

// TestOpenOnce covers the lifecycle: a second Open is an error; Close without Open, and Close twice,
// do nothing; Close stops the provider, closing its channels.
func TestOpenOnce(t *testing.T) {
	dir := t.TempDir()
	writeCSV(t, dir, "BTCUSDT-1h.csv")
	btc1h := proto.Asset{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h}

	p := newCSVProvider(t, filepath.Join(dir, "{symbol}-{timeframe}.csv"))
	p.Close()
	data, errs, err := p.Open(btc1h)
	if err != nil {
		t.Fatalf("open after Close without Open: %v", err)
	}
	if _, _, err := p.Open(btc1h); err == nil {
		t.Error("second Open succeeded")
	}

	p.Close()
	p.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range data {
		}
		for range errs {
		}
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("channels not closed within 1s of Close")
	}
}
