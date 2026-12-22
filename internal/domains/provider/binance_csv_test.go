package provider

import (
	"os"
	"path/filepath"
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

// firstCandle starts p and returns the first candle it sends.
func firstCandle(t *testing.T, p proto.DataProvider) proto.Candle {
	t.Helper()
	if err := p.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer p.Close()

	data, errs := p.Streams()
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

// TestInitFillsTemplate covers the file template: filled from the subscription, or read as written.
func TestInitFillsTemplate(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "BTCUSDT-1h.csv"), []byte(csvRow), 0o600); err != nil {
		t.Fatal(err)
	}
	sub := proto.Subscription{Symbol: "BTCUSDT", Timeframe: proto.Timeframe1h, Provider: "binance"}

	for name, file := range map[string]string{
		"template":        filepath.Join(dir, "{symbol}-{timeframe}.csv"),
		"no placeholders": filepath.Join(dir, "BTCUSDT-1h.csv"),
	} {
		t.Run(name, func(t *testing.T) {
			p := newCSVProvider(t, file)
			if err := p.Init(sub); err != nil {
				t.Fatalf("init: %v", err)
			}
			if c := firstCandle(t, p); c.OpenTs != 1704067200000 {
				t.Fatalf("OpenTs = %d, want 1704067200000", c.OpenTs)
			}
		})
	}
}

// TestInitMissingFilledFile names the filled path, not the template.
func TestInitMissingFilledFile(t *testing.T) {
	dir := t.TempDir()
	p := newCSVProvider(t, filepath.Join(dir, "{symbol}-{timeframe}.csv"))

	err := p.Init(proto.Subscription{Symbol: "ETHUSDT", Timeframe: proto.Timeframe5m, Provider: "binance"})
	want := filepath.Join(dir, "ETHUSDT-5m.csv")
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("init error = %v, want it to name %s", err, want)
	}
}
