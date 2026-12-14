// Package datatest samples the reference dataset, data/binance/<symbol>/<symbol>-<tf>-2024-01.csv per symbol
// and timeframe, for reference tests.
package datatest

import (
	"bufio"
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"whatever/internal/domains/provider"
	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"
)

// Sample is one window of the reference dataset, all of 2024, written per symbol and timeframe to a
// temp dir.
type Sample struct {
	Start, End time.Time
	files      map[series]string
}

// series is a symbol's timeframe in the dataset.
type series struct {
	symbol string
	tf     proto.Timeframe
}

// Reference samples BTCUSDT for each of tfs (ReferenceOf).
func Reference(t testing.TB, tfs ...proto.Timeframe) *Sample {
	t.Helper()
	return ReferenceOf(t, []string{"BTCUSDT"}, tfs...)
}

/*
ReferenceOf samples data/binance/<symbol>/<symbol>-<tf>-2024-01.csv for each of symbols and each of tfs, found
from the module root: one window of four months for all, starting on a random day from 2024-01-01 to
2024-09-01, logged. It skips t when a file is missing.
*/
func ReferenceOf(t testing.TB, symbols []string, tfs ...proto.Timeframe) *Sample {
	t.Helper()
	root := moduleRoot(t)
	src := func(k series) string {
		return filepath.Join(root, "data", "binance", k.symbol, k.symbol+"-"+string(k.tf)+"-2024-01.csv")
	}
	var all []series
	for _, symbol := range symbols {
		for _, tf := range tfs {
			k := series{symbol, tf}
			if _, err := os.Stat(src(k)); err != nil {
				t.Skipf("reference dataset missing: %v", err)
			}
			all = append(all, k)
		}
	}

	year := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	start := year.AddDate(0, 0, rand.IntN(245)) // 2024-01-01 … 2024-09-01
	end := start.AddDate(0, 4, 0)
	t.Logf("sample %s … %s", start.Format(time.DateOnly), end.Format(time.DateOnly))

	s := &Sample{Start: start, End: end, files: make(map[series]string, len(all))}
	for _, k := range all {
		file := filepath.Join(t.TempDir(), k.symbol+"-"+string(k.tf)+".csv")
		sampleCSV(t, src(k), file, start.UnixMilli(), end.UnixMilli())
		s.files[k] = file
	}
	return s
}

// Provider is a binance_csv provider over sub's symbol and timeframe in the sample, initialised for sub.
func (s *Sample) Provider(t testing.TB, sub proto.Subscription) proto.DataProvider {
	t.Helper()
	file, ok := s.files[series{sub.Symbol, sub.Timeframe}]
	if !ok {
		t.Fatalf("datatest: %s %s not sampled", sub.Symbol, sub.Timeframe)
	}
	p, err := reg.Providers.Create(provider.BinanceCSVID, map[string]any{"file": file})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Init(sub); err != nil { // the engine's part
		t.Fatal(err)
	}
	return p
}

// moduleRoot is the nearest directory at or above the working directory holding go.mod.
func moduleRoot(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("datatest: no go.mod at or above the working directory")
		}
		dir = parent
	}
}

// sampleCSV copies the rows of src whose OpenTs (ms, first column) lies in [from, to) to dst.
func sampleCSV(t testing.TB, src, dst string, from, to int64) {
	t.Helper()
	in, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()

	var out bytes.Buffer
	sc := bufio.NewScanner(in)
	for sc.Scan() {
		line := sc.Text()
		ts, err := strconv.ParseInt(line[:strings.IndexByte(line, ',')], 10, 64)
		if err != nil {
			t.Fatalf("%s: %v", src, err)
		}
		if ts >= from && ts < to {
			out.WriteString(line)
			out.WriteByte('\n')
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}
