package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestParseExchange(t *testing.T) {
	got, err := parseExchange([]byte(`[[1700000060,1.5,2.5,2,1.75,0],[1700000000,1,3,2,2.50,12.25]]`))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].OpenSec != 1700000060 || got[1].Volume != "12.25" {
		t.Fatalf("got %+v", got)
	}
	if got[0].traded() || !got[1].traded() {
		t.Errorf("traded = %v, %v", got[0].traded(), got[1].traded())
	}
}

func TestParseAdvtrade(t *testing.T) {
	got, err := parseAdvtrade([]byte(`{"candles":[{"start":"1700000000","low":"1","high":"3","open":"2","close":"2.50","volume":"0.00000000"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].OpenSec != 1700000000 || got[0].traded() {
		t.Fatalf("got %+v", got)
	}
}

func TestParseRejectsErrors(t *testing.T) {
	if _, err := parseExchange([]byte(`{"message":"NotFound"}`)); err == nil {
		t.Error("exchange: want an error for a non-array body")
	}
	if _, err := parseExchange([]byte(`[[1,2,3]]`)); err == nil {
		t.Error("exchange: want an error for a short row")
	}
	if _, err := parseAdvtrade([]byte(`[]`)); err == nil {
		t.Error("advtrade: want an error for a non-object body")
	}
}

func TestWritePagesRejectsMultilineBodies(t *testing.T) {
	if err := writePages(filepath.Join(t.TempDir(), "x.jsonl"), [][]byte{[]byte("[\n]")}); err == nil {
		t.Error("want an error for a body spanning lines")
	}
}

// fake is a Coinbase API serving one source's format; served records every response body.
type fake struct {
	*client
	mu     sync.Mutex
	served map[string]bool
}

/*
fakeCoinbase serves either API for any granularity: nothing before padFrom, then zero-volume
padding (Exchange only) until tradedFrom, then traded candles; daily candles trade only from
dailyFrom, like early BTC-USD. Candles open on whole intervals; pages are newest first and include both
bounds.
*/
func fakeCoinbase(t *testing.T, src source, padFrom, tradedFrom, dailyFrom, now time.Time) *fake {
	f := &fake{served: map[string]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var g int64
		var s, e time.Time
		if src.name == exchange.name {
			g, _ = strconv.ParseInt(q.Get("granularity"), 10, 64)
			s, _ = time.Parse(time.RFC3339, q.Get("start"))
			e, _ = time.Parse(time.RFC3339, q.Get("end"))
		} else {
			for k, v := range advtradeGranularities {
				if v == q.Get("granularity") {
					g = k
				}
			}
			a, _ := strconv.ParseInt(q.Get("start"), 10, 64)
			b, _ := strconv.ParseInt(q.Get("end"), 10, 64)
			s, e = time.Unix(a, 0).UTC(), time.Unix(b, 0).UTC()
		}
		if g == 0 || int64(e.Sub(s)/time.Duration(g*int64(time.Second))) >= src.pageSize {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		traded := tradedFrom
		if g == 86400 {
			traded = dailyFrom
		}
		var rows []string
		for ts := time.Unix(e.Unix()/g*g, 0).UTC(); !ts.Before(s); ts = ts.Add(-time.Duration(g) * time.Second) {
			if ts.Before(padFrom) || !ts.Before(now) {
				continue
			}
			vol := "0"
			if !ts.Before(traded) {
				vol = "1.5"
			} else if src.name == advtrade.name {
				continue
			}
			if src.name == exchange.name {
				rows = append(rows, fmt.Sprintf("[%d,1,2,1.5,1.75,%s]", ts.Unix(), vol))
			} else {
				rows = append(rows, fmt.Sprintf(`{"start":"%d","low":"1","high":"2","open":"1.5","close":"1.75","volume":"%s"}`, ts.Unix(), vol))
			}
		}
		body := fmt.Sprintf("[%s]", strings.Join(rows, ","))
		if src.name == advtrade.name {
			body = fmt.Sprintf(`{"candles":%s}`, body)
		}
		f.mu.Lock()
		f.served[body] = true
		f.mu.Unlock()
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	ticks := make(chan time.Time)
	close(ticks)
	f.client = &client{src: src, base: srv.URL, http: srv.Client(), ticks: ticks}
	return f
}

func day(y int, m time.Month, d int) time.Time { return time.Date(y, m, d, 0, 0, 0, 0, time.UTC) }

func TestDownloadStoresBodiesBackToFirstTrade(t *testing.T) {
	padFrom, tradedFrom, dailyFrom, end := day(2015, 1, 14), day(2015, 3, 1), day(2015, 7, 20), day(2016, 2, 1)
	for _, src := range []source{exchange, advtrade} {
		t.Run(src.name, func(t *testing.T) {
			f := fakeCoinbase(t, src, padFrom, tradedFrom, dailyFrom, end)
			out := t.TempDir()

			if err := f.download("BTC-USD", []string{"1h"}, time.Time{}, end, out); err != nil {
				t.Fatal(err)
			}

			dir := filepath.Join(out, "BTC-USD")
			pages := readPages(t, filepath.Join(dir, "BTC-USD-1h-2015-01_"+src.name+".jsonl"))
			var candles []candle
			for i, p := range pages {
				if !f.served[p] {
					t.Fatalf("page %d not stored as served: %.80s", i, p)
				}
				page, err := src.parse([]byte(p))
				if err != nil {
					t.Fatal(err)
				}
				candles = append(candles, page...)
			}
			for i := 1; i < len(candles); i++ {
				if candles[i].OpenSec >= candles[i-1].OpenSec {
					t.Fatal("candles not newest first")
				}
			}
			var firstTraded int64
			for _, k := range candles {
				if k.traded() {
					firstTraded = k.OpenSec
				}
			}
			if firstTraded != tradedFrom.Unix() {
				t.Errorf("first traded %v, want %v", time.Unix(firstTraded, 0).UTC(), tradedFrom)
			}
			if oldest := time.Unix(candles[len(candles)-1].OpenSec, 0).UTC(); oldest.Before(tradedFrom.Add(-time.Duration(src.pageSize) * time.Hour)) {
				t.Errorf("oldest candle %v, more than a page before the first trade", oldest)
			}
			if n := len(readPages(t, filepath.Join(dir, "BTC-USD-1h-2016-01_"+src.name+".jsonl"))); n != 3 {
				t.Errorf("2016 has %d pages, want 3", n)
			}
			if existing, _ := filepath.Glob(filepath.Join(dir, "BTC-USD-1h-2014-01*")); len(existing) > 0 {
				t.Errorf("2014 written: %v", existing)
			}
		})
	}
}

func TestDownloadSkipsOnlyJSONLYears(t *testing.T) {
	end := day(2017, 2, 1)
	for _, tc := range []struct {
		existing string
		want2016 bool
	}{
		{"_parsed.csv", true},
		{"_advtrade.csv", true},
		{"_advtrade.jsonl", false},
	} {
		t.Run(tc.existing, func(t *testing.T) {
			f := fakeCoinbase(t, exchange, day(2015, 6, 1), day(2015, 6, 1), day(2015, 6, 1), end)
			dir := filepath.Join(t.TempDir(), "BTC-USD")
			if err := os.MkdirAll(dir, 0755); err != nil {
				t.Fatal(err)
			}
			kept := filepath.Join(dir, "BTC-USD-1d-2016-01"+tc.existing)
			if err := os.WriteFile(kept, []byte("x\n"), 0644); err != nil {
				t.Fatal(err)
			}

			if err := f.download("BTC-USD", []string{"1d"}, time.Time{}, end, filepath.Dir(dir)); err != nil {
				t.Fatal(err)
			}

			for _, y := range []int{2017, 2015} {
				if _, err := os.Stat(filepath.Join(dir, fmt.Sprintf("BTC-USD-1d-%d-01_exchange.jsonl", y))); err != nil {
					t.Errorf("%d not written", y)
				}
			}
			_, err := os.Stat(filepath.Join(dir, "BTC-USD-1d-2016-01_exchange.jsonl"))
			if got := err == nil; got != tc.want2016 {
				t.Errorf("2016 written = %v, want %v", got, tc.want2016)
			}
			if data, err := os.ReadFile(kept); err != nil || string(data) != "x\n" {
				t.Errorf("existing %s changed: %q, %v", tc.existing, data, err)
			}
		})
	}
}

func readPages(t *testing.T, file string) []string {
	t.Helper()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
}

func TestDownloadRefetchesYearLeftAsTempFile(t *testing.T) {
	end := day(2016, 2, 1)
	f := fakeCoinbase(t, exchange, day(2015, 6, 1), day(2015, 6, 1), day(2015, 6, 1), end)
	dir := filepath.Join(t.TempDir(), "BTC-USD")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".BTC-USD-1d-2016-01_exchange.jsonl.tmp"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}

	if err := f.download("BTC-USD", []string{"1d"}, time.Time{}, end, filepath.Dir(dir)); err != nil {
		t.Fatal(err)
	}

	if n := len(readPages(t, filepath.Join(dir, "BTC-USD-1d-2016-01_exchange.jsonl"))); n != 1 {
		t.Errorf("2016 has %d pages, want 1", n)
	}
}

func TestDownloadEndingOnNewYear(t *testing.T) {
	end := day(2016, 1, 1)
	f := fakeCoinbase(t, exchange, day(2015, 6, 1), day(2015, 6, 1), day(2015, 6, 1), end)
	out := t.TempDir()

	if err := f.download("BTC-USD", []string{"1d"}, time.Time{}, end, out); err != nil {
		t.Fatal(err)
	}

	if n := len(readPages(t, filepath.Join(out, "BTC-USD", "BTC-USD-1d-2015-01_exchange.jsonl"))); n != 1 {
		t.Errorf("2015 has %d pages, want 1", n)
	}
	if existing, _ := filepath.Glob(filepath.Join(out, "BTC-USD", "BTC-USD-1d-2016-01*")); len(existing) > 0 {
		t.Errorf("2016 written: %v", existing)
	}
}

// tradedHours returns the open times of the traded candles in files, checking they are newest first.
func tradedHours(t *testing.T, src source, files ...string) []int64 {
	t.Helper()
	var out []int64
	for _, file := range files {
		for _, p := range readPages(t, file) {
			page, err := src.parse([]byte(p))
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range page {
				if len(out) > 0 && k.OpenSec >= out[len(out)-1] {
					t.Fatalf("%s: candles not newest first", file)
				}
				if k.traded() {
					out = append(out, k.OpenSec)
				}
			}
		}
	}
	return out
}

func checkContiguous(t *testing.T, got []int64, newest, oldest time.Time) {
	t.Helper()
	want := int(newest.Sub(oldest)/time.Hour) + 1
	if len(got) != want || got[0] != newest.Unix() || got[len(got)-1] != oldest.Unix() {
		t.Fatalf("got %d candles, want %d from %v back to %v", len(got), want, newest, oldest)
	}
	for i := 1; i < len(got); i++ {
		if got[i-1]-got[i] != 3600 {
			t.Fatalf("gap before %v", time.Unix(got[i-1], 0).UTC())
		}
	}
}

func TestDownloadUnalignedEndKeepsEveryCandle(t *testing.T) {
	tradedFrom, end := day(2015, 3, 1), day(2016, 2, 1).Add(90*time.Minute+17*time.Second)
	for _, src := range []source{exchange, advtrade} {
		t.Run(src.name, func(t *testing.T) {
			f := fakeCoinbase(t, src, day(2015, 1, 14), tradedFrom, day(2015, 7, 20), end)
			out := t.TempDir()

			if err := f.download("BTC-USD", []string{"1h"}, time.Time{}, end, out); err != nil {
				t.Fatal(err)
			}

			dir := filepath.Join(out, "BTC-USD")
			got := tradedHours(t, src, filepath.Join(dir, "BTC-USD-1h-2016-01_"+src.name+".jsonl"), filepath.Join(dir, "BTC-USD-1h-2015-01_"+src.name+".jsonl"))
			checkContiguous(t, got, day(2016, 2, 1), tradedFrom)
		})
	}
}

func TestFillInsertsMissingCandlesBetweenPages(t *testing.T) {
	from := day(2015, 6, 1)
	for _, src := range []source{exchange, advtrade} {
		t.Run(src.name, func(t *testing.T) {
			f := fakeCoinbase(t, src, from, from, from, day(2016, 1, 1))
			// Two pages with 400 hours missing between them, more than a page on either API.
			newer, _, err := f.fetchPage("BTC-USD", 3600, from.Add(403*time.Hour), from.Add(410*time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			older, _, err := f.fetchPage("BTC-USD", 3600, from, from.Add(3*time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			empty := `[]`
			if src.name == advtrade.name {
				empty = `{"candles":[]}`
			}
			file := filepath.Join(t.TempDir(), "BTC-USD-1h-2015-01_"+src.name+".jsonl")
			if err := writePages(file, [][]byte{newer, []byte(empty), older}); err != nil {
				t.Fatal(err)
			}

			if err := f.fill("BTC-USD", 3600, file); err != nil {
				t.Fatal(err)
			}

			pages := readPages(t, file)
			if len(pages) != 5 || pages[0] != string(newer) || pages[1] != empty || pages[4] != string(older) {
				t.Fatalf("pages not kept around the filled ones: %d pages", len(pages))
			}
			checkContiguous(t, tradedHours(t, src, file), from.Add(409*time.Hour), from)

			before, _ := os.ReadFile(file)
			if err := f.fill("BTC-USD", 3600, file); err != nil {
				t.Fatal(err)
			}
			if after, _ := os.ReadFile(file); string(after) != string(before) {
				t.Error("second fill changed the file")
			}
		})
	}
}
