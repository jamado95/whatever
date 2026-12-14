package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var granularities = map[string]int64{"1m": 60, "5m": 300, "15m": 900, "1h": 3600, "6h": 21600, "1d": 86400}

var advtradeGranularities = map[int64]string{60: "ONE_MINUTE", 300: "FIVE_MINUTE", 900: "FIFTEEN_MINUTE", 3600: "ONE_HOUR", 21600: "SIX_HOUR", 86400: "ONE_DAY"}

// earliest is the oldest Coinbase candle seen (2014-12-01, hourly).
var earliest = time.Date(2014, 12, 1, 0, 0, 0, 0, time.UTC)

// candle holds what the walk needs to read from a page; pages are stored as received.
type candle struct {
	OpenSec int64
	Volume  string
}

func (c candle) traded() bool { return strings.Trim(c.Volume, "0.") != "" }

/*
source is one Coinbase candles API. Both include the end bound, return candles newest first and
cap a page (pageSize); Exchange pads periods without trades with flat zero-volume candles,
Advanced Trade omits them.
*/
type source struct {
	name     string
	base     string
	pageSize int64
	url      func(base, id string, g int64, s, last time.Time) string
	parse    func(body []byte) ([]candle, error)
}

var exchange = source{
	name:     "exchange",
	base:     "https://api.exchange.coinbase.com",
	pageSize: 300,
	url: func(base, id string, g int64, s, last time.Time) string {
		return fmt.Sprintf("%s/products/%s/candles?granularity=%d&start=%s&end=%s",
			base, id, g, s.Format(time.RFC3339), last.Format(time.RFC3339))
	},
	parse: parseExchange,
}

var advtrade = source{
	name:     "advtrade",
	base:     "https://api.coinbase.com/api/v3/brokerage/market",
	pageSize: 350,
	url: func(base, id string, g int64, s, last time.Time) string {
		return fmt.Sprintf("%s/products/%s/candles?granularity=%s&start=%d&end=%d",
			base, id, advtradeGranularities[g], s.Unix(), last.Unix())
	},
	parse: parseAdvtrade,
}

var sources = map[string]source{exchange.name: exchange, advtrade.name: advtrade}

type client struct {
	src   source
	base  string
	http  *http.Client
	ticks <-chan time.Time
}

func newClient(src source, rps float64) *client {
	return &client{src: src, base: src.base, http: &http.Client{Timeout: 30 * time.Second}, ticks: time.Tick(time.Duration(float64(time.Second) / rps))}
}

func main() {
	productFlag := flag.String("product", "", "Product id (e.g., BTC-USD), comma-separated ids, or 'all' for every online product")
	intervalFlag := flag.String("interval", "", "Comma-separated intervals: 1m, 5m, 15m, 1h, 6h, 1d")
	startFlag := flag.String("start", "", "Start date (YYYY-MM-DD); default: each product's first traded day")
	endFlag := flag.String("end", "", "End date (YYYY-MM-DD, exclusive); default: now")
	outDir := flag.String("out", "./data/coinbase", "Output directory")
	sourcesFlag := flag.String("sources", "exchange,advtrade", "Comma-separated APIs to spread products across: exchange, advtrade")
	rps := flag.Float64("rps", 9, "Requests per second per API (public limit is 10)")
	workers := flag.Int("workers", 4, "Products downloaded concurrently per API")
	fillFlag := flag.Bool("fill", false, "Fill gaps between pages of existing .jsonl files in the years of [start, end), from each file's own API, instead of downloading")
	flag.Parse()

	if *productFlag == "" || *intervalFlag == "" {
		fmt.Println("Usage: go run coinbase_download_candles.go -product BTC-USD|all -interval 1d,1h [-start 2024-01-01] [-end 2025-01-01] -out ./data/coinbase")
		flag.PrintDefaults()
		os.Exit(1)
	}

	intervals := strings.Split(*intervalFlag, ",")
	for _, iv := range intervals {
		if _, ok := granularities[iv]; !ok {
			fail("unsupported interval %q", iv)
		}
	}

	var start time.Time
	if *startFlag != "" {
		start = mustDate(*startFlag)
	}
	end := time.Now().UTC()
	if *endFlag != "" {
		end = mustDate(*endFlag)
	}

	var clients []*client
	for _, name := range strings.Split(*sourcesFlag, ",") {
		src, ok := sources[name]
		if !ok {
			fail("unsupported source %q", name)
		}
		clients = append(clients, newClient(src, *rps))
	}

	ids := strings.Split(*productFlag, ",")
	if *productFlag == "all" && *fillFlag {
		ids = downloadedProducts(*outDir)
	} else if *productFlag == "all" {
		online, err := newClient(exchange, *rps).onlineProducts(*outDir)
		if err != nil {
			fail("list products: %v", err)
		}
		ids = online
	}

	// Downloads share one queue across APIs; fills go to the API that wrote the file.
	queues := map[*client]chan job{}
	shared := make(chan job)
	for _, c := range clients {
		queues[c] = shared
		if *fillFlag {
			queues[c] = make(chan job)
		}
	}
	var wg sync.WaitGroup
	var failed []string
	var mu sync.Mutex
	for _, c := range clients {
		for range *workers {
			wg.Go(func() {
				for j := range queues[c] {
					if err := j.run(c); err != nil {
						fmt.Printf("%s %s: %v\n", c.src.name, j.name, err)
						mu.Lock()
						failed = append(failed, j.name)
						mu.Unlock()
					}
				}
			})
		}
	}

	if *fillFlag {
		fmt.Printf("Filling gaps in %v for %d product(s)\n", intervals, len(ids))
		files := map[*client][]job{}
		for _, id := range ids {
			for _, iv := range intervals {
				for y := end.Add(-time.Nanosecond).Year(); y >= max(start.Year(), earliest.Year()); y-- {
					for _, c := range clients {
						file := filepath.Join(*outDir, id, fmt.Sprintf("%s-%s-%d-01_%s.jsonl", id, iv, y, c.src.name))
						if _, err := os.Stat(file); err == nil {
							files[c] = append(files[c], job{filepath.Base(file), func(c *client) error { return c.fill(id, granularities[iv], file) }})
						}
					}
				}
			}
		}
		var feed sync.WaitGroup
		for _, c := range clients {
			feed.Go(func() {
				for _, j := range files[c] {
					queues[c] <- j
				}
				close(queues[c])
			})
		}
		feed.Wait()
	} else {
		fmt.Printf("Downloading %v for %d product(s) from %s\n", intervals, len(ids), *sourcesFlag)
		for _, id := range ids {
			shared <- job{id, func(c *client) error { return c.download(id, intervals, start, end, *outDir) }}
		}
		close(shared)
	}
	wg.Wait()

	if len(failed) > 0 {
		sort.Strings(failed)
		fail("%d product(s) failed: %s", len(failed), strings.Join(failed, ","))
	}
	fmt.Println("Done")
}

/*
download writes one file per product, interval and calendar year, {out}/{ID}/{ID}-{INTERVAL}-{YYYY}-01_{SOURCE}.jsonl,
holding the API's response bodies as received, one page per line, newest page first, walking from
end back to the earliest data. Without a start date, the walk passes the first traded daily candle
(intraday candles can precede it) and stops at the first page with no traded candle below it. Years
already holding a .jsonl file are skipped, so an interrupted run resumes; delete it to refetch.
Files in other formats from earlier downloads are left alone and do not count.
*/
func (c *client) download(id string, intervals []string, start, end time.Time, out string) error {
	floor := start
	findFloor := func() error {
		if !floor.IsZero() {
			return nil
		}
		first, err := c.firstTraded(id, end)
		if err != nil || first.IsZero() {
			return err
		}
		floor = first.AddDate(0, 0, -7)
		return nil
	}

	dir := filepath.Join(out, id)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	for _, iv := range intervals {
		g := granularities[iv]
		for y := end.Add(-time.Nanosecond).Year(); y >= earliest.Year(); y-- {
			lo := time.Date(y, 1, 1, 0, 0, 0, 0, time.UTC)
			if !start.IsZero() {
				lo = maxTime(lo, start)
			}
			hi := minTime(end, time.Date(y+1, 1, 1, 0, 0, 0, 0, time.UTC))
			if !hi.After(lo) {
				break
			}

			prefix := filepath.Join(dir, fmt.Sprintf("%s-%s-%d-01", id, iv, y))
			if existing, _ := filepath.Glob(prefix + "_*.jsonl"); len(existing) > 0 {
				continue
			}

			if err := findFloor(); err != nil {
				return err
			}
			if floor.IsZero() {
				fmt.Printf("%s: no traded candles, skipped\n", id)
				return nil
			}
			pages, n, reachedStart, err := c.fetchBack(id, g, lo, hi, floor)
			if err != nil {
				return fmt.Errorf("%s %d: %w", iv, y, err)
			}
			if n > 0 {
				if err := writePages(prefix+"_"+c.src.name+".jsonl", pages); err != nil {
					return err
				}
				fmt.Printf("%s %s %s %d: %d candles\n", c.src.name, id, iv, y, n)
			}
			if reachedStart || lo.Equal(start) {
				break
			}
		}
	}
	return nil
}

// firstTraded returns the first daily candle with volume, or zero if there is none before end.
func (c *client) firstTraded(id string, end time.Time) (time.Time, error) {
	step := time.Duration(c.src.pageSize) * 24 * time.Hour
	for s := earliest; s.Before(end); s = s.Add(step) {
		_, candles, err := c.fetchPage(id, 86400, s, minTime(end, s.Add(step)))
		if err != nil {
			return time.Time{}, err
		}
		first := time.Time{}
		for _, k := range candles {
			if t := time.Unix(k.OpenSec, 0).UTC(); k.traded() && (first.IsZero() || t.Before(first)) {
				first = t
			}
		}
		if !first.IsZero() {
			return first, nil
		}
	}
	return time.Time{}, nil
}

/*
fetchBack returns the response bodies for [lo, hi), newest page first, and their candle count,
fetching pages from hi backwards. It stops early, reporting reachedStart, at the first page that
starts before floor and has no traded candle; that page is not included. hi is rounded down to a
whole candle, so page bounds stay aligned and no candle falls between pages.
*/
func (c *client) fetchBack(id string, g int64, lo, hi, floor time.Time) ([][]byte, int, bool, error) {
	step := time.Duration(g*c.src.pageSize) * time.Second
	var pages [][]byte
	n := 0
	for e := time.Unix(hi.Unix()/g*g, 0).UTC(); e.After(lo); e = e.Add(-step) {
		s := maxTime(lo, e.Add(-step))
		body, candles, err := c.fetchPage(id, g, s, e)
		if err != nil {
			return nil, 0, false, err
		}
		if s.Before(floor) && !anyTraded(candles) {
			return pages, n, true, nil
		}
		pages = append(pages, body)
		n += len(candles)
	}
	return pages, n, false, nil
}

/*
fill fetches the candles missing between consecutive non-empty pages of an existing .jsonl file
and inserts their response bodies between those pages, keeping the file newest page first. Only
bodies holding candles are inserted; a gap without trades comes back empty on both APIs (Exchange
pads only between trades in one response), so it is re-requested on every fill.
*/
func (c *client) fill(id string, g int64, file string) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var out [][]byte
	var prevOldest int64
	gaps, n := 0, 0
	for _, page := range bytes.Split(bytes.TrimSuffix(data, []byte("\n")), []byte("\n")) {
		candles, err := c.src.parse(page)
		if err != nil {
			return fmt.Errorf("%s: %w", file, err)
		}
		if len(candles) > 0 {
			newest, oldest := candles[0].OpenSec, candles[0].OpenSec
			for _, k := range candles {
				newest, oldest = max(newest, k.OpenSec), min(oldest, k.OpenSec)
			}
			if prevOldest != 0 && newest+g < prevOldest {
				bodies, _, _, err := c.fetchBack(id, g, time.Unix(newest+g, 0).UTC(), time.Unix(prevOldest, 0).UTC(), time.Time{})
				if err != nil {
					return fmt.Errorf("%s: %w", file, err)
				}
				for _, b := range bodies {
					got, _ := c.src.parse(b)
					if len(got) > 0 {
						out = append(out, b)
						n += len(got)
					}
				}
				gaps++
			}
			prevOldest = oldest
		}
		out = append(out, page)
	}
	if n == 0 {
		return nil
	}
	fmt.Printf("fill %s %s: %d candles in %d gaps\n", c.src.name, filepath.Base(file), n, gaps)
	return writePages(file, out)
}

func anyTraded(candles []candle) bool {
	for _, k := range candles {
		if k.traded() {
			return true
		}
	}
	return false
}

// fetchPage returns the response body for the candles opening in [s, e), e at most pageSize candles after s, and its candles.
func (c *client) fetchPage(id string, g int64, s, e time.Time) ([]byte, []candle, error) {
	// Both APIs include the end bound.
	last := e.Add(-time.Duration(g) * time.Second)
	if last.Before(s) {
		return nil, nil, nil
	}
	body, err := c.get(c.src.url(c.base, id, g, s, last))
	if err != nil {
		return nil, nil, err
	}
	candles, err := c.src.parse(body)
	if err != nil {
		return nil, nil, err
	}
	return body, candles, nil
}

// parseExchange decodes Exchange's [time, low, high, open, close, volume] rows.
func parseExchange(body []byte) ([]candle, error) {
	var rows [][]json.Number
	if err := json.Unmarshal(body, &rows); err != nil {
		return nil, fmt.Errorf("decode candles: %w: %.200s", err, body)
	}
	out := make([]candle, 0, len(rows))
	for _, r := range rows {
		if len(r) != 6 {
			return nil, fmt.Errorf("candle has %d fields", len(r))
		}
		sec, err := r[0].Int64()
		if err != nil {
			return nil, fmt.Errorf("candle time: %w", err)
		}
		out = append(out, candle{OpenSec: sec, Volume: r[5].String()})
	}
	return out, nil
}

// parseAdvtrade decodes Advanced Trade's {"candles": [{start, low, high, open, close, volume}]}.
func parseAdvtrade(body []byte) ([]candle, error) {
	var resp struct {
		Candles []struct{ Start, Volume string }
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode candles: %w: %.200s", err, body)
	}
	out := make([]candle, 0, len(resp.Candles))
	for _, r := range resp.Candles {
		sec, err := strconv.ParseInt(r.Start, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("candle start: %w", err)
		}
		out = append(out, candle{OpenSec: sec, Volume: r.Volume})
	}
	return out, nil
}

// get fetches url at the shared request rate, retrying rate limits, server errors and network failures.
func (c *client) get(url string) ([]byte, error) {
	var lastErr error
	for attempt := range 8 {
		<-c.ticks
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", "candles-downloader")
		resp, err := c.http.Do(req)
		if err == nil {
			body, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			switch {
			case readErr != nil:
				err = readErr
			case resp.StatusCode == http.StatusOK:
				return body, nil
			case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
				err = fmt.Errorf("HTTP %d", resp.StatusCode)
			default:
				return nil, fmt.Errorf("HTTP %d: %.200s", resp.StatusCode, body)
			}
		}
		lastErr = err
		time.Sleep(time.Duration(attempt+1) * time.Second)
	}
	return nil, fmt.Errorf("%s: %w", url, lastErr)
}

// job is one unit of work for a client; name identifies it in failures.
type job struct {
	name string
	run  func(*client) error
}

// downloadedProducts returns the product directories under out, sorted.
func downloadedProducts(out string) []string {
	entries, err := os.ReadDir(out)
	if err != nil {
		fail("read %s: %v", out, err)
	}
	var ids []string
	for _, e := range entries {
		if e.IsDir() {
			ids = append(ids, e.Name())
		}
	}
	return ids
}

// onlineProducts saves the Exchange /products response as {out}/products.json and returns the online product ids, sorted.
func (c *client) onlineProducts(out string) ([]string, error) {
	body, err := c.get(c.base + "/products")
	if err != nil {
		return nil, err
	}
	var all []struct{ ID, Status string }
	if err := json.Unmarshal(body, &all); err != nil {
		return nil, fmt.Errorf("decode products: %w", err)
	}
	if err := os.MkdirAll(out, 0755); err != nil {
		return nil, err
	}
	if err := writeAtomic(filepath.Join(out, "products.json"), body); err != nil {
		return nil, err
	}
	var online []string
	for _, p := range all {
		if p.Status == "online" {
			online = append(online, p.ID)
		}
	}
	sort.Strings(online)
	return online, nil
}

// writePages writes response bodies one per line; a body spanning lines is an error.
func writePages(file string, pages [][]byte) error {
	var b bytes.Buffer
	for _, p := range pages {
		if bytes.ContainsRune(p, '\n') {
			return fmt.Errorf("%s: response body spans lines", file)
		}
		b.Write(p)
		b.WriteByte('\n')
	}
	return writeAtomic(file, b.Bytes())
}

// writeAtomic writes through a hidden temp file, so a partial write never looks like a year on disk.
func writeAtomic(file string, data []byte) error {
	tmp := filepath.Join(filepath.Dir(file), "."+filepath.Base(file)+".tmp")
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return err
	}
	return os.Rename(tmp, file)
}

func mustDate(s string) time.Time {
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		fail("invalid date %q: %v", s, err)
	}
	return t
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func fail(format string, args ...any) {
	fmt.Printf(format+"\n", args...)
	os.Exit(1)
}
