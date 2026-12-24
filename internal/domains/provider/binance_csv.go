package provider

import (
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"whatever/internal/config"
	"whatever/internal/idgen"
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"
)

const BinanceCSVID = "binance_csv"

// The file template's placeholders.
const (
	symbolKey    = "{symbol}"
	timeframeKey = "{timeframe}"
)

func init() {
	reg.Providers.Register(BinanceCSVID, func(opts map[string]any) (proto.DataProvider, error) {
		id := idgen.GenerateID(BinanceCSVID)
		logger := logger.NewLogger(logger.DefaultLoggerConfig()).
			With("domain", "provider").
			With("provider", id)

		cfg := BinanceCSVConfig{}
		// The caller names the provider; adding it here would duplicate it.
		if err := config.Decode(opts, &cfg); err != nil {
			return nil, err
		}

		return &BinanceCSVProvider{
			baseProvider: baseProvider{
				id:     id,
				logger: logger,
			},
			file: cfg.File,
			mu:   sync.Mutex{},
		}, nil
	}, func(opts map[string]any) (proto.ProviderAssetIndex, error) {
		cfg := BinanceCSVConfig{}
		if err := config.Decode(opts, &cfg); err != nil {
			return nil, err
		}
		return &BinanceCSVAssetIndex{file: cfg.File}, nil
	})
}

type BinanceCSVConfig struct {
	File string `json:"file"` // a path template; {symbol} and {timeframe} are filled from the asset at Open
}

// Validate requires both placeholders: the asset index reads each asset from its file's path.
func (c *BinanceCSVConfig) Validate() error {
	if c.File == "" {
		return fmt.Errorf("'file' is required")
	}
	if !strings.Contains(c.File, symbolKey) || !strings.Contains(c.File, timeframeKey) {
		return fmt.Errorf("'file' must name %s and %s", symbolKey, timeframeKey)
	}
	return nil
}

type BinanceCSVProvider struct {
	baseProvider
	file   string // the configured template
	path   string // file, filled at Open
	opened bool
	closed bool
	done   chan struct{}
	mu     sync.Mutex
}

// fill returns template with a's symbol and timeframe in place of its placeholders.
func fill(template string, a proto.Asset) string {
	return strings.NewReplacer(symbolKey, a.Symbol, timeframeKey, string(a.Timeframe)).Replace(template)
}

// globEscaper escapes what filepath.Glob would read as a pattern.
var globEscaper = strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`)

// BinanceCSVAssetIndex indexes the files its template matches.
type BinanceCSVAssetIndex struct {
	file string // the configured template
}

/*
List returns the assets whose files the template matches, by timeframe, then path. A path's symbol
is what the template's own text leaves of it, kept only if filling the template with it gives the path
back: a symbol the template repeats must agree with itself. A template matching no file is an error.
*/
func (x *BinanceCSVAssetIndex) List() ([]proto.Asset, error) {
	template := filepath.Clean(x.file) // Glob returns clean paths
	pattern := globEscaper.Replace(template)
	repeats := strings.Count(template, symbolKey)

	var assets []proto.Asset
	for _, tf := range proto.ValidTimeframes() {
		paths, err := filepath.Glob(fill(pattern, proto.Asset{Symbol: "*", Timeframe: tf}))
		if err != nil {
			return nil, fmt.Errorf("matching %s: %w", x.file, err)
		}

		start := strings.Index(fill(template, proto.Asset{Symbol: symbolKey, Timeframe: tf}), symbolKey)
		text := len(fill(template, proto.Asset{Timeframe: tf}))
		for _, path := range paths {
			size := (len(path) - text) / repeats
			a := proto.Asset{Symbol: path[start : start+size], Timeframe: tf}
			if a.Symbol != "" && fill(template, a) == path {
				assets = append(assets, a)
			}
		}
	}

	if len(assets) == 0 {
		return nil, fmt.Errorf("no file matches %s", x.file)
	}
	return assets, nil
}

// Open fills the file template from a, checks the file exists and starts reading it.
func (p *BinanceCSVProvider) Open(a proto.Asset) (<-chan proto.MarketData, <-chan error, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.opened {
		return nil, nil, fmt.Errorf("provider already opened")
	}
	if p.file == "" {
		return nil, nil, fmt.Errorf("no file configured")
	}
	p.path = fill(p.file, a)
	if _, err := os.Stat(p.path); os.IsNotExist(err) {
		return nil, nil, fmt.Errorf("file does not exist: %s", p.path)
	}

	p.data = make(chan proto.MarketData, 1000)
	p.errs = make(chan error, 1000)
	p.done = make(chan struct{})

	p.logger.Info("opening provider...")
	p.opened = true

	go p.run()
	return p.data, p.errs, nil
}

func (p *BinanceCSVProvider) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.opened || p.closed {
		return
	}
	close(p.done)
	p.closed = true
}

func (p *BinanceCSVProvider) run() {
	defer close(p.data)
	defer close(p.errs)

	file, err := os.Open(p.path)
	if err != nil {
		p.errs <- fmt.Errorf("failed to open file %s: %w", p.path, err)
		return
	}
	defer func() {
		if err := file.Close(); err != nil {
			panic(err)
		}
	}()

	reader := csv.NewReader(file)

	for {
		select {
		case <-p.done:
			return
		default:
		}

		record, err := reader.Read()
		if err != nil {
			if err.Error() == "EOF" {
				return
			}
			p.logger.Error(err, "failed to read CSV record")
			p.errs <- fmt.Errorf("failed to read CSV record: %w", err)
			return
		}

		candle, err := parseCsvRecordToCandle(record)
		if err != nil {
			p.logger.Warn(fmt.Sprintf("failed to parse CSV record: %v", err))
			p.errs <- fmt.Errorf("failed to parse CSV record: %w", err)
			continue
		}

		md := proto.MarketData{Candle: candle}

		select {
		case p.data <- md:
		case <-p.done:
			return
		}
	}
}

// usThreshold separates µs from ms epoch timestamps: ms stays below it until the year 5138, µs
// exceeds it from 1973.
const usThreshold = 1e14

// toMs scales a µs timestamp to ms; ms passes through. Binance spot archives from 2025-01 carry µs.
func toMs(ts int64) int64 {
	if ts >= usThreshold {
		return ts / 1000
	}
	return ts
}

func parseCsvRecordToCandle(record []string) (proto.Candle, error) {
	// Binance kline CSV format (12 columns):
	// OpenTime,Open,High,Low,Close,Volume,CloseTime,QuoteVol,Trades,TakerBuyBase,TakerBuyQuote,Ignore
	if len(record) < 7 {
		return proto.Candle{}, fmt.Errorf("invalid record length: %d", len(record))
	}

	openTs, err := strconv.ParseInt(record[0], 10, 64)
	if err != nil {
		return proto.Candle{}, fmt.Errorf("invalid OpenTime: %w", err)
	}

	open, err := strconv.ParseFloat(record[1], 64)
	if err != nil {
		return proto.Candle{}, fmt.Errorf("invalid Open: %w", err)
	}

	high, err := strconv.ParseFloat(record[2], 64)
	if err != nil {
		return proto.Candle{}, fmt.Errorf("invalid High: %w", err)
	}

	low, err := strconv.ParseFloat(record[3], 64)
	if err != nil {
		return proto.Candle{}, fmt.Errorf("invalid Low: %w", err)
	}

	closePrice, err := strconv.ParseFloat(record[4], 64)
	if err != nil {
		return proto.Candle{}, fmt.Errorf("invalid Close: %w", err)
	}

	volume, err := strconv.ParseFloat(record[5], 64)
	if err != nil {
		return proto.Candle{}, fmt.Errorf("invalid Volume: %w", err)
	}

	closeTs, err := strconv.ParseInt(record[6], 10, 64)
	if err != nil {
		return proto.Candle{}, fmt.Errorf("invalid CloseTime: %w", err)
	}

	return proto.Candle{
		OpenTs:  toMs(openTs),
		CloseTs: toMs(closeTs),
		Open:    open,
		High:    high,
		Low:     low,
		Close:   closePrice,
		Volume:  volume,
	}, nil
}
