package provider

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"

	"whatever/internal/config"
	"whatever/internal/idgen"
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"
)

const BinanceHistoricalID = "binance_historical"

func init() {
	reg.Providers.Register(BinanceHistoricalID, func(opts map[string]any) (proto.DataProvider, error) {
		id := idgen.GenerateID(BinanceHistoricalID)
		logger := logger.NewLogger(logger.DefaultLoggerConfig()).
			With("domain", "provider").
			With("provider", id)

		cfg := BinanceHistoricalConfig{}
		// The caller names the provider; adding it here would duplicate it.
		if err := config.Decode(opts, &cfg); err != nil {
			return nil, err
		}

		return &BinanceHistoricalProvider{
			baseProvider: baseProvider{
				id:     id,
				logger: logger,
			},
			startTime: cfg.StartTime,
			endTime:   cfg.EndTime,
			http:      &http.Client{},
			mu:        sync.Mutex{},
		}, nil
	}, func(opts map[string]any) (proto.ProviderAssetIndex, error) {
		if err := config.Decode(opts, &BinanceHistoricalConfig{}); err != nil {
			return nil, err
		}
		return &BinanceHistoricalAssetIndex{}, nil
	})
}

const (
	binanceBaseURL  = "https://api.binance.com/api/v3"
	binanceMaxLimit = 1000
)

var timeframeMap = map[proto.Timeframe]string{
	proto.Timeframe1m:  "1m",
	proto.Timeframe5m:  "5m",
	proto.Timeframe15m: "15m",
	proto.Timeframe1h:  "1h",
	proto.Timeframe1d:  "1d",
}

type BinanceHistoricalConfig struct {
	StartTime int64 `json:"startTime"` // Unix ms timestamp, 0 = unbounded
	EndTime   int64 `json:"endTime"`   // Unix ms timestamp, 0 = unbounded
}

func (c *BinanceHistoricalConfig) Validate() error {
	if c.StartTime < 0 || c.EndTime < 0 {
		return fmt.Errorf("'startTime' and 'endTime' must not be negative")
	}
	if c.StartTime != 0 && c.EndTime != 0 && c.EndTime <= c.StartTime {
		return fmt.Errorf("'endTime' (%d) must be after 'startTime' (%d)", c.EndTime, c.StartTime)
	}
	return nil
}

type BinanceHistoricalProvider struct {
	baseProvider
	startTime int64
	endTime   int64
	done      chan struct{}
	opened    bool
	closed    bool
	mu        sync.Mutex
	http      *http.Client
}

// BinanceHistoricalAssetIndex will index the venue's symbols, from its API.
type BinanceHistoricalAssetIndex struct{}

// List is not supported yet.
func (x *BinanceHistoricalAssetIndex) List() ([]proto.Asset, error) {
	return nil, errors.New("listing assets is not supported yet")
}

// Open checks a's timeframe and starts fetching its candles.
func (p *BinanceHistoricalProvider) Open(a proto.Asset) (<-chan proto.MarketData, <-chan error, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.opened {
		return nil, nil, fmt.Errorf("provider already opened")
	}
	if !a.Timeframe.IsValid() {
		return nil, nil, fmt.Errorf("invalid timeframe: %s", a.Timeframe)
	}
	if _, ok := timeframeMap[a.Timeframe]; !ok {
		return nil, nil, fmt.Errorf("unsupported timeframe for Binance: %s", a.Timeframe)
	}

	p.data = make(chan proto.MarketData, 100)
	p.errs = make(chan error, 10)
	p.done = make(chan struct{})

	p.logger.Info("opening provider...")
	p.opened = true

	go p.run(a)
	return p.data, p.errs, nil
}

func (p *BinanceHistoricalProvider) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.opened || p.closed {
		return
	}
	close(p.done)
	p.closed = true
}

func (p *BinanceHistoricalProvider) run(a proto.Asset) {
	defer close(p.data)
	defer close(p.errs)

	interval := timeframeMap[a.Timeframe]
	currentStart := p.startTime

	for {
		select {
		case <-p.done:
			return
		default:
		}

		if p.endTime > 0 && currentStart >= p.endTime {
			break
		}

		url := p.buildURL(a.Symbol, interval, currentStart)
		candles, err := p.fetchCandlesFromBinanceAPI(url)
		if err != nil {
			p.errs <- fmt.Errorf("failed to fetch candles for %s: %w", a.Symbol, err)
			return
		}
		p.logger.Debug(fmt.Sprintf("fetched %d candles for %s:%s", len(candles), a.Symbol, string(a.Timeframe)))

		if len(candles) == 0 {
			break
		}

		for _, candle := range candles {
			if p.endTime > 0 && candle.OpenTs > p.endTime {
				return
			}

			md := proto.MarketData{Candle: candle}

			select {
			case p.data <- md:
			case <-p.done:
				return
			}
		}

		lastCandle := candles[len(candles)-1]
		currentStart = lastCandle.CloseTs + 1

		if len(candles) < binanceMaxLimit {
			break
		}
	}
}

func (p *BinanceHistoricalProvider) buildURL(symbol, interval string, startTime int64) string {
	return fmt.Sprintf("%s/klines?symbol=%s&interval=%s&startTime=%d&limit=%d",
		binanceBaseURL, symbol, interval, startTime, binanceMaxLimit)
}

func (p *BinanceHistoricalProvider) fetchCandlesFromBinanceAPI(url string) ([]proto.Candle, error) {
	resp, err := p.http.Get(url)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %w", err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			fmt.Printf("Failed to close response body: %v\n", err)
		}
	}()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("API error (status %d): %s", resp.StatusCode, string(body))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	var rawKlines [][]interface{}
	if err := json.Unmarshal(body, &rawKlines); err != nil {
		return nil, fmt.Errorf("failed to parse JSON response: %w", err)
	}

	candles := make([]proto.Candle, 0, len(rawKlines))
	for _, raw := range rawKlines {
		candle, err := parseKlineResponse(raw)
		if err != nil {
			p.logger.Warn(fmt.Sprintf("failed to parse kline: %v", err))
			continue
		}
		candles = append(candles, candle)
	}

	return candles, nil
}

func parseKlineResponse(raw []interface{}) (candle proto.Candle, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("failed to parse kline: %v", r)
		}
	}()

	if len(raw) < 7 {
		return proto.Candle{}, fmt.Errorf("invalid kline data: expected at least 7 elements, got %d", len(raw))
	}

	open, _ := strconv.ParseFloat(raw[1].(string), 64)
	high, _ := strconv.ParseFloat(raw[2].(string), 64)
	low, _ := strconv.ParseFloat(raw[3].(string), 64)
	closePrice, _ := strconv.ParseFloat(raw[4].(string), 64)
	volume, _ := strconv.ParseFloat(raw[5].(string), 64)

	return proto.Candle{
		OpenTs:  int64(raw[0].(float64)),
		CloseTs: int64(raw[6].(float64)),
		Open:    open,
		High:    high,
		Low:     low,
		Close:   closePrice,
		Volume:  volume,
	}, nil
}
