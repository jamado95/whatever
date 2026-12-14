# Scripts

## binance_download_klines.go

Downloads historical kline (candlestick) data from Binance public archives.

### Usage

```bash
go run cmd/scripts/binance_download_klines/binance_download_klines.go -symbol BTCUSDT -interval 1h -start 2024-01-01 -end 2024-03-01 -out ./data/binance
```

### Flags

| Flag | Required | Description |
|------|----------|-------------|
| `-symbol` | Yes | Trading pair symbol (e.g., BTCUSDT, ETHUSDT) |
| `-interval` | Yes | Kline interval (1m, 5m, 15m, 1h, 4h, 1d, etc.) |
| `-start` | Yes | Start date in YYYY-MM-DD format |
| `-end` | Yes | End date in YYYY-MM-DD format |
| `-out` | No | Output directory (default: ./data/binance) |

### Output

Creates a CSV file named `{SYMBOL}-{INTERVAL}-{START_MONTH}.csv` in the output directory.

### Examples

```bash
# Download January 2024 hourly data for BTCUSDT
go run cmd/scripts/binance_download_klines/binance_download_klines.go -symbol BTCUSDT -interval 1h -start 2024-01-01 -end 2024-01-31 -out ./data/binance

# Download Q1 2024 daily data for ETHUSDT
go run cmd/scripts/binance_download_klines/binance_download_klines.go -symbol ETHUSDT -interval 1d -start 2024-01-01 -end 2024-03-31 -out ./data/binance
```

---

## coinbase_download_candles.go

Downloads historical candles from the public candles endpoints of the Coinbase Exchange API (300 candles per request) and the Advanced Trade API (350), spreading products across both. Data notes: `data/coinbase/README.md`.

### Usage

```bash
go run cmd/scripts/coinbase_download_candles/coinbase_download_candles.go -product all -interval 1d,1h -out ./data/coinbase
```

### Flags

| Flag | Required | Description |
|------|----------|-------------|
| `-product` | Yes | Product id (e.g., BTC-USD), comma-separated ids, or `all` for every online product |
| `-interval` | Yes | Comma-separated intervals: 1m, 5m, 15m, 1h, 6h, 1d |
| `-start` | No | Start date in YYYY-MM-DD format (default: each product's first traded day) |
| `-end` | No | End date in YYYY-MM-DD format, exclusive (default: now) |
| `-out` | No | Output directory (default: ./data/coinbase) |
| `-sources` | No | Comma-separated APIs to spread products across: `exchange`, `advtrade` (default: both) |
| `-rps` | No | Requests per second per API (default: 9; public limit is about 10) |
| `-workers` | No | Products downloaded concurrently per API (default: 4) |
| `-fill` | No | Instead of downloading, fill gaps between the pages of existing `.jsonl` files in the years of [start, end) (see below) |

### Output

One file per product, interval and calendar year, `{ID}/{ID}-{INTERVAL}-{YYYY}-01_{SOURCE}.jsonl` (`_exchange` or `_advtrade`), holding the API's response bodies byte for byte, one page per line, newest page first. With `-product all`, also saves the Exchange `/products` response as `products.json`. Each market is fetched from the newest candle back to its earliest one; without `-start`, the walk continues past the first traded daily candle until a page has no traded candle. Years that already have a `.jsonl` file are skipped, so an interrupted run resumes; delete it to refetch. Files in other formats from earlier downloads are left alone and do not count.

With `-fill`, each existing `.jsonl` (with `-product all`, every product directory under `-out`) is scanned for time between consecutive non-empty pages; those candles are fetched from the file's own API and their bodies inserted between the pages, keeping the file newest page first. Builds before the fix dropped one candle per page in a current-year file (pages started from an unaligned "now"). A gap with no trades comes back empty on both APIs and is re-requested on every fill.

---

## binance_market_info.go

Fetches live market data from the Binance REST API.

### Usage

```bash
go run cmd/scripts/binance_market_info/binance_market_info.go -cmd <command> [flags]
```

### Commands

| Command | Description |
|---------|-------------|
| `pairs` | List available trading pairs |
| `ticker` | Get 24h stats for a single symbol |
| `tickers` | Get 24h stats for all symbols |

### Flags

| Flag | Description |
|------|-------------|
| `-cmd` | Command to run (pairs, ticker, tickers) |
| `-quote` | Filter by quote asset (e.g., USDT, BTC) |
| `-symbol` | Symbol for ticker command |
| `-search` | Search term for pair names |
| `-json` | Output as JSON instead of table |

### Examples

```bash
# List all USDT trading pairs
go run cmd/scripts/binance_market_info/binance_market_info.go -cmd pairs -quote USDT

# Search for BTC pairs
go run cmd/scripts/binance_market_info/binance_market_info.go -cmd pairs -search BTC

# Get 24h ticker for BTCUSDT
go run cmd/scripts/binance_market_info/binance_market_info.go -cmd ticker -symbol BTCUSDT

# Get all USDT tickers
go run cmd/scripts/binance_market_info/binance_market_info.go -cmd tickers -quote USDT

# Output pairs as JSON
go run cmd/scripts/binance_market_info/binance_market_info.go -cmd pairs -quote USDT -json
```
