# Data Layer

## Topic

The data layer ingests market data from heterogeneous sources (static files, REST APIs, live streams) and normalises it into a single internal representation consumed by the rest of the
pipeline. It is the boundary between third-party data formats and the engine's domain types.

Objective of this discussion: establish what the data layer currently guarantees, where the
current contract will break as we add live streams, multiple assets and non-candle data, and what should change before the backtesting engine is built on top of it.

**Continued in [[data-layer-v2]] (WIP)** — the data layer as the engine's first layer, the
`internal/engine/data` module: ingestion, alignment, rolling aggregation, ordering, frame readiness
and the `FrameBuffer`. This document remains the reference for providers and venue normalisation.

## Current Understanding

### Contract

A provider type is two types, both in `internal/protocol/provider.go` and registered in one
`reg.Providers.Register` call: `proto.DataProvider`, which is `ID`, `Open` and `Close`, and its
`proto.ProviderAssetIndex`:

```
DataProvider:        Open(a Asset) (<-chan MarketData, <-chan error, error) -> Close()
ProviderAssetIndex:  List() ([]Asset, error)
```

`List` returns what the provider type can serve under a data entry's provider options, and may do I/O.
The composition root builds one index per data entry, on every run and dry run, and builds the entry's
streams from the assets its filters match ([[sources]]).

`Open` checks the provider's configuration against the asset, creates its channels, starts the
producing goroutine and returns the read ends; both close once the provider stops, at the end of its
data or after `Close`. A provider opens once: a second `Open` is an error. `Close` signals a `done`
channel; without `Open`, or called again, it does nothing. Each lane of the data layer opens its
provider with its stream's asset when the layer starts ([[data-layer-v2]] § Consumption).

Normalised types (`internal/protocol/provider.go`):
- `Candle{OpenTs, CloseTs, Open, High, Low, Close, Volume}` — OHLCV only, ms epoch timestamps.
- `MarketData{Candle, ReceivedAt *int64}` — a provider's data channel belongs to one stream, so it
  names none.
- `Asset{Symbol, Timeframe}` — what a provider serves: exactly one symbol and one timeframe per
  provider instance.
- `Timeframe` is a closed enum (`1m`, `5m`, `15m`, `1h`, `1d`) with `IsValid()`.

### Implementations

| Provider | File | State |
|---|---|---|
| `binance_csv` | `internal/domains/provider/binance_csv.go` | Working. Reads Binance monthly kline CSVs, 12-column layout, no header row expected. Its assets are the files its `file` template matches, each symbol and timeframe read from the path. |
| `binance_historical` | `internal/domains/provider/binance_historical.go` | Not usable from a config: its asset index's `List` is an error until it lists them from its API ([[sources]] § Open Questions). See also "start/end window" below. |
| live / websocket | — | Does not exist. |

`binance_csv` pushes into 1000-buffered `data` and `errs` channels, `binance_historical` into a
100-buffered `data` and a 10-buffered `errs` channel; both select on `done` to abort. `binance_historical` paginates by 1000-candle pages,
advancing `startTime` to `lastCandle.CloseTs + 1`.

Auxiliary tooling exists outside the engine: `cmd/scripts/binance_download_klines` fetches the CSVs
that `binance_csv` reads, and `cmd/scripts/binance_market_info/` queries symbols/tickers.

### Known gaps and defects

1. **`binance_historical` time window is never applied.** ~~Resolved~~ — see [[config]]. The
   factory asserted `opts["startTime"].(int64)` against a map that only ever holds `float64`, so
   the window was always `0`. It now decodes into a typed struct; regression test in
   `binance_historical_test.go`. The provider still has never run against a bounded range in
   practice — worth exercising once.
2. **`ReceivedAt` is declared but never populated** by either provider. Anything that wants to
   reason about ingestion latency, or to distinguish event time from arrival time, has no data.
   `Timestamp()` deliberately uses `CloseTs` (event time) instead — see Decisions.
3. **No retry, backoff or rate limiting** in the HTTP provider. A single non-200 response pushes
   one error and terminates the stream permanently (`binance_historical.go:157`).
4. **One asset per provider instance.** The composition root builds one instance per direct
   stream from its data entry's provider block ([[sources]]); a venue that multiplexes symbols on one
   socket still gets one connection per stream.
5. **Close-before-Start.** ~~Resolved~~ — `Close` without `Open`, or called again, does nothing; a
   second `Open` is an error ([[sources]] stage 2).
6. **CSV parsing assumes headerless files.** Binance has added header rows to some newer archive
   files; those would emit a parse error per file rather than being skipped. Currently benign
   because the local `data/` archives are headerless.
7. **2025+ archives use µs timestamps.** ~~Resolved~~ — `parseCsvRecordToCandle` scales them to ms
   (data layer v2 stage 3), so `data_logger` gets the fix too. Binance spot kline archives from
   2025-01 onwards carry microsecond `OpenTime`/`CloseTime` (e.g.
   `data/BTCUSDC/BTCUSDC-5m-2025-01.csv`). `scripts/csv_quality.py` reports the unit per file.

## Decisions

- **Event time (`Candle.CloseTs`) is the canonical timestamp**, not arrival time — the only choice
  that makes replay and live operation behave identically. The data layer's columns are placed by it.
- **Candle-close is the unit of ingestion.** Closed candles only, no partial-bar updates, which
  removes look-ahead ambiguity by construction.
- **Normalisation happens inside the provider**, so adding a venue never touches downstream code.
- **Providers are registry-constructed from `map[string]any` options**, uniform with every other
  component; each declares a config struct decoded strictly — see [[config]], and [[engine]] for
  the DI side.
- **Providers are unbounded streams.** `Open` takes no limit; run length is bounded by the engine
  (e.g. the `data_logger` frame limit), which closes the data layer and its providers — see
  [[engine]].

## Solution

Current design — provider owns a goroutine, pushes onto channels, and is paced downstream: the data
layer's lanes block on ring capacity, and the engine's pacer releases frames ([[data-layer-v2]]).
This keeps backpressure control out of the provider, which is what lets the same provider serve
unpaced and fixed-interval replay.

Options considered for the multi-symbol problem:

- **N provider instances, one per direct stream** (today). Simple, no interface change, but
  instance count grows with symbols × timeframes and each carries its own HTTP client and
  goroutine. Each lane reads its own provider.
- **`Open` over several assets — one provider, many streams.** Fewer connections (important for
  websockets, where venues multiplex many symbols on one socket), but the provider must then
  either interleave into one channel (requiring downstream demux) or return a channel pair per
  asset.
- **Provider returns a keyed map of channels.** Most explicit, largest interface change.

Not yet decided. The websocket provider is the forcing function — venue-side multiplexing makes
option 2 or 3 substantially more natural, so this should be settled before that work starts.

## Open Questions

- Multi-symbol: which of the three options above? Does `Asset` need to carry a venue/market identifier once we have more than Binance?
- Non-candle data: tick, trade and order-book snapshots do not fit `Candle`. Does `MarketData`
  become an interface / sum type, or do we add parallel `TickData`/`BookData` streams with their
  own provider interface?
- Options and futures (per `Protocol.md`) need instrument metadata — expiry, strike, contract size, funding. Where does an instrument/reference-data concept live? It is not currently modelled anywhere.
- Gap and integrity handling: missing candles, exchange halts, duplicate timestamps, and malformed candles (e.g. zero `CloseTs`). The v1 path's `SortedWindow` accepted out-of-order and duplicate entries and rejected only zero-timestamp candles, dropped downstream with a warning — a stopgap rather than validation. Robustness work to review: should the provider guarantee a contiguous, deduplicated, monotonic, well-formed sequence at ingestion, or should the engine validate? Ingestion is the natural boundary, since a candle that fails here should never reach features at all. Answered for data layer v2: providers keep venue format and the ms contract; the data layer's lanes validate (timestamps, OHLCV, span, due column) and drop duplicates and out-of-order candles, logging them ([[data-layer-v2]] § Normalisation); the v1 path is deleted (`docs/plans/v1-retirement.md`).
- Does the data layer own historical warm-up (fetch N candles before live start so features have
  lookback), or is that the engine's job?
- FX and equities need session/calendar awareness (market hours, holidays) that crypto does not. Does that belong here or in a separate calendar service? Deferred: to be added later as a module inside the data layer ([[data-layer-v2]]).

## WIP

- Data layer V2 implemented for replay in [[data-layer-v2]].
- Working end to end: `binance_csv` → data layer → feature engine → JSONL export via the
  `data_logger` engine. This is the only exercised path in the codebase.
- `binance_historical` is registered, but no data entry can use it until it lists its assets; it has probably never run against a bounded range.
- No live provider, no non-crypto provider.

## Resources

- `internal/protocol/provider.go`, `internal/domains/provider/`
- `docs/Protocol.md` § Data layer
- `cmd/scripts/binance_download_klines/`, `cmd/scripts/README.md`
- Related: [[data-layer-v2]] (continuation), [[features]] (consumer of `MarketData`), [[engine]]
  (lifecycle and pacing), [[sources]] (data entries, `Asset`)
