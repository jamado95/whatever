# Stage 2 — stream identity and the provider lifecycle (sources, iteration 1)

## Context

[main.md](main.md) stage 2. Stage 1 left protocol untouched: the composition root expands each data
entry into `proto.Subscription`s, and a subscription is a direct stream's identity, carried by
`Stream.Sub`, `MarketData`, the exporter's `Row`, provider `Init` and the data layer's provider map.
A derived stream carries a synthetic one, whose `Provider` is `derived_<source ID>`. A provider's
lifecycle spreads over `Init`, `Streams()` and `Start`, and the engine runs `Init` before the data
layer exists.

This stage cuts both to their final shape. `Stream` holds its own identity, and `NewStreams` builds
the table from the direct streams and each data entry's `derive`. `DataProvider` is `ID`, `Open` and
`Close`, and each lane opens its provider, so the data layer owns the whole lifecycle. Stream IDs,
rows and the manifest do not change.

```
data[i] ──cmd: symbol × timeframe──▶ proto.Stream{Symbol, Timeframe, Provider: name}, derive[name] = data[i].derive
directs, derive ──proto.NewStreams──▶ stream table: direct, then derived (Provider "derived_<source ID>")
direct stream i ──cmd: reg.Providers.Create(type, options)──▶ providers[i] ──▶ _providers
data.New(streams, providers) ──Start, lane i──▶ providers[i].Open(Asset{Symbol, Timeframe}) ──▶ data, errs ──▶ normalise ──▶ align
```

Closes the main plan's open items on derived stream IDs and the manifest stream's `provider` field.

## Decisions

- **Derived stream IDs are kept**: `symbol:timeframe:derived_<source ID>`
  (`BTCUSDT:1h:derived_BTCUSDT:5m:binance`). Data entry names stay barred from the `derived_` prefix.
- **The `provider` naming stays.** Only the config block is called `data`. The manifest stream's
  `provider` field and `Streams.Provider(i)` keep their names, and both hold the data entry's name.
- **`Stream` holds its own identity**, in fields:

  ```go
  type Stream struct {
      Symbol    string
      Timeframe Timeframe // derived: the window
      Provider  string    // direct: its data entry's name; derived: "derived_" + source ID
      Kind      StreamKind
      Period    int64
      Window    int64
      Source    int
  }

  func (s Stream) ID() string // symbol:timeframe:provider
  ```

  - `ID()` reads only the stream's own fields, so a derived stream's ID is built as it is today.
  - `Stream` does not embed `Asset`: a derived stream would then carry an asset no provider serves
    ([sources.md](../../discussions/sources.md): no synthetic asset). Each lane builds its asset from
    the direct stream's symbol and timeframe.
  - `Streams.Provider(i)` stays: its own `Provider`, or its source's when derived. The rules' `data`
    filter and the manifest read it.
- **`NewStreams` takes the direct streams and each data entry's `derive`:**

  ```go
  func NewStreams(directs []Stream, derive map[string]map[Timeframe]TimeframeDerivationSet) *Streams
  ```

  - `directs` hold `Symbol`, `Timeframe` and `Provider`; `NewStreams` sets the rest.
  - `derive` is keyed by provider, then by direct timeframe. It is each entry's `derive` as written,
    so every direct stream of an entry at a timeframe derives the same windows. A nil map derives
    nothing.
  - It validates nothing, as today. `Load` checks the fields and `derive` once per entry
    (`internal/config/config.go`). `NewSubscription` and `Subscription.Validate`, which repeated those
    checks per stream, go.
- **`proto.Asset{Symbol, Timeframe}`**, in `provider.go`, is what a provider serves. It holds no
  provider name and no derivations.
- **`MarketData` is `{Candle, ReceivedAt}`**: each channel belongs to one stream.
- **`DataProvider` is `ID`, `Open` and `Close`:**

  ```go
  type DataProvider interface {
      ID() string
      // Open starts producing a's candles and returns its data and error channels, both closed once
      // the provider stops, at the end of its data or after Close. A provider opens once.
      Open(a Asset) (<-chan MarketData, <-chan error, error)
      // Close stops an open provider. Without Open, or called again, it does nothing.
      Close()
  }
  ```

  - `Init`'s checks and `Start` fold into `Open`.
  - `binance_csv` fills its template and checks that the file exists in `Open`.
  - `binance_historical` checks the timeframe in `Open`.
  - Factories stay inert.
- **`data.New` takes providers by direct stream index**, `[]proto.DataProvider`:
  - `New` checks that there is one provider per direct stream, that none is nil, and that no
    instance is shared, naming streams by ID.
  - Each lane opens its provider in `run`, with the stream's asset. Lanes open in stream-table order,
    as they start today.
  - An `Open` failure closes the layer, the lanes already running included, and returns
    `data: stream <ID>: open: <err>`.
- **Provider errors are logged per lane, with a `stream` field**, as the normaliser logs its drops.
  Each lane's error channel gets its own `pipe.Forward`, and the `pipe.FanIn` over errors goes.
  `Close` waits on each forwarder's done channel in turn. No new channel hop: the forwarders replace
  `FanIn`'s goroutines.
- **`_providers` is `[]proto.DataProvider` by direct stream index.** `data_logger` passes it to
  `data.New` unchanged; its `Init` loop goes.
- **The composition root builds the table first, then the providers.**
  - Per entry, in config order: its direct streams, symbol by symbol across its timeframes; its
    `derive` under its name; the provider declared twice, as in stage 1.
  - Then `NewStreams`.
  - Then, per entry, one provider per direct stream, placed at the stream's index (`Streams.Index`).
    An unregistered type or a factory error is reported once per entry, `data[i] (name).provider: …`,
    and that entry's streams get no providers.
  - Nothing in the composition root fails to build a direct stream now, so the stream table and the
    universes no longer wait on one.
- **`Row` names its stream**: `Row.Stream proto.Stream` in place of `Row.Sub`. JSONL rows keep their
  fields.
- **`MonitorSubscription.Subscription` becomes `Asset Asset`.**
- **`Logger.MarketData` drops its `symbol`, `provider` and `timeframe` fields.** `MarketData` no
  longer carries them. It has no callers and stays.
- **`subscription.go` becomes `timeframe.go`**, holding `Timeframe` and `TimeframeDerivationSet`.
  `DerivedProviderPrefix` moves to `stream.go`.
- **`RiskManager.Init` is untouched.** It reads `<-chan MarketData`, which no longer names a stream.
  Nothing implements it; [protocol.md](../../discussions/protocol.md) records it as an open question.
- **Removed:**
  - `proto.Subscription`, `NewSubscription`, `Subscription.ID` and `Subscription.Validate`;
  - `DataProvider.Subscription`, `Init`, `Streams` and `Start`, and `baseProvider`'s `sub`;
  - `MarketData.Subscription`;
  - `lane.Subscription`;
  - `components.subscriptions`, and the composition root's hold on a failed subscription.

## Before step 1

- Run `make run` and set its export (rows and manifest) aside.
- Run both benchmarks and record them below as the baseline.

  ```bash
  go test -run '^$' -bench Readiness -benchmem ./internal/engine/data/
  go test -run '^$' -bench Aggregate -benchmem ./internal/engine/data/
  ```

| Benchmark | Before step 1 | After step 2 |
|---|---|---|
| `BenchmarkReadiness/n=10` | 2519 ns/op, 0 allocs | 2577 ns/op, 0 allocs |
| `BenchmarkReadiness/n=100` | 42970 ns/op, 0 allocs | 43863 ns/op, 0 allocs |
| `BenchmarkReadiness/n=1000` | 513035 ns/op, 3 allocs | 549677 ns/op, 3 allocs |
| `BenchmarkAggregate/n=10` | 458.7 ns/op, 0 allocs | 458.7 ns/op, 0 allocs |
| `BenchmarkAggregate/n=100` | 4722 ns/op, 0 allocs | 4754 ns/op, 0 allocs |
| `BenchmarkAggregate/n=1000` | 58174 ns/op, 0 allocs | 61670 ns/op, 0 allocs |

After step 2: medians of 5 runs. The n=1000 gap is the machine: run back to back, step 1 and step 2
medians are within 2% (Readiness 533k and 538k, Aggregate 62.2k and 63.0k ns/op), each run's spread
about ±3%.

## Step 1 — the provider lifecycle

`Stream` keeps `Sub` for this step. Each lane builds its asset from `Sub.Symbol` and
`Sub.Timeframe`.

### Changes — `internal/protocol/provider.go`

- `Asset{Symbol string; Timeframe Timeframe}`.
- `MarketData` without `Subscription`.
- `DataProvider` as above.

### Changes — `internal/domains/provider`

- `embedding.go`: `baseProvider` keeps `id`, `data`, `errs` and `logger`; `sub`, `Subscription()`
  and `Streams()` go.
- `binance_csv.go`:
  - `Open(a)`, under `mu`: a second call is an error. It fills `path` from `a`, checks that the file
    exists (the error names the filled path), makes the channels and `done` as `Init` does today,
    starts `run` and returns the channels.
  - `Close` closes `done` once, and only after `Open`.
  - `started` becomes `opened`.
  - `run` sends `MarketData{Candle: c}`.
- `binance_historical.go`: `Open(a)` checks the timeframe as `Init` does, makes the channels and
  starts `run(a)`, which reads the symbol and timeframe from `a`. `Close` is as above.

### Changes — `internal/engine/data`

- `data.go`:
  - `New` and `newDataPipeline` take `providers []proto.DataProvider`. Errors:
    - `data: %d providers for %d direct streams`;
    - `data: stream %s has no provider`;
    - `data: streams %s and %s share one provider instance`.
  - `Start` wraps an `Open` failure as `data: stream %s: open: %w`. It forwards each running lane's
    errors, logging them with the lane's logger.
  - `errsDone` becomes one done channel per running lane, which `Close` waits on in turn.
- `lane.go`:
  - `lane` holds its provider, `asset`, `id` and `log` (the layer's logger with its `stream`), built
    by `newLane` from its stream. It no longer holds `data` and `errs`.
  - `run` opens the provider with `asset`, registers `Close` on the run context, and chains normalise
    and align over the data channel.
  - `Subscription()` goes.
- `datatest/datatest.go`: `Sample.Provider(t, a proto.Asset)` returns the provider unopened.

### Changes — `internal/engine/data_logger.go`

- `_providers` is `config.Dep[[]proto.DataProvider]`, and `DataLogger.providers` is a slice.
- `Run` loses the `Init` loop. The type's comment says the data layer opens the providers.

### Changes — `internal/logger/logger.go`

`MarketData` drops its three identity fields.

### Changes — `cmd`

- `instantiate.go`:
  - `components.providers` is `[]proto.DataProvider`, indexed by direct stream.
  - `addData` builds the subscriptions and checks for a provider declared twice, as today. Once the
    table is built, `addProviders` builds each entry's providers at their streams' indices.
  - `created provider: <type> for <stream ID>` is logged per instance.
- `wire.go`: dependencies are unresolved without a table, or when a direct stream has no provider.

### Tests

- `internal/domains/provider/binance_csv_test.go`:
  - `firstCandle` opens.
  - `TestInitFillsTemplate` and `TestInitMissingFilledFile` become `TestOpenFillsTemplate` and
    `TestOpenMissingFilledFile`.
  - New: a second `Open` is an error; `Close` without `Open`, and `Close` twice, do nothing.
- `internal/engine/data/data_test.go`:
  - `fakeProvider` has `Open` (`opens`, `openErr`, `delay`) in place of `Init`, `Streams` and
    `Start`. `fakes` returns the fakes and the providers by index.
  - `TestNew`: a nil provider and a shared instance are errors naming the stream; so is a count that
    is not one provider per direct stream.
  - `TestDataPipelineStart`: an `Open` failure names its stream and closes the lanes already
    running; later lanes never open.
  - `TestDataPipelineProviderErrors`: each logged error carries its stream.
  - `TestDataPipelineReference` builds its providers through `datatest`.
- `internal/engine/data/lane_test.go`: each provider opens once and closes once the context is
  cancelled.
- `internal/engine/data_logger_test.go`:
  - `barProvider` has `Open`, and `newTestDataLogger` places each at its stream's index.
  - `TestDataLoggerFactory`: no provider opened.
  - `TestDataLoggerFailures`: `provider init` goes; `provider start` becomes `provider open`, its error
    naming the stream; `exporter init` opens no provider.
- `internal/engine/features/reference_test.go`: providers by index, through `datatest`.
- `cmd/wire_test.go`:
  - `stubProvider` has `Open`, and `stubComponents` holds providers by index.
  - `TestWireSubscriptionWithoutProvider` becomes a stream without a provider (`nil` at its index).
- `cmd/instantiate_test.go`, `TestInstantiateData`:
  - `built`: one distinct instance at each direct stream's index.
  - `providers failing`: no providers.

### Acceptance

- `go test ./...` clean, `TestDataPipelineReference` and `TestFeaturesReference` run, not skipped.
- `make run`'s export equals the set-aside one.
- `make validate` and `make validate CONFIG=configs/all_features_1h.json` clean.
- `make check` clean.

## Step 2 — stream identity

### Changes — `internal/protocol`

- `subscription.go` → `timeframe.go`: `Subscription`, `NewSubscription`, `ID` and `Validate` go.
- `stream.go`:
  - `Stream` as above, with `ID()`.
  - `NewStreams(directs, derive)`: a derived stream is `Stream{Symbol, Timeframe: window, Provider:
    DerivedProviderPrefix + source.ID(), …}`, sorted as today.
  - `Provider(i)` reads `Provider`.
  - `DerivedProviderPrefix` moves here: it marks a derived stream's `Provider`, and data entry names
    may not use it.
- `exporter.go`: `Row.Stream Stream`, the stream's ID, symbol and timeframe.
- `monitor.go`: `MonitorSubscription.Asset Asset`.

### Changes — readers

`.Sub.X` becomes `.X` throughout:

- `internal/engine/data`: `lane.go` (the asset from the stream's fields), `normalise.go`,
  `buffer.go`.
- `internal/engine/features/graph.go`.
- `internal/domains/features/features.go`: `corr`'s bar-length check.
- `internal/domains/universe/rules.go`: `matches`.
- `internal/domains/exporter/jsonl_exporter.go`: `row.Stream`.
- `internal/engine/data_logger.go`: `consume` fills `row.Stream`; `Describe`.
- `internal/config/config.go`: `DataConfig`'s comment says the composition root builds its direct
  streams and passes its `derive` to `proto.NewStreams`.

### Changes — `cmd/instantiate.go`

- `addData`:
  - per entry, its direct streams `proto.Stream{Symbol, Timeframe, Provider: name}` and
    `derive[name] = dc.Derive`, plus the provider declared twice;
  - then `c.streams = proto.NewStreams(directs, derive)`;
  - then each entry's providers by index.
- `components.subscriptions` goes. `instantiate` builds the universes once the table exists.

### Tests

- `internal/protocol/stream_test.go`:
  - `sub` and `testSubs` become helpers returning the directs and their `derive`; the cases keep
    their IDs.
  - New: `ID()` of a literal `Stream`.
  - New: `derive` applies to every direct stream of its provider at its timeframe, and not to
    another provider's.
- `internal/protocol/timeframe_test.go` (from `subscription_test.go`): the `Subscription` tests go.
- `internal/config/config_test.go`: `TestSubscriptionID` goes.
- Every table built from `proto.Subscription`s moves to `NewStreams(directs, derive)`, through each
  package's helpers:
  - `internal/protocol/universe_test.go`;
  - `internal/engine/data/*_test.go`, the benchmarks included;
  - `internal/engine/features/*_test.go`, `bench_test.go` included;
  - `internal/engine/data_logger_test.go`;
  - `internal/domains/universe/rules_test.go`;
  - `internal/domains/features/features_test.go`;
  - `cmd/*_test.go`.
- `internal/domains/exporter/jsonl_exporter_test.go`: rows carry a `Stream`.
- `cmd/instantiate_test.go`, `TestInstantiateData`:
  - `built` reads the directs in table order, with their entry names, and the derived streams from
    each entry's `derive`;
  - `a subscription failing` goes. Its errors are `Load`'s, covered in `config_test.go`.

### Acceptance

- `go test ./...` clean, `TestDataPipelineReference` and `TestFeaturesReference` run, not skipped.
- `make run`'s export equals the set-aside one.
- `go test ./cmd -run TestDescribe` passes without `-update`.
- `make validate` and `make validate CONFIG=configs/all_features_1h.json` clean.
- The benchmarks, recorded above, are no slower than the baseline.
- `make check` clean.

## Step 3 — documentation

- `docs/Architecture.md`:
  - `internal/engine/data`: `New` takes the stream table and one provider per direct stream, which
    its lanes open.
  - `internal/protocol`: each entry of the stream table holds its identity; the exporter's `Row`
    names its stream.
  - § Design Rules: the composition root builds the stream table from each data entry's direct
    streams and `derive`, and one provider instance per direct stream. I/O belongs in `Open`.
- [protocol.md](../../discussions/protocol.md):
  - § Current Understanding: `Asset`, the stream table's identity, `NewStreams`' input.
  - The 2026-11-18 decision's `NewSubscription` example.
  - Solution: this stage.
  - Open Questions: `RiskManager.Init`'s `MarketData` carries no stream.
- [data-layer.md](../../discussions/data-layer.md):
  - § Contract: `Open` and `Close`, `Asset`, `MarketData`.
  - Known gaps 4 and 5: one asset per instance; `Close` without `Open` does nothing.
  - The multi-symbol options and open question: `Open` over several assets.
- [data-layer-v2.md](../../discussions/data-layer-v2.md):
  - § Module and stages: the input.
  - § Subscriptions and the grid: `derive` passed to `NewStreams` per entry.
  - § Consumption's lifecycle: lanes open their providers.
  - § Solution's API sketch.
  - Open Questions' multiplexing.
  - Prose that says a subscription where it means a direct stream.
- [config.md](../../discussions/config.md):
  - § Path from file to component and its paragraph on held-back blocks.
  - § Decisions: config parses, the composition root builds; the held-back subscription goes.
  - The locations table: `NewSubscription` goes; `addData` builds the directs and `derive`.
  - WIP's `NewSubscription` mention.
- [engine.md](../../discussions/engine.md): the composition root builds the stream table, then one
  provider per direct stream; run length, `Open`.
- [features.md](../../discussions/features.md): a direct stream's ID; the stream table's row.
- `configs/README.md` § Common errors: a missing CSV file fails with
  `data: stream NOPEUSDT:1h:binance: open: file does not exist: …`.
- [sources.md](../../discussions/sources.md):
  - § Current Understanding § Code: the starting point, as stage 1 recorded for the config.
  - Decisions record derived IDs kept and the `provider` naming.
  - The two open questions close.
  - Solution references this doc.
  - WIP.
- [main.md](main.md):
  - Stage 2 implemented, with this doc linked; iteration 1 done.
  - The open items close: derived stream IDs kept; the manifest stream's `provider` field kept.
- [README.md](../../discussions/README.md): the sources row.

## Out of scope

- `Assets()`, filters and globs (stage 3).
- One provider instance per data entry, multiplexing its streams.
- A contract for `RiskManager`.
- The manifest's shape, and stream IDs.

## Verification

```bash
# before step 1: set aside make run's export; record the baseline
make run
go test -run '^$' -bench Readiness -benchmem ./internal/engine/data/
go test -run '^$' -bench Aggregate -benchmem ./internal/engine/data/
# step 1
go test ./...
make run
make validate
make validate CONFIG=configs/all_features_1h.json
# step 2, then the benchmarks again
go test ./...
go test ./cmd -run TestDescribe
make run
make validate
make validate CONFIG=configs/all_features_1h.json
# every step
make check
```
