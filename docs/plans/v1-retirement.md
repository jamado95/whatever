# V1 retirement — one data layer, one feature engine

## Context

The data layer v2 (`docs/plans/data-layer-v2`) and the feature engine (`docs/plans/features-layer-v2`)
are complete and run in `data_logger_v2`, the default engine. The v1 path is still compiled beside
them, and the composition root, registry and protocol carry both:

```
v1   provider ─▶ FeatureChain (originals, Snapshot, SortedWindow) ─▶ SynchronizerV2 (OrderedFanIn)
       ─▶ Ticker.Gate ─▶ SyncEventV2 ─▶ data_logger: Exporter          (signal_logger, full: FanOut ─▶ Strategy)
v2   providers ─▶ data.DataPipeline ─▶ frame.View ─▶ Pacer ─▶ features.Engine.Step ─▶ data_logger_v2: ExporterV2

cmd  addFeature (reg.Features) + addFeatureV2 (reg.FeatureTypes); addExporter into both registries;
     _features, _featuresv2, _exporter, _exporterv2, _subscriptions, _strategies
```

[features.md](../discussions/features.md) and [data-layer-v2.md](../discussions/data-layer-v2.md)
already decide that the originals, `Snapshot`, `SortedWindow`, `FeatureChain`, `SynchronizerV2` and
`Ticker` leave with `data_logger`. Agreed 2026-12-05: the cleanup also removes the v1 path's
consumers — `signal_logger`, `full` and the strategy contract on `SyncEventV2` — and the v2 names
become the canonical ones. No discussion document of its own: the decisions live in the discussions
below, each updated by this plan.

```
after
     providers ─▶ data.DataPipeline ─▶ frame.View ─▶ Pacer ─▶ features.Engine.Step ─▶ data_logger: Exporter
cmd  addFeature (reg.Features); addExporter (reg.Exporters); _streams, _providers, _features, _universes, _exporter
```

Six steps, implemented in order. After each the changes stay unstaged for review; the step is
committed once approved, then the next starts. Each step leaves the tree building and its tests green.

1. Engines: v1 `data_logger`, `signal_logger`, `full` and the strategy contract go; `data_logger_v2`
   becomes `data_logger`.
2. The v1 runtime: `SynchronizerV2`, `Ticker`, `FanOut`, `OrderedFanIn`, `SyncEventV2`.
3. Features: the originals, `FeatureChain`, `Snapshot`, `SortedWindow` go; `featuresv2` becomes
   `internal/domains/features`, `reg.FeatureTypes` becomes `reg.Features`.
4. Exporter: the v1 exporter goes; `ExporterV2` becomes `Exporter`.
5. Architecture and discussions.
6. Rounding: the ports' 6-decimal rounding goes (added at review, 2026-12-06).

Executes on `feature/v1-retirement`, branched from `main` at `fbcc0d6`, in a worktree
(`.claude/worktrees/v1-retirement`); one PR into `main`.

## Decisions

- **Retire, don't deprecate.** Everything only the v1 path or its consumers use is deleted, with the
  code its deletion leaves without a caller. Code that was already uncalled before this plan stays
  (Out of scope).
- **The strategy contract goes with its input.** `proto.Strategy.Init(<-chan *SyncEventV2)` reads the
  v1 synchronizer's output; its only implementation, `buy_the_dip` (`wip` tag), does not compile
  against it. Deleted: `proto.Strategy`, `reg.Strategies`, `internal/domains/strategy`, the
  `strategies` config blocks and their wiring. The strategy layer is rebuilt on `FeaturesView`
  ([[strategy-layer]]). `Signal`, `RiskManager`, `Executor` and `Monitor` stay: they do not depend on
  v1.
- **v2 names become canonical.** `data_logger_v2` → `data_logger` (engine type, file, config
  `configs/data_logger.json`, export prefix `data_logger_<first>_<last>.jsonl`, which follows the
  engine type); `internal/domains/featuresv2` (`featv2`) → `internal/domains/features` (`features`,
  imported as `feat` beside `internal/engine/features`); `reg.FeatureTypes` → `reg.Features`;
  `ExporterV2`, `ExportersV2`, `JSONLExporterV2` → `Exporter`, `Exporters`, `JSONLExporter`;
  `_featuresv2`, `_exporterv2` → `_features`, `_exporter`.
- **The pacer is named for what it is.** With `timing.Ticker` gone, the `ticker` block only selects a
  `timing.Pacer`. Raised at review 2026-12-05: `ticker.go` → `pacer.go`; `TickerType`, `TickerConfig`,
  `ValidTickerTypes` → `PacerType`, `PacerConfig`, `ValidPacerTypes`; the options block `ticker` →
  `pacer`; its type `realtime` → `unpaced` (`Realtime`, `FixedInterval` → `Unpaced`, `Fixed`),
  matching `timing.Unpaced`: the mode never waits, and "realtime" would collide with a future
  factor mode at factor 1 ([[pipeline-runtime]]). `fixed` keeps its name. A config with `ticker`
  is an unknown-field error.
- **A component is replaced and renamed in one step.** The v1 form's deletion frees the name, so the
  v2 form takes it in the same diff: no step renames something a later step renames again.
- **Output correctness: one value test per feature type, in its domain package.** Agreed
  2026-12-05: `ported_test.go` goes, and neither output correctness nor data coverage drops.
  - **Per type, synthetic.** `internal/domains/features/<type>_test.go` holds `Test<Type>`: the
    node's output over synthetic inputs against hand-computed values, warm-up absence and every edge
    case. `TestReturns`, `TestZScore` and `TestCorr` exist (in `featv2_test.go`) and move to their
    files; `TestSMA`, `TestEMA`, `TestRSI`, `TestVWAP` and `TestEngulfing` are new. Before the
    originals are deleted, each new expected value is checked once against the original (not
    committed), so the tests pin the maths `TestPortedReference` held the ports to.
  - **Every type, real data.** `TestPortedReference`'s check moves into `TestFeaturesReference`:
    brute-force references for `sma`, `ema`, `rsi`, `vwap` and `engulfing_candle`, over the variants
    it compares, join those of `returns`, `zscore` and `corr`, so every type's output is checked at
    every frame and coordinate of the sample, as today. They follow the definitions (windowed `ema`
    seeded with an SMA inside `2 × period`, simple-average `rsi`, rolling `vwap` over typical price,
    strict engulfing, 6-decimal rounding), compared exactly.
  - **Data coverage.** The sample takes the ported test's shapes, for BTCUSDT and ETHUSDT: 5m
    deriving 1h and 1d beside direct 1h and 1d, `sma_100` reading 100 bars of a rolling 1d through
    the feature engine's candle copies; no other feature test runs a 1d stream. `corr` stays on the
    seven sub-daily pairs: on a 1d pair, `corr_100-returns_12` would have values only in the sample's
    last days. `TestPortedLookbackCap`'s boundary (365 accepted, 366 rejected naming the stream, on a
    direct 1d stream) moves to `data.TestNew`, which checks only 400, as plain lookbacks.
  - **The real-data test stays in `internal/engine/features`.** It runs the data layer and the feature
    engine, which the domain package cannot import (the engine imports it; domains import only
    protocol). It is the engine's dataset test, as `TestDataPipelineReference` is the data layer's:
    both sample through `datatest`, skip without the CSVs and run with `-run Reference`. Alternative:
    one package holding both dataset tests and `datatest` — rejected, both use their package's
    internal test helpers, and the move only groups them.
- **`scripts/plot_market_data.py` stays.** It reads only the retired engine's flat records; nothing
  new produces them, existing exports still render. Its replacement is the UI's Data view. `make plot`
  and `make quick-plot` stay, documented as such. Alternative: delete the script and both targets now.
- **No behaviour change through step 5.** The default config's export is row-for-row identical
  before and after, only its file name changes (Verification). Step 6 changes values (step 6).

## Step 1 — engines and the strategy contract

### Changes

- `internal/engine/data_logger.go`, `data_logger_test.go` (v1), `signal_logger.go`, `full.go`:
  deleted. `DataLoggerOptions` and `parseDataLoggerOptions`, shared with v2, move into the v2 file.
- `internal/engine/data_logger_v2.go` → `data_logger.go`, `data_logger_v2_test.go` →
  `data_logger_test.go`: `DataLoggerV2ID` → `DataLoggerID` (`"data_logger"`), `DataLoggerV2` →
  `DataLogger`, log and doc text (`data logger v2 stream complete` → `data logger stream complete`).
- `internal/domains/strategy` (`buy_the_dip.go`, `start.go`): deleted, with its side-effect import in
  `cmd/main.go`.
- `internal/protocol/strategy.go`: `Strategy` deleted; `Signal` stays (`RiskManager` reads it).
- `internal/registry/registry.go`: `Strategies` deleted.
- `internal/config/config.go`: `Config.Strategies`, `EngineConfig.Strategies` and
  `ComponentConfig.Subscriptions` (a strategy's references) deleted; a `strategies` key is now an
  unknown field. Comments naming them updated.
- `cmd/instantiate.go`: `strategies`, `addStrategy` deleted. `cmd/wire.go`: the strategy reference
  checks, `_strategies` and `_subscriptions` (read by v1 `data_logger` only) deleted.
- `cmd/main.go`: `defaultConfigPath` → `configs/data_logger.json`.
- `configs/data_logger.json` (v1) deleted; `configs/data_logger_v2.json` → `configs/data_logger.json`,
  engine type `data_logger`, `"strategies": []` dropped.
- `Makefile`: `CONFIG` default; the `plot` usage example's file name.

### Tests

- `cmd/main_test.go`: `TestBuildUnresolvedStrategySubscription` and `TestBuildDataLoggerRejectsDerivations`
  deleted; `TestBuildDataLoggerV2AcceptsDerivations` → `TestBuildDataLoggerAcceptsDerivations`;
  every config builds `data_logger` (v2 dependencies), expected messages say `data_logger`.
- `cmd/wire_test.go`: `TestWireMissingEngineStrategy` deleted; the strategy part of
  `TestWireWithoutSubscriptions` dropped. `cmd/instantiate_test.go`: ghost strategies dropped from
  `TestInstantiateAccumulatesErrors` and `TestInstantiateSkipsDisabled`.
- `internal/config/config_test.go`: `TestStrategySubscriptionsReserved` → a `strategies` key is
  rejected as unknown; fixtures drop `strategies`.
- `internal/engine/data_logger_test.go` (v1): deleted; its limit, run-to-end and fixed-pacing stop
  behaviours are covered on the v2 engine (`Limit`, `Exports`, `FixedPacerSkew`, `Stop`).
  `data_logger_v2_test.go` → `data_logger_test.go`: `TestDataLoggerV2*` → `TestDataLogger*`,
  messages.

### Documentation

- `docs/Commands.md`: § Build & run (default config, no second engine, `make run CONFIG=` example on
  another file), § Data layer v2 run → § Data logger run, the `configs/data_logger.json` and
  `data_logger_v2` mentions, the validation examples' messages.
- `configs/README.md`: the engine table (`data_logger` only), `derive` no longer engine-specific,
  `strategies` block removed, the `data_logger` / `data_logger_v2` comparisons, error examples.

### Acceptance

`go build ./...`, `make test`, `make lint` pass; `make validate` passes on the default config; a
config with `strategies` fails with an unknown-field error; the default run's export matches the
baseline (Verification).

## Step 2 — the v1 runtime

### Changes

- `internal/flow/align` (`synchronizer_v2.go` and its tests, `readiness_test.go`): deleted.
- `internal/flow/timing/timing.go` (`Ticker`, `Realtime`, `FixedInterval`): deleted; `pacer.go`
  stays. `internal/engine/ticker.go` → `pacer.go`: `newTicker` deleted; the rest renamed
  (Decisions), its error messages saying `pacer`. `DataLoggerOptions.Ticker` → `Pacer`, key
  `pacer`.
- `configs/data_logger.json`: `"ticker": { "type": "realtime", … }` → `"pacer": { "type":
  "unpaced", … }`, its interval kept.
- `internal/flow/pipe/fanout.go` → `fanin.go`: `FanOut`, `DefaultFanOutBuffer`, `FanInTo`,
  `OrderedFanIn` and its heap deleted; `FanIn` stays. `fanout_test.go` (`OrderedFanIn` only)
  deleted.
- `internal/protocol/provider.go`: `SyncDataFreshness`, `SyncEventV2`, `NewSyncEventV2` deleted;
  `provider_test.go` (their tests only) deleted.
- `internal/logger/logger.go`: `SyncEvent` and `Signal` deleted (callers gone).

### Tests

- `internal/engine/ticker_test.go` → `pacer_test.go`: `TestTickerType{RejectsUnknownValue,
  AcceptsKnownValues}`, `TestTickerIntervalParsed`, `TestFixedTickerRequiresInterval`,
  `TestPresentTickerRequiresType` → `TestPacer*` / `Test*Pacer*` over the `pacer` key and its values;
  `TestAbsentTickerMeansRealtime` → `TestAbsentPacerMeansUnpaced`, through `newPacer`, not
  `newTicker`; `TestNewPacer` over `Unpaced`, `Fixed`.
- `internal/engine/data_logger_test.go`: `fixedTicker` → `fixedPacer`; the factory's invalid-block
  case uses `pacer`.

### Documentation

- `docs/Commands.md`: the `OrderedFanIn` benchmark row; `internal/flow/align` dropped from `make test`;
  the validation example's pacer message.
- `configs/README.md`: `options.pacer` and its values, the examples, the error table.

### Acceptance

As step 1, and a config with `ticker` fails with an unknown-field error.

## Step 3 — features

### Changes

- `internal/domains/features` (originals: `feature.go`, `sma.go`, `ema.go`, `rsi.go`, `vwap.go`,
  `engulfing.go`, `swing_hl.go`, `feature_test.go`): deleted.
- `internal/domains/featuresv2` → `internal/domains/features`, package `features`; `featv2.go` →
  `features.go`, package doc without the port wording. Importers alias it `feat`
  (`internal/engine/features/results.go`, tests); `cmd/main.go`'s side-effect import follows.
- `internal/registry/registry.go`: `Features` (originals) deleted; `FeatureTypes` → `Features`.
- `internal/protocol/feature.go` (`ExtendedMarketData`, `Feature`), `snapshot.go`, `sorted_window.go`:
  deleted. `provider.go`: `MarketData.Timestamp` deleted (its readers gone). `logger.go`:
  `ExtendedMarketData` deleted.
- `cmd/instantiate.go`: `addFeature` (originals) deleted; `addFeatureV2` → `addFeature`,
  `featuresV2` → `features`; the two-registry comments go. `cmd/wire.go`: `_features` holds the
  specs; the originals' injection and `_featuresv2` go. `internal/engine/data_logger.go` reads
  `_features`.

### Tests

- `internal/domains/features` (Decisions): `featv2_test.go` → `features_test.go`, keeping the
  cross-type tests (`TestFeatures`, `TestConfigErrors`, `TestNodeAllocations`, `TestSameBars`) and
  the harness;
  `bindOver` takes full candles (`vwap` and `engulfing_candle` read open, high, low and volume).
  One file per type, `Test<Type>` in each:
  - `sma_test.go`: the mean of the last `period` closes, rounded; absent below `period` candles.
  - `ema_test.go`: the seed (SMA of the oldest `period` of the last `2 × period`), the recursion,
    `smoothing`, fewer than `2 × period` but at least `period` candles; absent below `period`.
  - `rsi_test.go`: simple averages of gains and losses over `period` changes; 100 without losses;
    absent below `period + 1` candles.
  - `vwap_test.go`: typical price weighted by volume over `period` candles, rounded; absent at zero
    total volume and below `period` candles.
  - `engulfing_test.go`: up, down, none for two candles of one direction, none at an open or close
    equal to the previous body's edge (strict); a flat candle is bearish; absent below two candles.
  - `returns_test.go`, `zscore_test.go`, `corr_test.go`: the existing tests, moved. `TestSameBars`
    stays in `features_test.go`, beside `sameBars`.
- `internal/engine/features/ported_test.go`: deleted, `TestPortedReference` and
  `TestPortedLookbackCap` with it. `variant`, `period`, `quietLog`, used by other tests, move to
  `features_test.go`.
- `internal/engine/data/data_test.go`: `TestNew`'s cap subtest checks the boundary on a table of one
  direct 1d stream, replacing its 400 case: lookback 365 accepted, 366 rejected naming the stream
  (Decisions).
- `internal/engine/features/reference_test.go`: `TestFeaturesReference` samples 5m, 1h and 1d; each
  symbol's 5m derives 1h and 1d beside direct 1h and 1d; brute-force references for `sma` (20, 50,
  100, 3), `ema` (20, 50, 3, and 20 with smoothing 3), `rsi` (14, 21, 3), `vwap` (20, 50, 3) and
  `engulfing_candle` join the specs, `zscore` running on each `rsi` variant; the universe pairs
  streams of one bar length below a day (still seven). Its doc says every feature type and names the
  new shapes.
- `internal/engine/features/bench_test.go`: variants from `feat`'s IDs only. `results_test.go`:
  `feat.Returns`. `features_test.go`: `reg.Features`.
- `cmd/instantiate_test.go`: `TestInstantiateSpecs` drops the originals-only registration;
  `cmd/wire_test.go`: `TestWireInjectsSpecs` checks `_features`. `data_logger_test.go`:
  `_features`.

### Documentation

- `docs/Commands.md`: the features reference-test row (every feature type against a brute-force
  evaluation over BTCUSDT and ETHUSDT 5m deriving 1h and 1d beside direct 1h and 1d, `corr` on the
  sub-daily pairs; no originals comparison), `make test`'s package list, the export's feature-key
  note (one ID form).
- `configs/README.md`: the `ema` ID row, "feature engine only" notes, `internal/domains/featuresv2`.

### Acceptance

As step 1, and `go test -count=1 -run Reference ./internal/engine/features/` passes with the
reference CSVs present (Verification).

## Step 4 — exporter

### Changes

- `internal/domains/exporter/jsonl_exporter.go` (v1): deleted; `JSONLExporterID` and
  `JSONLExporterConfig` move into the v2 file. `jsonl_exporter_v2.go` → `jsonl_exporter.go`,
  `jsonl_exporter_v2_test.go` → `jsonl_exporter_test.go`, `JSONLExporterV2` → `JSONLExporter`.
- `internal/protocol/exporter.go`: `Exporter` (v1) deleted; `ExporterV2` → `Exporter`.
- `internal/registry/registry.go`: `Exporters` (v1) deleted; `ExportersV2` → `Exporters`.
- `cmd/instantiate.go`: `addExporter` builds from `reg.Exporters` alone into `c.exporter`;
  `exporterV2`, `_symbol`, `_timeframe` (the v1 file name's) go. `cmd/wire.go`: `_exporter` holds it,
  `_exporterv2` goes.
- `internal/engine/data_logger.go`: reads `_exporter`; the "no v2 form" check goes.

### Tests

- `cmd/instantiate_test.go`: `TestInstantiateExporters` → one registry, built and skipped when
  disabled. `cmd/wire_test.go`: `TestWireInjectsExporters` → `TestWireInjectsExporter`.
- `internal/engine/data_logger_test.go`: the `v1only` case goes; `_exporter`.

### Documentation

- `configs/README.md`: § Engine's exporter text (one record format).

### Acceptance

As step 1.

## Step 5 — architecture and discussions

### Documentation

- `docs/Architecture.md`: `internal/domains/features` (no `featuresv2`), the data module and the
  feature engine without "v2", `internal/flow` (no `align`), protocol (one `Exporter`, no strategy
  contract), registry (`Features`, `Exporters`), § Exporter.
- [features.md](../discussions/features.md): Current Understanding loses Contract, Snapshot and
  FeatureChain (gone), the `swing_highlow` row (deleted with the originals) and the defects they
  carry; the maths gap closes: one value test per type in `internal/domains/features`, and every
  type against a brute-force evaluation on the reference dataset. Decisions: the originals' ID
  exception goes.
  Solution: this plan; the pieces table's home is `internal/domains/features`; "Leaving the data
  path" is done.
- [data-layer-v2.md](../discussions/data-layer-v2.md): § What it replaces is done; Solution: this
  plan.
- [config.md](../discussions/config.md) and [pipeline-runtime.md](../discussions/pipeline-runtime.md):
  the `ticker` block and `TickerType` → `pacer`, `PacerType`, `unpaced`.
- [engine.md](../discussions/engine.md): one registered engine, `data_logger`; the `full` wiring
  diagram, the `Ticker` timing section (→ the pacer), and the defects of the deleted engines (2, 3,
  7, 8, 9, 10) go; `_` keys as wired now; Solution: this plan.
- [strategy-layer.md](../discussions/strategy-layer.md): the contract and `buy_the_dip` are deleted;
  the input contract reopens on `FeaturesView`; Open Questions and WIP follow.
- [multi-subscription.md](../discussions/multi-subscription.md),
  [pipeline-runtime.md](../discussions/pipeline-runtime.md),
  [data-layer.md](../discussions/data-layer.md), [protocol.md](../discussions/protocol.md),
  [config.md](../discussions/config.md): references to `SynchronizerV2`, `Ticker`, `FanOut`,
  `SortedWindow`, `Snapshot`, strategies wiring and `data_logger_v2` updated to the state after this
  plan; history kept where it explains a decision.
- [README.md](../discussions/README.md): the features, data-layer-v2, engine, strategy-layer and
  multi-subscription rows.

### Acceptance

No reference to a deleted symbol, file or engine outside `docs/plans/` (`grep` over `docs/`,
`configs/`, `Makefile`, `scripts/`), except as history.

## Step 6 — rounding

Added at review, 2026-12-06: `sma`, `ema`, `rsi` and `vwap` kept the originals' rounding to 6
decimals only for the features layer's regression against them (`docs/plans/features-layer-v2`
main.md); with the originals gone, nothing requires it, and `returns`, `zscore` and `corr` never
rounded.

### Changes

- `sma.go`, `ema.go`, `rsi.go`, `vwap.go`: return the unrounded value. `roundDecimals` deleted; the
  package doc and `returns`, `zscore` and `corr`'s "unrounded" dropped.

### Tests

- `TestSMA`, `TestEMA`, `TestRSI`, `TestVWAP`: the rounded case's expected value becomes the exact
  float64 result (`vwap`'s case `rounded` → `fractional`); docs drop "rounded to 6 decimals".
- `TestDataLoggerExports`: `roundTo6` deleted; `sma_3` compared unrounded.
- `TestFeaturesReference`: `round6` deleted; the references sum in the features' order, so they
  still compare exactly.

### Documentation

- [features.md](../discussions/features.md): the implementations table and its note, Solution and WIP.

### Acceptance

The default config's export keeps its rows and keys; `ema`, `rsi`, `vwap` and `zscore` (over `rsi`)
values change, by at most 5e-7. `sma` is disabled there.

## Documentation recorded at planning

None. Operational docs (`docs/Commands.md`, `configs/README.md`, `Makefile`) follow each step;
`docs/Architecture.md` and the discussions are updated once, in step 5, before the PR opens.

## Out of scope

- The ports' maths (`ema` windowed, `rsi` simple-average): changing them changes results.
  Iteration 4 of `docs/plans/features-layer-v2` makes them exact.
- Code uncalled before this plan: `pipe.Map`, `MapErr`, `Filter`, `ForEach`, `Tap`, `Batch`,
  `WithContext`, `Collect`, `Take`; `logger.MarketData`, `Order`, `Fill`, `Position`, `Portfolio`;
  the `market`, `risk` and `execution` stub packages; `MarketData.ReceivedAt`.
- Renaming `docs/discussions/data-layer-v2.md` or any plan file.
- Executed plans under `docs/plans/`: immutable.
- `scripts/plot_market_data.py` (Decisions).

## Verification

```bash
# every step
go build ./... && go vet ./...
make test
make lint
make validate

# baseline, once, before step 1, and after every step: the default run's export, written to the
# scratchpad (a config copy with output_dir there; data/ is the main checkout's), compared row for row
make run CONFIG=<scratchpad copy of the default config>

# step 3 on
go test -count=1 -run Reference -v ./internal/engine/features/
go test -count=1 -run Reference -v ./internal/engine/data/
```

In step 3, before the originals are deleted, a scratch test (not committed) runs each original over
the new domain tests' inputs and checks their expected values.

The reference tests read `data/<symbol>/…` on `fbcc0d6`; the CSVs are under `data/binance/` (the
path fix in `datatest` is uncommitted on `main`). It is applied temporarily to run them and never
committed here.

Files this branch changes that `main` also has uncommitted changes to: `ported_test.go` (deleted
here), `reference_test.go`, `data_test.go`, `configs/data_logger.json` (replaced here), `docs/Commands.md`,
`configs/README.md`, `Makefile`, `docs/discussions/README.md`. Committing that work after this PR
merges needs those hunks re-applied by hand.
