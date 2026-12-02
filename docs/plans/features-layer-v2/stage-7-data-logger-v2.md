# Stage 7 — `data_logger_v2` integration (features layer v2, iteration 1)

## Context

[main.md](main.md) stage 7. Stage 5 expands the feature graph in `data_logger_v2`'s factory, and
stage 6 runs a frame through it with `Step`. Nothing calls `Step` outside tests yet: `data_logger_v2`
still evaluates the bridge, the per-stream `FeatureChain` over each updated stream's history. It
hands the exporter a `proto.Snapshot`.

This stage runs the feature engine in `data_logger_v2` and deletes the bridge. The exporter needs a
way to read every stream result without knowing its value type. `FeaturesView` cannot do that
today:

1. It cannot list its composed IDs, since `results` is unexported.
2. `ViewOf[T]` needs `T` at compile time, and only the engine's switch knows it.
3. An ID's entries are streams or pairs, and the view cannot tell which. Reading a pair result with
   a stream index panics, or returns another pair's value.

The fix keeps the type erasure at one point, `frame.Buffer[T].LatestAny`. The view splits stream
results from pair results and lists the stream IDs. The exporter contract drops `Snapshot` for a
plain feature map.

```
Run       providers Init ─▶ data.New(streams, providers, graph.Lookback()) ─▶ features.New(graph, log) ─▶ Start
consume   Next ─▶ pacer ─▶ fv := fe.Step(view) ─▶ each stream Fresh at age 0:
            clear(rec) │ each id of fv.StreamResults(): LatestAny(id, s) Fresh at age 0 ─▶ rec[id]
            ─▶ exporter.Export(md, rec)
```

The plan, with the decisions it records in [main.md](main.md) and
[features.md](../../discussions/features.md), is committed before step 1. The stage is then
implemented in three steps, in order. Each step is a review checkpoint. Its changes stay unstaged
for review and are committed once approved, and the next step starts from that commit. Every step
leaves the tree building, tested and `make check` clean.

| Step | Adds | Commit |
|---|---|---|
| 1 | The exporter takes a feature map | `refactor(exporter): export a feature map instead of a Snapshot` |
| 2 | Stream and pair results split; untyped reads of stream results | `feat(feature): read stream results without their value type` |
| 3 | `data_logger_v2` on the feature engine; the `Step` benchmark; the stage's documentation | `feat(engine): run data_logger_v2's features on the feature engine` |

## Decisions

- **The exporter takes a feature map, not a `Snapshot`.**
  `Export(md MarketData, features map[string]any) error`, keyed by composed ID. The map is valid only
  during the call, and an exporter must not keep it, so `data_logger_v2` reuses one map for every
  record. `Snapshot` leaves the export path. It stays only inside `data_logger`'s `FeatureChain` and
  the original features, and is deleted with them. This amends main.md's *`data_logger_v2` only*
  decision: the exporter contract changes, and `data_logger` changes at its call site only.
- **Type erasure happens at one point:** `frame.Buffer[T].LatestAny(i, col)`, which is `Latest` with
  the value as `any`. `FeaturesView` reaches it through a one-method interface, so neither the view
  nor the exporter names a value type, and the engine's switch stays the only list of types. Storing
  a value as `any` may allocate. `LatestAny` serves exporters; strategies keep `ViewOf[T]`, which
  does not allocate.
- **Stream and pair results are held apart.** The engine indexes them once in `New`, in two maps:
  - `ViewOf` reads stream results, where entry `i` is stream `i`.
  - `PairViewOf` reads pair results, where entry `i` is pair `i` of the pair table.

  A stream index can then never reach a pair result. This replaces `ViewOf`'s "stream `i`, or pair
  `i`".
- **`StreamResults` lists the single-stream composed IDs, sorted.** The engine builds the list once
  in `New`. It is shared and never written, so neither `Step` nor the read allocates.
- **Only results `Fresh` at the record's column are exported.** A result counts when its `LatestAny`
  is `Fresh` at age 0; a `Gap` carries the last value, which the bridge never exported. This keeps
  the bridge's warm-up absence: a feature that cannot compute has no key.
- **Pair results are not exported.** A record belongs to one stream, and pair export is iteration
  3's.
- **`Step` runs at every frame, with or without an exporter.** The engine takes every frame in
  order; only filling the record depends on the exporter.
- **`data_logger_v2` drops `_features` and the chain.** `wire` still injects `_features` for
  `data_logger`, so the duplicate reporting of an unregistered type or a bad option stays, as
  accepted in stage 5.
- **`FeatureChain.Evaluate` is kept** as the reference in `internal/engine/features`'s comparison
  with the originals and in `internal/domains/features`'s own test. That resolves main.md's open
  item.
- **New `ema` keys are intended.** The ports' IDs include the default smoothing (`ema_50_s2`), so the
  exported `ema` keys change. The comparison with the bridge maps `ema_<p>` to `ema_<p>_s2`, and
  every other key and value must be equal.

## Step 1 — the exporter takes a feature map

### Changes — `internal/protocol/exporter.go`

```go
// Exporter writes records out of the engine. Export's features map composed IDs to values; it is
// valid only during the call, so an exporter copies what it keeps.
type Exporter interface {
	ID() string
	Init() error
	Export(md MarketData, features map[string]any) error
	Close() error
}
```

### Changes — `internal/domains/exporter/jsonl_exporter.go`

- `Export` copies `features` into the record with `maps.Copy`. A nil map adds nothing.

### Changes — `internal/engine/data_logger.go`

- At the call site, pass `emd.Indicators.Data()`, or nil when `Indicators` is nil.

### Changes — `internal/engine/data_logger_v2.go`

- The bridge passes `snap.Data()`. Step 3 replaces it.

### Tests

- `countingExporter` (`data_logger_test.go`) and `recordingExporter` (`data_logger_v2_test.go`) take
  the map. `recordingExporter` keeps `maps.Clone(features)`.

### Acceptance

- `go test -race ./internal/engine/ ./internal/domains/exporter/` passes; `make check` clean.
- `make run` exports the same file as before the step.

## Step 2 — stream and pair results; untyped reads

### Changes — `internal/protocol/frame/frame.go`

```go
// LatestAny is ring i's Latest at col with the value as any: for readers that do not know T. Boxing
// the value may allocate.
func (b *Buffer[T]) LatestAny(i int, col int64) (any, State, int)
```

### Changes — `internal/protocol/feature/view.go`

```go
// Results is the feature engine's results, indexed once by the engine and shared, never written, by
// every FeaturesView.
type Results struct {
	Streams map[string]any // single-stream composed ID → *frame.Buffer[T]; entry i is stream i
	Pairs   map[string]any // pair composed ID → *frame.Buffer[T]; entry i is pair i of Table
	Table   map[[2]int]int // the pair table: (a, b), a < b → entry
	IDs     []string       // Streams' keys, sorted
}

// FeaturesView is the feature layer at one frame: the data view, and every result pinned at its
// column. Valid until the next frame is stepped.
type FeaturesView struct {
	frame.View[proto.Candle]
	results *Results
}

func NewFeaturesView(v frame.View[proto.Candle], r *Results) FeaturesView

// ViewOf returns single-stream composed ID id's results at v's frame: entry i is stream i. An ID that
// is not a stream result, or a value type other than T, is an error.
func ViewOf[T any](v FeaturesView, id string) (frame.View[T], error)

// PairViewOf returns pair composed ID id's results at v's frame: entry i is pair i of the pair table
// (Pair). An ID that is not a pair result, or a value type other than T, is an error.
func PairViewOf[T any](v FeaturesView, id string) (frame.View[T], error)

// StreamResults returns the single-stream composed IDs, sorted: shared, never written.
func (v FeaturesView) StreamResults() []string

// LatestAny returns stream result id's Latest at stream i with the value as any, or false when id is
// not a stream result. For readers that do not know the value type; boxing may allocate.
func (v FeaturesView) LatestAny(id string, i int) (any, frame.State, int, bool)
```

- `Pair(a, b)` reads `Table`, as before.
- Errors: `feature: unknown stream result "x"` and `feature: unknown pair result "x"`. The
  type-mismatch error is unchanged.

### Changes — `internal/engine/features`

- `results.go`: `newColumn` records `f.Pair`, and `column` gains `pair() bool`.
- `engine.go`: `Engine.results` becomes a `*feature.Results`. `New` builds it from `g.columns`,
  splitting by `pair()`, with `g.pairs` as `Table` and the stream IDs sorted. `pin` passes it to
  `NewFeaturesView`.

### Tests

- **`internal/protocol/frame/frame_test.go`** — **`TestBufferLatestAny`**: on a direct and a rolling
  ring, at, between and past their updates, `LatestAny` equals `Latest`, its value boxed as `T`.
- **`internal/protocol/feature/view_test.go`** — `TestFeaturesView` over a `Results` holding a
  stream result `x` and a pair result `p`:
  - `ViewOf` reads `x` and rejects `p`; `PairViewOf` reads `p` and rejects `x`.
  - `StreamResults` is `[x]`.
  - `LatestAny` reads `x` at the frame, and reports false for `p` and for an unknown ID.
  - `ViewOf`, `PairViewOf`, `Pair` and `StreamResults` allocate nothing.
- **`internal/engine/features/engine_test.go`**:
  - `TestEnginePairs` reads `spread` and `pdiff-last` with `PairViewOf` (helper `mustPairView`).
    `StreamResults` is `[last, sum_2]`, which leaves out both pair IDs.
  - `TestViewOf` updates its error strings, and adds `ViewOf` on a pair ID as an error.
  - `TestEngineAllocations` also reads `StreamResults` and `PairViewOf`, still with no allocation.

### Acceptance

- `go test -race ./internal/protocol/... ./internal/engine/features/` passes; `make check` clean.

## Step 3 — `data_logger_v2` on the feature engine

### Changes — `internal/engine/data_logger_v2.go`

- The factory no longer reads `_features` or builds a `FeatureChain`, and `DataLoggerV2` drops
  `chain`. `graph` is the graph `Run` runs.
- `Run`:
  - `data.New(e.streams, e.providers, e.graph.Lookback(), e.logger)`;
  - then `fe := features.New(e.graph, e.logger)`, before `Start`, so a failed `data.New` allocates no
    feature buffers;
  - then `consume(ctx, dp, fe, pacer)`.
- `consume`, per frame:
  1. `fv := fe.Step(view)` after the pacer;
  2. for each stream `Fresh` at age 0, with an exporter: `clear(rec)`, then add each ID of
     `fv.StreamResults()` whose `LatestAny` at the stream is `Fresh` at age 0, then
     `Export(md, rec)`.

  `rec` is made once per run. The frame log is unchanged.
- The `DataLoggerV2` and `consume` doc comments describe the feature engine instead of the chain.

### Changes — `internal/engine/features/bench_test.go` (new)

- **`BenchmarkStep`** — sub-benchmarks at 10, 100 and 1000 direct 5m streams. Each stream runs
  `configs/data_logger_v2.json`'s enabled variants from `reg.FeatureTypes`: `engulfing_candle`,
  `vwap_20`, `vwap_50`, `ema_20_s2` and `ema_50_s2`.
  - Setup: `Expand`, then `New`.
  - Warm-up: the engine steps past the longest lookback before the timer starts.
  - Each iteration: one frame, which writes each stream's candle at the column with `Put`, then
    calls `Step`.
  - Reports allocations, which should be 0, and `ns/stream`.

### Tests — `internal/engine/data_logger_v2_test.go`

- `newTestDataLoggerV2` takes `...feature.Spec` and builds the graph with
  `features.Expand(streams, universes, specs)`, instead of the chain.
- `TestDataLoggerV2Factory` drops `_features` and the "duplicate features" case.
- `TestDataLoggerV2Exports`:
  - runs the port `sma_3` from `reg.FeatureTypes`, with its expectations unchanged;
  - adds a test-local pair feature on a universe pairing the 5m and rolling 1h streams. No record
    carries its ID, and `sma_3` is still exported.
- **`TestDataLoggerV2NoExporter`**: without an exporter, a pair feature still fires at every frame.
- The other tests pass no specs. They run the engine over an empty graph, with or without an
  exporter.

### Comparison with the bridge (one-off, not checked in)

1. Build step 2's commit and the step's tree, and run both on copies of `configs/data_logger_v2.json`
   exporting to the scratchpad: the two exports share a file name, so `make run` would overwrite one,
   and any earlier run's, in `data/exports/`.
2. Run both again with every feature enabled and no `limit`, covering 2024.
3. A script in the scratchpad compares each pair of files line by line, mapping the originals'
   `ema_<p>` to `ema_<p>_s2`. Every record, key and value must be equal.

### Documentation

- [main.md](main.md) — stage 7 marked implemented.
- [features.md](../../discussions/features.md):
  - WIP: `data_logger_v2` runs its features on the feature engine and the bridge is gone; the
    benchmark's results at 10, 100 and 1000 streams.
  - Solution: references this stage.
  - § FeatureChain: `Evaluate` is no engine's, only the ports' reference.
  - § Leaving the data path: the bridge is deleted; `Snapshot` leaves the export path and remains,
    with `SortedWindow`, `FeatureChain` and `Update`, only for `data_logger`.
- [pipeline-runtime.md](../../discussions/pipeline-runtime.md):
  - Migration: features reach `data_logger_v2` through the feature engine, no longer a bridge.
  - WIP: the Features phase runs in `data_logger_v2`, serially; the `Step` benchmark is checked in.
- [data-layer-v2.md](../../discussions/data-layer-v2.md) — WIP: feature entries live in the feature
  layer ([[features]]), and the bridge is gone.
- [engine.md](../../discussions/engine.md) — the `data_logger_v2` row: the feature engine, no bridge.
- [README.md](../../discussions/README.md) — features row: the feature engine runs in
  `data_logger_v2`.
- [data layer v2 main plan](../data-layer-v2/main.md) — iteration 4: superseded by
  `docs/plans/features-layer-v2`.
- `docs/Architecture.md`:
  - `internal/protocol/frame`: `LatestAny`.
  - `internal/protocol/feature`: `Results`; `ViewOf` for stream results and `PairViewOf` for pair
    results; `StreamResults` and `LatestAny` for readers that do not know the value type.
- `docs/Commands.md`:
  - the `BenchmarkStep` row;
  - *Data layer v2 run*: features run on the feature engine, with `ema` keys carrying the smoothing
    (`ema_20_s2`). The paragraph also corrects its stale description of the config, which today runs
    5m deriving 1h, 1h deriving 1d and a direct 1d, unpaced (`realtime`), up to 10000 frames.
- `configs/README.md`:
  - § Universes: `data_logger_v2` runs its features on the feature engine;
  - the `ema` ID example: `ema_20_s2` under `data_logger_v2`, while `data_logger` keeps `ema_20`;
  - the universe example's `ema_20` becomes `ema_20_s2`.

### Acceptance

- `go test -race ./internal/engine/ ./internal/engine/features/` passes; `make check` clean.
- `make validate` passes for `configs/data_logger_v2.json` and `configs/data_logger.json`.
- The comparison with the bridge is equal but for the mapped `ema` keys.
- `go test -run '^$' -bench Step -benchmem ./internal/engine/features/` reports 0 allocations per
  frame at every size.
- Stage acceptance ([main.md](main.md), as amended): `data_logger_v2` exports through the feature
  engine, identical to the bridge but for the `ema` keys; the bridge is gone; `data_logger` behaves
  as before; the benchmark is checked in.

## Documentation recorded at planning

Committed with this plan, before step 1:

- [main.md](main.md):
  - Structure: `stage-7-data-logger-v2.md` planned.
  - Decisions, *`data_logger_v2` only*: the exporter contract takes a feature map instead of a
    `Snapshot`, and `data_logger` changes at its call site only.
  - Decisions, *Consumers read only the feature layer's view*:
    - `ViewOf` for stream results, `PairViewOf` for pair results;
    - `StreamResults` and `LatestAny` for readers that do not know the value type, erased only at
      `frame.Buffer.LatestAny`.
  - Stage 7: touches and acceptance as this plan sets them, `ema` keys mapped in the comparison.
  - Open items resolved: filling the exported record; `FeatureChain.Evaluate`, kept as the reference;
    the `ema` comparison.
- [features.md](../../discussions/features.md):
  - § Store / Consumers: the view's split and its untyped stream reads.
  - § Leaving the data path: `Snapshot` leaves the export path in stage 7.

## Out of scope

- Exporting pair results, and the record shape they need (iteration 3).
- Deleting `Snapshot`, `FeatureChain`, `proto.Feature` and the original features, with
  `data_logger` (a separate follow-up).
- Telling a rolling stream's records from a direct stream's of the same timeframe
  ([data-layer-v2.md](../../discussions/data-layer-v2.md) § Open Questions, *Exporter*).
- The parallel scheduler (iteration 2), which the benchmark gates.

## Verification

```bash
# step 1
go test -race ./internal/engine/ ./internal/domains/exporter/
# step 2
go test -race ./internal/protocol/... ./internal/engine/features/
# step 3
go test -race ./internal/engine/ ./internal/engine/features/
make validate
make validate CONFIG=configs/data_logger.json
go test -run '^$' -bench Step -benchmem ./internal/engine/features/
# every step
make check
```
