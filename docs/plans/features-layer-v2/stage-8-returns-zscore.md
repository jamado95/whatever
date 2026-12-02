# Stage 8 — `returns` and `zscore` (features layer v2, iteration 3)

## Context

[main.md](main.md) stage 8, the first of iteration 3. Iteration 1 left the feature engine running the
five ports in `data_logger_v2`. Every type is registered in both registries, and every value is a
`float64` or an `int`. Dependencies and pairs have run only on test-only features.

This stage adds the first two types that exist only in the new registry:

- `returns_<p>`, whose value is a struct, `featv2.Returns{Simple, Log}`;
- `zscore_<p>`, which reads `p` past results of its `rsi` dependency.

The composition root builds both variants today through `reg.Features` too, so a type only in
`reg.FeatureTypes` fails the build. This stage makes it configurable.

```
candles ─▶ returns_1                  Returns{Simple, Log}       Last(p+1) of the candle copy
candles ─▶ rsi_14 ─▶ zscore_50-rsi_14  float64                    Data(p) of rsi's ring, into scratch
```

The plan, with the decisions it records in [main.md](main.md), is committed before step 1. The stage
is then implemented in three steps, in order. Each step is a review checkpoint. Its changes stay
unstaged for review and are committed once approved, and the next step starts from that commit. Every
step leaves the tree building, tested and `make check` clean.

| Step | Adds | Commit |
|---|---|---|
| 1 | Types only in the new registry are configurable | `feat(cmd): configure feature types only in the new registry` |
| 2 | `returns` and its struct value type | `feat(features): add returns, the first struct result` |
| 3 | `zscore` over `rsi`; the stage's documentation | `feat(features): add zscore over rsi` |

## Decisions

- **`addFeature` skips a type `reg.Features` lacks.** If `reg.FeatureTypes` has the type, it logs that
  the type runs on the feature engine only, and `data_logger` runs without it. If neither registry has
  it, `addFeatureV2` reports it, so an unregistered type is reported once. A bad option on a type in
  both registries is still reported by both.
- **`returns_<p>`:**
  - its value is `Returns{Simple, Log}`, `c_0 / c_p − 1` and `ln(c_0 / c_p)`, over the last `p + 1`
    `Fresh` closes, newest first, from the engine's candle copy. Across a gap it spans the missing bars,
    like every port's candle read;
  - `Lookback` is `p + 1`;
  - false when a close is not positive. Normalisation checks that prices are finite, not that they are
    positive, and a zero or negative close would give an infinite or NaN result;
  - not rounded (main.md).
- **`Returns` is declared in `featv2`**, with JSON tags `simple` and `log`. The engine's switch gains a
  `feature.Bind[featv2.Returns]` case, so `internal/engine/features` imports `featv2`, as
  [features.md](../../discussions/features.md) § Feature buffer sets out. The exporter reads it through
  `LatestAny`, and the JSONL encoder writes it as an object.
- **`zscore_<p>`** — `Deps: ["rsi"]`, `Lookback` `p`:
  - its node reads its `rsi` dependency's last `p` `Fresh` results through `Input.Data`, into scratch
    allocated at `Bind`;
  - the value is `(x_0 − mean) / sd` over those `p` results, newest first, with the population
    deviation (divided by `p`);
  - false with fewer than `p` results, or when the deviation is zero: the score is undefined, not 0;
  - `period` must be at least 2, since one value has no deviation;
  - not rounded.

  This resolves main.md's open item on the deviation and the zero case.
- **The default config is unchanged.** `configs/data_logger_v2.json` gains the new types in stage 10.
  This stage runs them in tests, and once by hand on a copy of the config.

## Step 1 — types only in the new registry

### Changes — `cmd/instantiate.go`

- `addFeature`, after the disabled check:

  ```go
  if !reg.Features.Has(cfg.Type) {
  	// addFeatureV2 reports a type neither registry has
  	if reg.FeatureTypes.Has(cfg.Type) {
  		log.Info(fmt.Sprintf("feature %s runs on the feature engine only", cfg.Type))
  	}
  	return nil
  }
  ```

- The doc comments on `addFeature` and on step 2.2 of `instantiate`: an unregistered type is reported
  once; a bad option on a type in both registries is reported twice.

### Tests — `cmd/instantiate_test.go`

- `TestInstantiateSpecs`:
  - registers `v2_only_test` in `reg.FeatureTypes` only. Its entry gets a spec, adds nothing to
    `c.features` and reports no error;
  - an entry of type `ghost`, in neither registry, is reported exactly once;
  - `v1_only_test` is still reported once, by `addFeatureV2`.

### Acceptance

- `go test ./cmd/` passes; `make check` clean.

## Step 2 — `returns`

### Changes — `internal/domains/featuresv2/returns.go` (new)

```go
const ReturnsID = "returns"

type ReturnsConfig struct {
	PeriodConfig
}

// Returns is returns_<p>'s value: a close against the close p bars before it.
type Returns struct {
	Simple float64 `json:"simple"` // c_0 / c_p − 1
	Log    float64 `json:"log"`    // ln(c_0 / c_p)
}
```

- `newReturns` builds `returns_<p>`: `Lookback` `p + 1`, bound through `overCandles(p+1, p+1, …)`.

### Changes — `internal/engine/features/results.go`

- `newColumn`: `case feature.Bind[featv2.Returns]`. The comment on the switch names `Returns` as its
  first struct case.

### Tests

- **`internal/domains/featuresv2/featv2_test.go`:**
  - `TestFeatures`: `isInt` becomes the expected value type, checked by a type switch on `Bind`;
    `returns_1` with `Lookback` 2, a `Bind[Returns]`;
  - `TestConfigErrors`: `returns` without a positive `period`;
  - `TestNodeAllocations`: `returns_3`, reading its value through a `Bind[Returns]` case;
  - **`TestReturns`** (new): over hand-built closes, the simple and log returns at `p` 1 and 3; false
    with `p` candles or fewer; false when the newest or the oldest close is 0 or negative.
- **`internal/engine/features/results_test.go`** — `TestColumnValueTypes`: a `Bind[featv2.Returns]`
  reads back its value.
- **`internal/engine/features/reference_test.go`** (new) — **`TestFeaturesReference`**:
  - runs specs through `Expand`, `New` and `Step` over a random four-month sample of the BTCUSDT
    reference dataset, on `TestPortedReference`'s streams: 5m deriving 1h and 1d, beside direct 1h and
    1d. It is skipped without the dataset;
  - at every frame, on every stream updated there (`Fresh`, age 0), each result is checked against a
    brute-force evaluation. This step adds `returns_1` and `returns_12`, each checked against its
    closes from `View.Data`: equal and `Fresh`, or `Gap` with fewer than `p + 1` closes;
  - every variant is checked on at least one value and one absence on every stream, as in
    `TestPortedReference`.
- **`internal/engine/data_logger_v2_test.go`** — `TestDataLoggerV2Exports` also runs `returns_1`. Every
  record after its stream's first holds a `featv2.Returns` equal to its last two closes'.

### Acceptance

- `go test -race ./internal/domains/featuresv2/ ./internal/engine/features/ ./internal/engine/`
  passes; `make check` clean.

## Step 3 — `zscore` over `rsi`

### Changes — `internal/domains/featuresv2/zscore.go` (new)

```go
const ZScoreID = "zscore"

type ZScoreConfig struct {
	PeriodConfig
}

// Validate requires two results at least: one has no deviation.
func (c *ZScoreConfig) Validate() error
```

- `newZScore` builds `zscore_<p>`: `Deps: []string{RSIID}`, `Lookback` `p`.
- Its `Bind` takes `feature.Dep[float64](b, RSIID)` and allocates `p` floats of scratch. The node
  reads `Data(p, scratch)` and returns the population z-score of the newest result.

### Tests

- **`internal/domains/featuresv2/featv2_test.go`:**
  - `TestFeatures`: `zscore_50`, with `Lookback` 50 and `Deps` `[rsi]`. The check that every type
    has no `Deps` becomes a per-type expectation;
  - `TestConfigErrors`: a `zscore` period of 1;
  - **`TestZScore`** (new): bound over a hand-built `rsi` ring, through a binder whose dependency map
    holds its view. It checks the population z-score of known values; false with fewer than `p`
    `Fresh` results, `Gap` slots skipped; false at zero deviation; no allocation per call.
- **`internal/engine/features/reference_test.go`** — `TestFeaturesReference` adds:
  - `rsi_14` and `rsi_3`, then `zscore_50` and `zscore_5`;
  - the four composed IDs, `zscore_50-rsi_14`, `zscore_50-rsi_3`, `zscore_5-rsi_14` and
    `zscore_5-rsi_3`, all in `StreamResults`.

  The brute force records each stream's `rsi_<q>` results by column as the engine writes them, read
  through `ViewOf`; the `rsi` port itself is checked by `TestPortedReference`. It expects each z-score
  over the newest `p` `Fresh` results among the bars the ring holds, the graph's lookback, stepping one
  bar (`Period × Window`) back. A result matches within 1e-9, or is `Gap` where the brute force has
  fewer than `p` results or zero deviation.

### One-off check (not checked in)

Copies of `configs/data_logger_v2.json` and `configs/data_logger.json` go to the scratchpad. Each
enables `rsi` and adds `returns` (period 1) and `zscore` (period 50), with `output_dir` in the
scratchpad.

- `make validate CONFIG=<copy>` passes for both copies. The `data_logger` copy logs that `returns` and
  `zscore` run on the feature engine only.
- `make run CONFIG=<v2 copy>` exports:
  - `returns_1` as `{"simple": …, "log": …}` from each stream's second record;
  - `zscore_50-rsi_14` and `zscore_50-rsi_21` once warmed up.

### Documentation

- [main.md](main.md) — stage 8 marked implemented, in Structure and its heading.
- [features.md](../../discussions/features.md):
  - § Implementations: `returns` and `zscore`, ported nowhere, unrounded;
  - § Feature buffer: the engine's switch supports `float64`, `int` and `featv2.Returns`;
  - WIP: stage 8 implemented;
  - Solution: references this stage.
- `docs/Architecture.md` — `internal/domains/featuresv2`'s type list gains `returns` and `zscore`.
- `docs/Commands.md` — the `-run Reference` row in `internal/engine/features` also checks `returns`
  and `zscore` against a brute-force evaluation.
- `configs/README.md` § Features:
  - the type table gains `returns` (`period`, required; `returns_1`; an object with `simple` and
    `log`) and `zscore` (`period`, at least 2; reads `rsi`; one instance per `rsi` variant,
    `zscore_50-rsi_14`);
  - types that run on the feature engine only: `data_logger` skips them;
  - a dependency type needs a configured variant, or the config is an error.

### Acceptance

- `go test -race ./internal/domains/featuresv2/ ./internal/engine/features/ ./internal/engine/`
  passes; `make check` clean.
- `go test -count=1 -run Reference -v ./internal/engine/features/` passes with the dataset present.
- The one-off check passes.
- Stage acceptance ([main.md](main.md)): both types match the brute force on direct and rolling
  streams, warm-up included; one `zscore` instance per `rsi` variant; a `Returns` result exported as an
  object; `--validate-only` valid for a config holding both, with `data_logger` running without them;
  an unregistered type reported once; no allocation per `Step`.

## Documentation recorded at planning

Committed with this plan, before step 1:

- [main.md](main.md):
  - Structure: `stage-8-returns-zscore.md` planned;
  - Open items, iteration 3: `zscore`'s deviation and zero case resolved here.

## Out of scope

- `corr`, the aligned pair read and the extended benchmark (stage 9).
- Enabling the new types in `configs/data_logger_v2.json`, and pair export (stage 10).
- Where a struct value type lives for strategies ([features.md](../../discussions/features.md)
  § Open Questions).
- Copies of dependency results (stage 9 assesses them).

## Verification

```bash
# step 1
go test ./cmd/
# step 2
go test -race ./internal/domains/featuresv2/ ./internal/engine/features/ ./internal/engine/
# step 3
go test -race ./internal/domains/featuresv2/ ./internal/engine/features/ ./internal/engine/
go test -count=1 -run Reference -v ./internal/engine/features/
# every step
make check
```
