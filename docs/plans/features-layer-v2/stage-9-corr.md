# Stage 9 — `corr` (features layer v2, iteration 3)

## Context

[main.md](main.md) stage 9. Stage 8 added `returns`, whose value is `featv2.Returns{Simple, Log}`, and
`zscore` over `rsi`. Pair nodes have only run test-only features, which read their ends' latest
values.

`corr_<p>` is the first real pair feature. It reads `p` bars of `returns` on both ends of a pair. Two
things are missing for that:

1. **Knowing the reads line up.** `Data` returns up to `n` `Fresh` values, newest first, skipping
   gaps. Two ends read at one column line up only when neither skipped a gap, and the values alone
   can't show that. `Data` will also return the number of bars it walked. Its values, and every
   caller relying on them, stay as they are.
2. **Bar lengths in the factory.** A pair whose ends have different bar lengths has no common bars.
   main.md puts the check in `corr`'s factory, over the entry's resolved universe, which the
   composition root injects as `_universe`.

The stage also adds a benchmark with dependency and pair features. Iteration 2 is gated on it.

```
returns_1 on A ─┐   x.Data(100, da) → 100 values, 100 bars walked
                ├─▶ corr_100-returns_1 on (A, B): Pearson when both read 100 values in 100 bars, else Gap
returns_1 on B ─┘   y.Data(100, db) → 100 values, 100 bars walked
```

The plan, with the decisions it records in [main.md](main.md) and
[features.md](../../discussions/features.md), is committed before step 1. The stage is then
implemented in three steps, in order. Each step is a review checkpoint. Its changes stay unstaged for
review and are committed once approved, and the next step starts from that commit. Every step leaves
the tree building, tested and `make check` clean.

| Step | Adds | Commit |
|---|---|---|
| 1 | `Data` returns the bars it walked | `feat(frame): report the bars Data walked` |
| 2 | `_universe` injected; `corr` with its bar-length check; the reference test over two symbols | `feat(features): add corr over returns` |
| 3 | The graph benchmark and its profile; the stage's documentation | `test(features): benchmark Step with dependency and pair features` |

## Decisions

- **`Data` returns `(values, walked)`.**
  - `values` are unchanged: up to `n` `Fresh` values, newest first, one bar per step back, `Gap` and
    `Ended` slots skipped. Walking exactly `n` bars was rejected: closed markets are `Gap` bars until
    a session calendar exists, so features on equities and FX would have no value for `n` bars after
    every close.
  - `walked` counts the bars stepped through to collect them: `Fresh`, `Gap` and `Ended` slots. A walk
    stops below the first column, at an overwritten slot, or after the ring's readable bars, and none
    of those count.
  - `walked == len(values)` means the window had no gap.
  - `Ring.Data`, `View.Data` and `Input.Data` all change. Callers that need only the values discard
    `walked`: the engine's candle refill, `zscore`, and the tests. The ported features and `zscore`
    therefore behave as before.
  - `Input.Last`, the prefix of a candle copy, reports no count. A pair feature over raw candles would
    need one; none exists.
- **A pair feature reading history computes only over bars that line up exactly.** A pair node fires
  only when both ends' dependencies fired with a value at its column, so both reads start at that
  column. If each read returns `p` values in `p` bars, both cover the same `p` bars, and index `k` is
  the same bar on both ends. Otherwise the node returns false, and the result is `Gap`.
  - After a gap on either end, the pair has no value until the gap leaves its window: up to `p` bars.
  - A stream that started later has fewer than `p` values, and also gives no value.
  - A pair of session-bound streams would have no value across every close. Pairs here are BTCUSDT
    and ETHUSDT, which trade around the clock.
  - Dropping bars either end lacks, or computing over the bars that remain with a state of its own,
    is left to a later discussion ([features.md](../../discussions/features.md) § Open Questions).
- **`corr_<p>`:**
  - `Pair: true`, `Deps: ["returns"]`, `Lookback` `p`;
  - the Pearson correlation of the ends' `Log` returns over their last `p` bars, read into two scratch
    buffers allocated at `Bind`;
  - false unless both reads are `p` values in `p` bars, or when either end's values are all equal;
  - `period` must be at least 2;
  - not rounded;
  - this resolves main.md's open item on the fewest aligned bars and on zero variance.
- **`_universe` is injected for every entry with a resolved universe.** `addFeatureV2` passes a copy
  of the variant's options with `_universe`, the `proto.Universe`. `config.Decode` strips it, so other
  factories never see it.
- **The bar-length check is a `featv2` helper, `sameBars(opts)`, that `corr`'s factory calls.**
  - It reads `_universe` with `config.OptDep`, and skips the check without one (main.md).
  - A pair's ends must share `Period × Window`, which is the same as sharing a bar timeframe.
  - The error names the first mismatched pair, its timeframes, and how many more pairs mismatch, so a
    `*` universe over mixed timeframes reports one line, not a quadratic list.
- **The reference dataset gains a second symbol.** `datatest.ReferenceOf(t, symbols, tfs...)` samples
  one window for every symbol, with its files keyed by symbol and timeframe. `Provider` picks the file
  by the subscription's symbol. `Reference(t, tfs...)` stays as the BTCUSDT case for its three callers.
- **The benchmark is a new function, `BenchmarkStepGraph`.** `BenchmarkStep` stays, so its recorded
  numbers stay comparable. Each stream runs:
  - `BenchmarkStep`'s five variants;
  - `returns_1`, `rsi_14` and `zscore_50-rsi_14`.

  `corr_100-returns_1` runs over two pair layouts:
  - **`refs`**: each stream paired with streams 0–4, about `5n` pairs, at `n` = 10, 100 and 1000;
  - **`all`**: `*`, `n(n−1)/2` pairs, at `n` = 10 and 100.

  `all` at 1000 would be about 500,000 pairs and over 1.5 GB of pair rings.
- **Dependency copies are judged from a CPU profile of `BenchmarkStepGraph`.** It measures the share
  of `Step` spent in `Ring.Data`, and features.md records it. Copies are planned only if that share is
  large; this stage builds none.

## Step 1 — `Data` returns the bars it walked

### Changes — `internal/protocol/frame/frame.go`

```go
/*
Data appends up to n Fresh values to dst[:0], newest first, one bar (window slots) per step back from
the latest update at or before col, and returns them with the bars walked to collect them. Gap and
Ended slots are skipped but walked, so walked equals len(values) only when no bar was skipped. The walk
covers at most the ring's bars and stops below the first column or at a slot holding another column:
a bar overwritten. It steps the slot index rather than computing it per slot.
*/
func (r *Ring[T]) Data(col int64, n int, dst []T) (values []T, walked int)

func (v View[T]) Data(i, n int, dst []T) ([]T, int)
```

### Changes — `internal/protocol/feature/feature.go`

```go
// Data appends up to n Fresh values to dst[:0], newest first, one bar per step back from the ring's
// latest update at or before the frame, and returns them with the bars walked (frame.Ring.Data).
func (in Input[T]) Data(n int, dst []T) ([]T, int)
```

### Changes — callers

- `internal/engine/features/engine.go` — `refill` discards `walked`.
- `internal/domains/featuresv2/zscore.go` — the node discards `walked`.
- Tests calling `Data` discard it, except those below.

### Tests

- **`internal/protocol/frame/frame_test.go`** — the existing `Data` tests also check `walked`:
  - equal to the values read on a ring without gaps;
  - one more per skipped `Gap` or `Ended` slot;
  - stopping at `n` values, below the first column, at an overwritten slot, and after the ring's bars;
  - 0 on an empty ring and with `n` of 0.

  On a rolling ring (period 1, window 12) and on a direct one, `walked` counts bars, not slots.
- **`internal/protocol/feature/feature_test.go`** — `Input.Data` returns the ring's `walked`; with a gap
  on one end, a pair's two reads return the same number of values but different bar counts.

### Acceptance

- `go test -race ./internal/protocol/... ./internal/engine/... ./internal/domains/featuresv2/` passes;
  `make check` clean.
- Reads still allocate nothing.

## Step 2 — `corr`

### Changes — `cmd/instantiate.go`

- `addFeatureV2`: when the entry's universe resolved, it creates each variant from a copy of its
  options, with `_universe` set to the universe. An entry without a universe, or with one that failed
  to resolve, passes its options unchanged.

### Changes — `internal/domains/featuresv2`

- `featv2.go` — **`sameBars(opts)`**:
  - nil without `_universe`;
  - otherwise an error naming the first pair whose ends differ in `Period × Window`, with their
    timeframes, and how many more pairs mismatch.
- `corr.go` (new):

  ```go
  const CorrID = "corr"

  type CorrConfig struct {
  	PeriodConfig
  }

  // Validate requires two bars at least: one has no variance.
  func (c *CorrConfig) Validate() error
  ```

  - `newCorr` builds `corr_<p>`: it decodes the options, calls `sameBars`, and sets `Pair`, `Deps`
    `[returns]` and `Lookback` `p`.
  - Its `Bind` takes `feature.PairDep[Returns](b, ReturnsID)` and allocates two `p`-long `[]Returns`.
    The node reads `x.Data(p, da)` and `y.Data(p, db)`. Only when both return `p` values in `p` bars
    does it return the Pearson correlation of the `Log` fields.
- The package comment lists `corr`.

### Changes — `internal/engine/data/datatest`

- `ReferenceOf(t, symbols, tfs...)`: one random window for every symbol, skipping `t` when any file is
  missing. `Sample`'s files are keyed by symbol and timeframe. `Provider` takes the subscription's
  symbol and timeframe. `Reference(t, tfs...)` is `ReferenceOf(t, []string{"BTCUSDT"}, tfs...)`. The
  package comment names the dataset per symbol.

### Tests

- **`cmd/instantiate_test.go`:**
  - **`TestInstantiateUniverseDep`** (new): a test-only type records its options. With a universe, it
    sees `_universe` equal to the built universe; without one, or on a universe that failed to
    resolve, it sees none.
  - `corr` on a `*` universe over 5m and 1h streams fails, as `feature "corr" variant 0: …`, naming the
    pair. On a universe pairing only 1h streams, it gets its spec.
- **`internal/domains/featuresv2/featv2_test.go`:**
  - `TestFeatures`: `corr_100`, with `Pair`, `Deps` `[returns]` and `Lookback` 100. The table's `Pair`
    check becomes per type;
  - `TestConfigErrors`: `corr` without a positive `period`, and with `period` 1;
  - **`TestCorr`** (new):
    - bound on a pair over a hand-built `returns` buffer of two rings;
    - known correlations: +1, −1, and one from hand values;
    - false while a gap on either end is within the last `p` bars, and a value again once it leaves;
    - false with fewer than `p` values on either end, or when either end is constant;
    - no allocation per call;
  - **`TestSameBars`** (new): no `_universe`, a universe of same-bar pairs, a rolling 1h paired with a
    direct 1h (same bar), and a 5m paired with a 1h — that last one an error naming both stream IDs,
    their timeframes, and the count of further mismatches.
- **`internal/engine/features/reference_test.go`:**
  - `reference.eval` takes the coordinate, a stream or a pair.
  - `TestFeaturesReference` runs over a `ReferenceOf` sample of BTCUSDT and ETHUSDT:
    - each symbol 5m deriving 1h, beside direct 1h;
    - a universe of every pair of streams with one bar length: the two 5m streams, and the six pairs
      of the four 1h-bar streams, rolling with direct among them;
    - `corr_20` and `corr_100` over `returns_1` and `returns_12`, on that universe, beside stage 8's
      specs.
  - The brute force for `corr`:
    - records each stream's `returns` `Log` by column as the engine writes them;
    - at a pair whose ends are both updated at the frame, takes the last `p` bars from that column,
      one bar back per step;
    - expects the Pearson correlation within 1e-9 when both ends recorded all `p` of them;
    - otherwise expects `Gap`, as it does at zero variance.
  - Every result is checked on at least one value and one absence on every coordinate.
  - The 2024 files have no missing bar, so only `TestCorr` exercises a gap.

### Acceptance

- `go test -race ./cmd/ ./internal/domains/featuresv2/ ./internal/engine/features/ ./internal/engine/`
  passes; `make check` clean.
- `go test -count=1 -run Reference -v ./internal/engine/features/ ./internal/engine/data/` passes with
  the dataset present.
- `make validate` passes on a scratchpad copy of `configs/data_logger_v2.json` with `corr` on a `*`
  universe over one timeframe. A copy whose universe pairs 5m with 1h fails, naming the pair.

## Step 3 — benchmark and documentation

### Changes — `internal/engine/features/bench_test.go`

- **`BenchmarkStepGraph`** — sub-benchmarks `refs/n=10`, `refs/n=100`, `refs/n=1000`, `all/n=10` and
  `all/n=100`:
  - direct 5m streams, each running the variants of the Decisions above;
  - `corr_100-returns_1` on the layout's universe, built as a `proto.Universe` over the stream table;
  - the same setup as `BenchmarkStep`: `Expand`, `New`, warm-up past the longest lookback (every
    result `Fresh`, pair results included), then one frame per iteration;
  - reports `ns/stream` and `ns/pair`, the time per frame divided by the streams and by the pairs, and
    allocations, which should be 0.
- `BenchmarkStep` is unchanged. Its setup is shared through a helper only if the two would otherwise
  duplicate it.

### Profile (one-off, not checked in)

- `go test -run '^$' -bench 'StepGraph/refs/n=1000' -cpuprofile <scratchpad>/cpu.out
  ./internal/engine/features/`, then `go tool pprof -top` on it.
- features.md records the share of `Ring.Data`, and of the nodes' own maths.

### Documentation

- [main.md](main.md):
  - stage 9 marked implemented;
  - iteration 2's gate: the benchmark's numbers, the decision left to review.
- [features.md](../../discussions/features.md):
  - § Implementations: `corr`;
  - § Contract sketch: `Data`'s bar count;
  - Open Questions: the dependency-copy question answered by the profile, or narrowed by it;
  - WIP: stage 9, and both benchmarks' numbers;
  - Solution: this stage.
- `docs/Architecture.md`:
  - `frame`'s `Data` reporting the bars it walked;
  - the composition root injecting a feature entry's resolved universe as `_universe`.
- `docs/Commands.md`:
  - the `BenchmarkStepGraph` row;
  - the `features` reference row: `corr`, and BTCUSDT with ETHUSDT;
  - the reference tests skip without `data/ETHUSDT` too.
- `configs/README.md` § Features:
  - `corr` (`period`, at least 2; reads `returns`; a pair feature; `corr_100-returns_1`);
  - its universe's pairs must share a timeframe;
  - it has no value while either end's last `period` bars have a gap;
  - the error in § Common errors.

### Acceptance

- `go test -run '^$' -bench 'Step' -benchmem ./internal/engine/features/` reports 0 allocations per
  frame for every sub-benchmark.
- `make check` clean.
- Stage acceptance ([main.md](main.md)):
  - `corr` equals a brute-force Pearson over the same bars, and is absent while either end's window
    has a gap, over BTCUSDT and ETHUSDT pairs of same-kind and mixed-kind streams;
  - one instance per `returns` variant;
  - a universe pairing different bar lengths fails `corr`'s factory, naming the pair, and
    `--validate-only` reports it;
  - pair results computed but not exported;
  - the benchmark checked in, with no allocation per frame.

## Documentation recorded at planning

Committed with this plan, before step 1:

- [main.md](main.md):
  - Structure: `stage-9-corr.md` planned;
  - iteration 3's decision on pair history reads: aligned or absent, through `Data`'s bar count;
  - stage 9's touches and acceptance: `Data`'s bar count, `datatest.ReferenceOf`, the profile;
  - Open items, iteration 3: the fewest aligned bars, zero variance and the benchmark's pair counts
    resolved here.
- [features.md](../../discussions/features.md):
  - § Feature graph: a pair feature reading history computes only over exactly aligned bars, known
    from `Data`'s bar count;
  - Open Questions: results over windows with gaps, computed over the bars that remain, with a state
    of their own.

## Out of scope

- Exporting pair results, and `configs/data_logger_v2.json` (stage 10).
- Results over windows with gaps, and a state for them (features.md § Open Questions).
- A bar count from `Input.Last`, for pair features over raw candles.
- Copies of dependency results; the profile only informs them.
- Pair features over pair results, and asymmetric pair order
  ([features.md](../../discussions/features.md) § Open Questions).
- The parallel scheduler (iteration 2).

## Verification

```bash
# step 1
go test -race ./internal/protocol/... ./internal/engine/... ./internal/domains/featuresv2/
# step 2
go test -race ./cmd/ ./internal/domains/featuresv2/ ./internal/engine/features/ ./internal/engine/
go test -count=1 -run Reference -v ./internal/engine/features/ ./internal/engine/data/
make validate CONFIG=<scratchpad copy>
# step 3
go test -run '^$' -bench 'Step' -benchmem ./internal/engine/features/
# every step
make check
```
