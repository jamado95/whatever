# Stage 10 — dependency copies (features layer v2, iteration 3)

## Context

[main.md](main.md) stage 10, built from the decision in
[features.md](../../discussions/features.md) § Feature buffer, *Dependency results are read from a
copy per stream* (agreed 2026-12-04). The goal is backtesting throughput: one fast thread per run,
with runs in parallel.

Stage 9's profile of `BenchmarkStepGraph` (refs, 1000 streams) found about 28% of a frame in
`Ring.Data` over `returns`. Each pair re-walks both ends' windows, so a stream in `k` pairs is walked
`k` times per frame. A prototype kept one copy per stream of each dependency's newest results. It
refilled the copy once, when the dependency fired, and served `Input.Data` from it. The prototype
results (medians of 6 runs, same machine):

| `BenchmarkStepGraph` | Stage 9 | Prototype |
|---|---|---|
| refs n=10 | 31.0 µs | 25.6 µs (−18%) |
| refs n=100 | 408 µs | 313 µs (−23%) |
| refs n=1000 | 5.51 ms | 4.24 ms (−23%) |
| all n=10 | 36.8 µs | 29.1 µs (−21%) |
| all n=100 | 3.17 ms | 1.95 ms (−38%) |

`BenchmarkStep` has no dependencies, and it ran 1.4–2.2% slower, probably because of the copy check
on every fire.

This stage keeps the prototype's design with three changes:
- columns without copies skip the copy check;
- the copy keeps no bar offsets;
- `frame` is not changed.

Markets are assumed to trade around the clock (Binance, Coinbase), so a copy holding a gap is rare.
`Input.Data` reads from a copy that has no gap, and walks the ring when it has one. Without offsets, a
copy's bar count is exact only when it has no gap.

```
returns_1 fires on A ─▶ ring A ─▶ copy A: Ring.Data(col, 100) — values and bars walked
                                    ├─▶ corr(A, B): x.Data(100) → copy A, when it has no gap
                                    ├─▶ corr(A, C): x.Data(100) → copy A, when it has no gap
                                    └─▶ …            one walk per stream and frame, not one per pair
```

The plan, with the decisions it records in [main.md](main.md) and
[features.md](../../discussions/features.md), is committed before step 1. The stage is then
implemented in two steps, in order. Each step is a review checkpoint. Its changes stay unstaged for
review and are committed once approved, and the next step starts from that commit. Every step leaves
the tree building, tested and `make check` clean.

| Step | Adds | Commit |
|---|---|---|
| 1 | `feature.Copy` and `feature.Cell`, which dependents bind to; `Input.Data` reading a copy | `feat(feature): read dependency results through copies` |
| 2 | The engine's copies, sized from their readers' lookbacks and refilled when their dependency fires; the benchmarks against stage 9; the stage's documentation | `feat(features): copy dependency results per stream` |

## Decisions

- **A copy is plain data in the contract.**
  - `feature.Copy[T]{Vals, Walked}` holds what `Ring.Data(col, depth)` returned at the column where
    the dependency last fired with a value.
  - Its depth is `cap(Vals)`, allocated by the engine.
  - The engine refills it with the existing `Ring.Data`. `frame` does not change.
- **`Input.Data` reads from a copy only when the copy has no gap.**
  - The copy has no gap when `Walked == len(Vals)`: every bar walked was `Fresh`.
  - For `n` up to the depth, `Input.Data` then returns the first `min(n, len(Vals))` values, with as
    many bars walked. That is exactly what `Ring.Data(col, n)` returns:
    - with `n` up to `len(Vals)`, the walk stops after `n` bars, all `Fresh`;
    - beyond `len(Vals)`, the refill's walk ended at the ring's bars, its first column or an overwritten
      slot, which also ends a shorter walk at the same bar.
  - A copy with a gap, a read beyond the depth, or an input without a copy reads the ring into `dst`,
    as today. Correctness never depends on a copy.
  - A gap costs only speed: until it leaves the window, that stream's readers walk the ring, as they
    do today. For `corr`, the result is then `Gap` anyway.
  - Bar offsets would keep reads with a gap on the copy. They are rejected: session-bound markets wait
    for a calendar, which keeps closures out of the bars.
- **A copy's values belong to the engine.**
  - When `Input.Data` reads from a copy, it returns the copy's values and ignores `dst`. They are
    valid during the node's call and never written, like `Input.Last`'s.
  - Nodes keep `dst` apart from what `Data` returns, so a ring read never writes into a copy. The
    test-only `diffOf` reassigns its scratch to the result today, and changes.
  - `zscore` and `corr` keep their scratch for ring reads.
- **Dependents bind to a `feature.Cell[T]`.**
  - A cell holds the dependency's view and its copies, by stream.
  - A binder's dependencies hold only `*Cell[T]`. A `*frame.View[T]` there is an error, and tests wrap
    their views.
  - Nodes see only `Input`s, which keep their stream's copy unexported.
- **Copy depths come from the readers' lookbacks.**
  - A dependency composed ID's depth at a stream is the longest `Lookback` among the instances reading
    it there. A pair instance counts on both ends.
  - Below 2, no copy is kept: a `Lookback` of 1 reads only the latest result, which `Latest` serves.
  - The reader count does not matter. One reader pays about the same either way: in the prototype's
    profile, `rsi` for `zscore` took about 5% of a frame read from the ring and about 6% refilled into a
    copy. One rule keeps every dependency read on one path.
- **Columns with copies are their own type.**
  - `copied[T]` embeds `results[T]` and overrides `fire`, `alloc` and `bytes`.
  - `newColumn` returns a `copied[T]` for an ID with a depth at some stream.
  - Columns without copies run stage 9's code, with no per-fire check.
- **A copy is refilled in `fire`, after the value is written.**
  - A dependent fires only when each dependency fired with a value at its column, at its stream or at
    both ends of its pair. Its reads therefore always find the copy refilled at that column.
  - A `Gap` or `Ended` write leaves the copy as it is, and nothing reads it until the next value.
  - Iteration 2 keeps this order: the refill is part of firing, so it ends before a producer decrements
    its pair nodes' counters.
- **Copies are sized in `newGraph` and allocated in `New`.**
  - The graph holds each copied column's copies as zero values, so `Bind` can take their addresses.
  - `New` allocates their `Vals`, as it allocates the rings and candle copies.
  - `--validate-only` allocates no copy.
- **Copies count in the memory estimate.** A copy takes `depth × size of T` bytes. `bytes()` counts
  them in their column, so `memoryWarning`'s total and per-ID figures include them.
- **Acceptance is measured back to back against stage 9.** Run on one machine, medians of 6 runs:
  - every `BenchmarkStepGraph` sub-benchmark at least 15% faster;
  - `BenchmarkStep` within the range of stage 9's own 6 runs;
  - no allocation per frame.

  The benchmark's prices have no gap, so every read uses a copy.

## Step 1 — `feature.Copy`, `feature.Cell` and `Input.Data`

### Changes — `internal/protocol/feature/feature.go`

```go
/*
Cell is a dependency's results as its dependents bind to them: its view, re-pinned each frame, and its
copies by stream, nil without any. The engine refills a stream's copy whenever the dependency fires
with a value there, and a dependent runs only then, so a copy holds the frame's read.
*/
type Cell[T any] struct {
	View   *frame.View[T]
	Copies []Copy[T]
}

// Copy is a dependency's newest results at one stream, as Ring.Data returned them at its depth,
// cap(Vals): its values, newest first, and the bars walked. The engine allocates and refills it.
type Copy[T any] struct {
	Vals   []T
	Walked int
}

type Input[T any] struct {
	v    *frame.View[T]
	i    int
	last *[]T     // the engine's copy of a candle input; nil on a dependency's
	cp   *Copy[T] // the engine's copy of a dependency input; nil without one
}

/*
Data returns up to n Fresh values, newest first, one bar per step back from the ring's latest update at
or before the frame, with the bars walked (frame.Ring.Data). For n up to the depth of the engine's copy
of a dependency input, when no bar of the copy was skipped, they are the copy's: valid during the
node's call, never written, never passed back as dst. Otherwise they are appended to dst[:0].
*/
func (in Input[T]) Data(n int, dst []T) ([]T, int) {
	if c := in.cp; c != nil && n <= cap(c.Vals) && c.Walked == len(c.Vals) {
		k := min(max(n, 0), len(c.Vals))
		return c.Vals[:k], k
	}
	return in.v.Data(in.i, n, dst)
}
```

- `Dep` and `PairDep` take each end's copy from the cell: `&Copies[s]` when the cell has copies.
- `dep[T]` takes a `*Cell[T]`. Anything else, a `*frame.View[T]` included, is
  `dependency %q is not %T`.
- `NewBinder`'s comment: `deps` maps a dependency type to a `*Cell[T]`.

### Changes — `internal/engine/features`

- `results.go`:
  - `results[T]` keeps the `feature.Cell[T]` its dependents bind to, with `View` set to `&view` in
    `newResults`;
  - `cell()` returns the cell's address;
  - no copies yet.
- `features_test.go`: `diffOf` keeps its scratch apart from what `Data` returns.

### Tests

- **`internal/protocol/feature/feature_test.go`**:
  - binders built with cells;
  - **`TestInputCopy`** (new), a seeded property test over random rings, direct and rolling:
    - the rings take `Fresh`, `Gap` and `Ended` slots, with writes wrapping past the ring's slots;
    - at each column, a copy of random depth is refilled as the engine does it, with `Ring.Data`;
    - for every `n` from 0 to the depth plus one, `Input.Data(n)` equals `Ring.Data(col, n)`, in
      values and bars walked;
    - the copy's values are returned, and `dst` is left untouched, exactly when the copy has no gap
      and `n` is within its depth;
  - **`TestInputCopyEnds`** (new): `PairDep`'s two inputs each read their own end's copy, and a stream
    without a copy reads the ring;
  - `TestBindErrors`: a `*frame.View[T]` in a binder's dependencies is an error;
  - `TestInputAllocations`: a read from a copy allocates nothing.
- **`internal/domains/featuresv2/featv2_test.go`** and
  **`internal/engine/features/results_test.go`**: views wrapped in cells.

### Acceptance

- `go test -race ./internal/protocol/... ./internal/engine/... ./internal/domains/featuresv2/` passes;
  `make check` clean.
- Behaviour unchanged: the engine keeps no copy yet.

## Step 2 — the engine's copies

### Changes — `internal/engine/features/graph.go`

```go
/*
copyDepths returns, by dependency composed ID, each stream's copy depth: the longest Lookback among the
instances reading it there, a pair's counting on both ends; 0 below 2. An ID without a depth at any
stream is absent.
*/
func copyDepths(st *proto.Streams, instances []instance) map[string][]int
```

- `newGraph` calls it before building the columns, and passes each ID's depths to `newColumn`.
- `Graph`'s comment: its nodes hold the addresses of its views, candle copies and dependency copies.

### Changes — `internal/engine/features/results.go`

- `newColumn(f, shapes, depths)` returns a `copied[T]` when `depths` has a depth at some stream, and
  a `results[T]` otherwise.
- `copied[T]`:

  ```go
  // copied is a column whose history dependents read: results with a copy at each stream with a depth,
  // refilled when its node fires with a value.
  type copied[T any] struct {
  	*results[T]
  	depths []int // by stream; 0 without a copy
  }
  ```

  - at construction, its cell's `Copies` holds one zero `feature.Copy` per stream, so binders can take
    their addresses;
  - `alloc`: the buffer, then `Vals` with capacity `depth` at each stream with a depth;
  - `fire`: `results[T].fire`, then, after a value, where the ring's stream has a depth:
    `c.Vals, c.Walked = r.buf.Ring(ring).Data(col, cap(c.Vals), c.Vals)`;
  - `bytes`: `results[T].bytes`, plus `depth × size of T` per copy.
- `column.cell`'s comment: the `*feature.Cell[T]` dependents bind to.

### Changes — comments only

- `engine.go`: `New` allocates the dependency copies, through each column's `alloc`.
- `memory.go`: `memoryWarning` counts the dependency copies in their columns.

### Tests

- **`graph_test.go`**:
  - **`TestGraphCopyDepths`** (new):
    - the depth at a stream is its readers' longest `Lookback`;
    - a pair reader counts on both ends;
    - readers with a `Lookback` of 1 leave no depth;
    - an ID nothing reads has no entry;
    - in a chain (`ddiff` over `diff` over `last`), each dependency has its own depths;
  - `TestGraphNoRings`: `newGraph` allocates no copy either.
- **`results_test.go`**:
  - **`TestColumnCopies`** (new):
    - `newColumn` returns a `copied[T]` only when given a depth;
    - after a fire with a value, the copy at its ring holds `Ring.Data` at its depth and that column;
    - after a fire returning false, or a skip, the copy keeps what it held;
    - `bytes` counts the copies;
  - `TestColumnAllocations`: a copied column's `fire` allocates nothing.
- **`step_test.go`**: **`TestStepCopies`** (new).
  - Two test-only features read `last`'s history: `window(n)` on streams and `pwindow(n)` on pairs.
    Each records every read, its values and bars walked.
  - The run uses random legs (`randomLegs`) over direct and rolling streams, with gaps, so both copy
    reads and ring reads occur.
  - After each `Step`, every read recorded at that frame equals the ring's own read,
    `ViewOf[float64](fv, "last").Data(s, n, nil)`, at the same stream.
- **`memory_test.go`**: the estimate includes the copies.
- Unchanged, and now reading through copies:
  - `TestStepBruteForce`: `diff` and `ddiff`, at depth 2, over random gaps;
  - `TestFeaturesReference`: `zscore` and `corr`, at depths 5 to 100, rolling 1h among the streams.

### Benchmarks

- Two trees: a worktree of the plan's commit (stage 9's code), and this step.
- Command: `go test -run '^$' -bench 'Step' -benchmem -count 6 ./internal/engine/features/` on each,
  run one after the other.
- Compare medians against the Decisions' acceptance.

### Documentation

- [main.md](main.md):
  - stage 10 marked implemented;
  - iteration 2's gate: the benchmark numbers with copies.
- [features.md](../../discussions/features.md):
  - § Contract sketch: dependency reads from a copy return the engine's copy;
  - § Feature buffer: the memory warning counts the dependency copies;
  - § Feature layer pieces: the feature engine row adds dependency copies;
  - WIP: stage 10, with both benchmarks' numbers;
  - Solution: this stage.
- `docs/Architecture.md`:
  - `feature`: `Cell` and `Copy`;
  - `internal/engine/features`: a copy per stream of each dependency's results whose history its
    dependents read, refilled when it fires, and read through `Input.Data` when it has no gap.

### Acceptance

- `go test -race ./internal/protocol/... ./internal/engine/... ./internal/domains/featuresv2/` passes;
  `make check` clean.
- `go test -count=1 -run Reference -v ./internal/engine/features/` passes with the dataset present.
- The benchmarks meet the Decisions' acceptance.
- Stage acceptance ([main.md](main.md)):
  - every dependency read equals the ring's read, in values and bars walked, whether it came from the
    copy or the ring, gaps and rolling windows included;
  - the brute-force and reference tests pass unchanged;
  - the benchmarks are faster as set out in the Decisions, with no allocation per frame.

## Documentation recorded at planning

Committed with this plan, before step 1:

- [main.md](main.md):
  - Structure: `stage-10-dependency-copies.md` planned; pair export renumbered to
    `stage-11-pair-export.md`;
  - iteration 3's decision on dependency copies, replacing *Dependency results keep no copy*;
  - stage 10's section, and pair export as stage 11, with every reference to it;
  - iteration 2 gated on stage 9's benchmark, measured again with stage 10's copies.
- [features.md](../../discussions/features.md):
  - § Feature buffer: the decision, with reads from a copy only when it has no gap, markets assumed
    24/7;
  - Open Questions: *Copies of dependency results* removed, resolved;
  - WIP: stages 8–11.

## Out of scope

- Reads from a copy that has a gap, which would need each value's bar offset: session-bound markets
  wait for a calendar.
- Candle copies: they stay a `[]proto.Candle` per stream, read through `Input.Last`, with no bar
  count.
- Copies of pair results: no pair feature reads another's.
- Dropping `zscore`'s and `corr`'s scratch, which ring reads still need.
- A feature reading its own past results (iteration 4).
- A contiguous ring layout, where a window would be one slice and need no walk.
- The parallel scheduler (iteration 2).
- Pair export (stage 11).

## Verification

```bash
# every step
go test -race ./internal/protocol/... ./internal/engine/... ./internal/domains/featuresv2/
make check
# step 2
go test -count=1 -run Reference -v ./internal/engine/features/
go test -run '^$' -bench 'Step' -benchmem -count 6 ./internal/engine/features/   # on both trees
```
