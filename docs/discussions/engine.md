# Engine

## Topic

The engine wires the protocol layers together: it constructs components from config, connects their channels, controls ingestion timing, and owns startup and shutdown. Each engine is a fixed topology, so partial pipelines can be exercised during development.

Objective of this discussion: document the wiring and timing model, record the decisions behind the registry/DI approach and the pacer, and identify the correctness issues that must be resolved before a backtesting engine is built on this foundation.

## Current Understanding

### Contract

```go
type Runnable interface {   // internal/registry/registry.go
	Run(ctx context.Context) error
	Close()
	Describe() proto.Manifest // what it built, with its config
}
```

Every component follows the same four-phase lifecycle — `Init` (allocate channels, validate) →
`Streams` (hand out read ends) → `Start` (spawn goroutines) → `Close`. The engine drives all of
them in that order and is the only place that knows the topology.

### Registered engines

| Engine | File | State |
|---|---|---|
| `data_logger` | `internal/engine/data_logger.go` | **Working.** The data layer (`internal/engine/data`) → `Next` → pacer (`pacer` block: `unpaced`, or `fixed`, one frame per interval) → feature engine `Step` → log + export, one row per stream update with its stream's results. `limit` caps frames. Built per `docs/plans/data-layer-v2/stage-6-data-logger-v2.md`; features per `docs/plans/features-layer-v2/stage-7-data-logger-v2.md` ([[features]]). |
| `backtesting` | `internal/engine/backtesting.go` | A single comment line. |

`docs/plans/v1-retirement.md` deleted the v1 engines — the v1 `data_logger`, `signal_logger` and
`full` — with the strategy contract, and renamed `data_logger_v2` to `data_logger`.

### Dependency injection

`cmd/` is a hand-written composition root, split into two phases joined by a `components` struct (`docs/plans/composition-root-split.md`). `instantiate` (`cmd/instantiate.go`) lists each data entry's assets from its provider type's index, builds the stream table from those the entry's filters match and its `derive`, then one provider per direct stream, by its index, then creates the feature specs, each on the streams or pairs its entry's rules select, and the exporter, which it checks, from the registries. `wire` (`cmd/wire.go`) validates cross-references, then stuffs resolved instances into the engine's option map under underscore-prefixed keys (`_config`, `_streams`, `_providers`, `_features`, `_exporter`) and creates the engine. `build` (`cmd/main.go`) runs both and merges their errors. The engine factory type-asserts the instances back out. `_config` is the config file as loaded: the engine's `Describe()` returns it with what it built, the run manifest, which `--describe <path>` writes without running, and which `Run` hands the exporter to write beside the rows ([[ui]]).

The registry (`internal/registry/registry.go`) is a set of package-level, generic,
mutex-guarded `map[string]Factory[T]`, populated by `init()` side-effect imports in `main.go`.

### Pacing

`internal/flow/timing/pacer.go` defines `Pacer`, `Wait(ctx, boundary)`, called once per frame before
the feature engine steps it. `Unpaced()` never waits; `Fixed(interval)` releases one frame per tick
of a ticker started on the first `Wait`, keeping one missed tick at most. `data_logger`'s `pacer`
block selects one (`internal/engine/pacer.go`); without one it runs unpaced. Factor (simulated
speed) and manual modes are designed, not built ([[pipeline-runtime]] § Solution).

### Known gaps and defects

Numbered as first listed; defects 2, 3 and 7–10 belonged to the v1 engines and went with them.

- **Defect 1: pacing type falls back silently.** ~~Resolved~~ — see [[config]]. The type, now
  `PacerType`, is a string enum with a validating `UnmarshalJSON`; there is no fallback path.
- **Defect 4: config parsing is triplicated.** ~~Resolved~~ — see [[config]]. The three parsers are
  gone; each engine declares an options struct decoded by `config.Decode`.
- **Defect 5: `NewFullEngine` is dead code.** ~~Resolved~~ — deleted alongside the parser it
  duplicated.
- **Defect 6: untyped, unvalidated config.** ~~Resolved~~ — see [[config]] for the five failure modes
  and the decoding contract that closed them.
- **Defect 11: thin test coverage.** `flow/pipe` has no tests of its own; `FanIn` runs in the data
  layer's tests.

## Decisions

- **Engines own wiring; domains own logic.** Domains never import each other, only `protocol` —
  which is what makes alternative topologies cheap to add.
- **Multiple engines rather than one configurable engine.** Each is a fixed topology, so a partial
  pipeline stays runnable while downstream layers are unbuilt. `data_logger` is the one registered
  today.
- **Registry + `init()` side-effect registration.** Components self-register; adding one requires no
  change to `main.go`. Cost: package-level mutable state.
- **`_`-prefixed option keys carry resolved instances**, passing constructed dependencies through the
  same map as scalar config. Keeps the DI graph invisible to the type system — errors surface as
  runtime assertion failures.
- **Timing is the engine's concern, not the provider's.** The pacer releases frames between the data
  layer and the feature engine, so one provider serves both live and replay. `fixed` pacing
  propagates backpressure upstream through the data layer's ring capacity rather than buffering.
- **Errors are streamed, not returned.** Every component exposes an error channel; the data layer
  merges its providers' and logs them.
- **Context cancellation is the shutdown signal**, installed once in `main.go`.
- **Config decoding is strict and lives with each component** — see [[config]].

## Solution

Two things need resolving before the backtesting engine is written, because a backtest inherits both:

**Determinism.** `FanOut`'s drop-oldest policy made runs non-reproducible under load, which
directly contradicts the methodology in `docs/Backtesting.md` — permutation tests and walk-forward
comparisons are meaningless if two runs on the same data differ. `FanOut` went with the v1 engines;
the policy returns with a fan-out to several consumers of a frame (strategies). Options:

- **Blocking fan-out** (slowest consumer sets the pace). Deterministic, simple, but one slow
  strategy stalls the whole pipeline and a deadlock becomes possible if a consumer never drains.
- **Policy per engine** — drop for live, block for backtest. Correct behaviour in both modes, at the cost of two code paths and the risk that they diverge.
- **Unbounded buffering for backtests.** Deterministic and non-blocking, but memory grows with the slowest consumer's lag.
- **Drop, but count and report.** Keeps current behaviour and makes the loss visible. Insufficient on its own for backtesting, but worth having regardless — silent loss is the real problem.

Option 2 is the likely answer; option 4 should happen either way.

**Run length.** Bounded by the engine, not the provider (`docs/plans/data-logger-frame-limit.md`).
`data_logger` counts frames up to `limit`, then returns, closing the data layer and its providers.
`DataProvider.Open` takes no limit; each lane opens its provider when the data layer starts.

**One engine.** The v1 engines and the strategy contract deleted, `data_logger_v2` renamed
`data_logger` (`docs/plans/v1-retirement.md`).

**Run manifest.** The engine describes what it built — streams, the feature graph — and
`--describe <path>` writes it with the config (`docs/plans/ui/stage-0a-describe.md`); every run's
exporter writes it beside the rows (`docs/plans/ui/stage-0b-run-manifest.md`).

**Composition root.** Instantiation and wiring split into separate phases (`docs/plans/composition-root-split.md`).

**Config typing.** Resolved and moved to [[config]] — component config structs decoded strictly by
`config.Decode`, validating enums, and a `--validate-only` dry run. Defects 1, 4 and 6 below are
closed by that work.

**Backtesting engine.** Not yet designed. It needs, at minimum: a deterministic pacer (`unpaced` drains as fast as possible; or a manual one, stepped by the backtest), a fill simulator (see [[execution-layer]] — the mock executor and the backtest fill model are plausibly the same component), a risk implementation for P&L, and many cheap engine instances for parameter sweeps. That last requirement is flagged as unresolved in `Architecture.md` ("Backtesting strat param optimisation needs many instances (how to handle TBD)") and is a genuine tension with package-level registry state.

## Open Questions

- Fan-out policy for several consumers of a frame (options above) — decide before the backtesting engine.
- How does a backtest instantiate hundreds of engine variants? The registry is package-global but factories are pure, so parallel instantiation looks safe — this needs confirming rather than assuming.
  - Sub-question with a bearing on [[config]]: do parameter sweeps go *through* `config.json`
    (generated files fed to `config.Load`) or bypass it (typed config structs built directly in Go
    and handed to factories in-process)? Bypassing looks better when the sweep driver is Go in the
    same binary — serialising to JSON only to parse it back is pointless. It does narrow what
    `--validate-only` is for: generated config files are its main use today, leaving only
    hand-edited configs if sweeps bypass the file.
- Where do metrics and health reporting live? Nothing measures throughput, latency or channel occupancy today, and the parallelism goals in `Architecture.md` cannot be evaluated without them.

## WIP

- `data_logger` is the one engine: providers → data layer → pacer → feature engine → frame log and
  JSONL export to `data/exports/`; `configs/data_logger.json` runs unpaced, `limit` 10000.
- `data_logger` describes itself (`Describe`); `make describe` writes the default config's manifest
  to `data/manifests/`; every run writes its own beside its rows in `data/exports/`.
- `backtesting` is unstarted; engines running strategies, risk and execution wait on
  [[strategy-layer]], [[risk-management]] and [[execution-layer]].
- `data_logger` has engine-level tests (`internal/engine/data_logger_test.go`) covering export, the
  frame limit, pacing and shutdown.
- Defects 1, 4, 5 and 6 are closed by the config work ([[config]]); 2, 3 and 7–10 went with the v1
  engines (`docs/plans/v1-retirement.md`). Next: settle the fan-out policy → design the backtesting
  engine.

## Resources

- `internal/engine/`, `internal/flow/`, `internal/registry/`,
  `internal/config/`, `cmd/main.go`, `configs/data_logger.json`
- `docs/Protocol.md` § Engine, `docs/Architecture.md`, `docs/Backtesting.md`
- Related: every other protocol discussion — [[data-layer]], [[features]], [[strategy-layer]],
  [[risk-management]], [[execution-layer]], [[monitor-layer]]
