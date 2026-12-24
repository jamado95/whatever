# Discussions

Protocol-level discussion documents, one per component in `docs/Protocol.md`. These are the
high-level, evolving discussions that inform finer-grained topic discussions and the implementation
plans in `docs/plans/`.

Opened 2026-07-26 from a full review of the codebase at commit `fbee380`.

| Document | Component | Implementation state |
|---|---|---|
| [config.md](config.md) | Config parsing / validation | Implemented — strict decoding, validating enums, `--validate-only`; data entries checked in `Load`, their streams built by the composition root from their providers' assets, universes as components (`docs/plans/config-instances.md`, `docs/plans/sources`) |
| [data-layer.md](data-layer.md) | Data layer / providers | Working (CSV); historical provider untested against a bounded range; no live provider |
| [data-layer-v2.md](data-layer-v2.md) | Data layer V2 — `internal/engine/data` module | **Iteration 1 implemented** — `docs/plans/data-layer-v2`; stages 1–6 (subscription model, stream table, `FrameBuffer` core, per-stream lanes, align and readiness, module API and rolling aggregation, the pipeline, the `data_logger_v2` engine, now `data_logger`) implemented; the v1 path deleted (`docs/plans/v1-retirement.md`); iteration 2 (live) next |
| [features.md](features.md) | Features | Working; 8 feature types in `internal/domains/features`, each with a value test, run by the feature engine in `data_logger` (`docs/plans/features-layer-v2`, iterations 1 and 3 complete); the originals deleted (`docs/plans/v1-retirement.md`); not reachable by strategies |
| [strategy-layer.md](strategy-layer.md) | Strategy layer | No contract — deleted with the v1 path (`docs/plans/v1-retirement.md`); the input contract reopens on `FeaturesView` |
| [execution-layer.md](execution-layer.md) | Execution layer | Empty stubs only |
| [monitor-layer.md](monitor-layer.md) | Monitor layer | Interface sketch only, marked `REVIEW` |
| [risk-management.md](risk-management.md) | Risk management | Stub file only |
| [engine.md](engine.md) | Engine | `data_logger`, the one engine, works; the v1 engines deleted (`docs/plans/v1-retirement.md`); `backtesting` unstarted |
| [multi-subscription.md](multi-subscription.md) | Cross-cutting — multi-stream flows | **Superseded** — config scope implemented; Synchronizer V2 and its seam built, then replaced by the data layer and deleted (`docs/plans/v1-retirement.md`) |
| [pipeline-runtime.md](pipeline-runtime.md) | Cross-cutting — runtime model, alignment point, clock | **Direction set** — frame-based data layer; partly implemented through data-layer-v2 (replay data layer, engine-side pacer, `data_logger`) |
| [ui.md](ui.md) | Cross-cutting — UI: Data, Studies and Config views | **In progress** — TypeScript SPA in `ui/`; iteration 0 done: the engine describes what it built in a run manifest, written by `--describe` and beside every run's rows (`docs/plans/ui`); the UI unstarted |
| [protocol.md](protocol.md) | Cross-cutting — what protocol holds, import direction | **Implemented** — universes and the feature handoff in protocol; `docs/plans/protocol-types.md`; universes as components, `docs/plans/config-instances.md`; `Stream` identity and `Asset`, `docs/plans/sources/stage-2-identity.md`. Open: `RiskManager`'s market data |
| [sources.md](sources.md) | Cross-cutting — sources and consumer rules | **Design agreed** — a `data` block replaces providers and subscriptions, `Stream` holds identity, consumer `rules`, parsed and resolved in config, replace named universes, provider types declare their assets through a `ProviderAssetIndex` and providers `Open`/`Close`, each data entry's streams are the assets its glob filters match, validation checks readiness with I/O; main plan locked (`docs/plans/sources/main.md`); iteration 1 done: stage 1, the `data` block; stage 2, `Stream` identity, `proto.Asset`, providers opened by their lanes; iteration 2 done: stage 3, `binance_csv`'s assets, streams by symbol globs, the exporter's `Check`; stage 3b, `ProviderAssetIndex` in place of a provider method. Open: `binance_historical`'s assets |

## Cross-cutting themes

Three issues recur across several documents and are probably worth resolving as themes rather than
per-layer:

1. **Silent configuration failure.** ~~Untyped `map[string]any` options with discarded type
   assertions mean typos and type mismatches produce zero values instead of errors.~~ **Resolved**
   as a theme — see [[config]]. Components declare config structs decoded strictly; unknown keys,
   wrong types and invalid enum values are startup errors. The `binance_historical` time window
   ([[data-layer]]) and the ticker fallback ([[engine]]) are closed. The one instance left outside
   the config layer, `buy_the_dip` ignoring its options, was deleted with the strategy contract.
2. **Determinism vs. liveness.** `FanOut` dropped data under load — deleted with the v1 engines, the
   policy returns with a fan-out to strategies — and features approximate their recursive
   definitions. Both are defensible for live trading and both undermine the reproducibility
   the backtesting methodology requires. Multi-stream synchronisation is the same axis — a shared
   logical clock versus free flow from providers. See [[engine]], [[features]],
   [[multi-subscription]] and [[pipeline-runtime]].
3. **The feature → strategy gap.** Features exist and work; no strategy contract exists to receive
   them. A contract on `FeaturesView` unblocks the strategy layer and everything downstream. See
   [[strategy-layer]].

## Not yet opened

- **Exporter** — implemented (`internal/domains/exporter`, JSONL) and planned under
  `docs/plans/data-viz-exporter.md`, but not a `Protocol.md` component. It is the bridge to the
  backtesting and visualisation pipeline and likely deserves its own discussion.
- **Backtesting pipeline** — methodology captured in `docs/Backtesting.md` and
  `research/Backtesting.md`; the engine-side piece is discussed under [[engine]].
