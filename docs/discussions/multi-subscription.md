# Multi-Subscription Flows

## Topic

`Architecture.md` targets hundreds to thousands of concurrent streams, correlated-asset signals and
multi-asset portfolios. The engine started out carrying exactly one `Subscription` — one symbol at
one timeframe — end to end.

Objective of this discussion: work out how multiple subscriptions enter the design — where they are
declared, how they are carried through the pipeline, and whether they advance under a shared clock
or independently. Four subtopics:

1. Multiple timeframes for the same symbol.
2. Fully independent multi-subscription flows.
3. Scope of subscriptions in config — top-level, nested per-engine, or per-provider — and the
   resulting dependency structure in code.
4. Actively synchronising subscriptions (through the ticker module, for example) versus letting them
   flow freely from providers and resolving synchronicity downstream.

The config scope (§3) is decided and stands. The strategy/feature input seam (§5) and the
synchronizer behind it, **Synchronizer V2**, were built (`docs/plans/multi-subscription/main.md`,
stages 1–4), then superseded by the data layer ([[data-layer-v2]]), which carries every subscription
through per-stream lanes, readiness and the feature engine; `docs/plans/v1-retirement.md` deleted
them with the v1 engines. §4 and §5 are kept for the reasoning the data layer carried over.

## Current Understanding

### State of the code

| Site | Shape |
|---|---|
| `proto.Subscription` | `{Symbol, Timeframe, Provider, Derive}`; `ID()` = `symbol:timeframe:provider`. The stream table (`proto.Streams`) holds one entry per subscription and derived window. |
| `proto.MarketData` | `{Subscription, Candle, ReceivedAt}`. `Candle.CloseTs` is the venue's close time verbatim — for Binance **ms, 1ms before the boundary**. `Timeframe` exposes `TimeframeS()` and `TimeframeMs()`. |
| `config.Config.Subscriptions` | Top-level list; required fields, unique `ID()`, provider reference resolved at the composition root. |
| Provider instances | Keyed by instance `name`; each sub is injected the instance its `provider` names (`_providers map[Subscription]DataProvider`). Subs naming the same block **share one instance** and `Init` overwrites its sub — the per-sub materialisation decided in §3 is not implemented. The default config sidesteps it with one block per sub; `data.New` rejects one instance under two subscriptions until it is. |
| `data_logger` | Runs on the data layer (`internal/engine/data`): per-stream lanes, readiness, rolling derivations, an engine-side pacer and the feature engine; one row exported per stream update ([[data-layer-v2]]). |
| `pipe.FanIn` | Merges the lanes' outputs in arrival order into readiness. |
| Strategies | No contract ([[strategy-layer]]). |
| `RiskManager.Init` | One `<-chan MarketData`. |

### Shared-window blocker

`FeatureChain` held one window sized to the maximum `Lookback()`, so two subscriptions through one
chain interleaved; one chain per sub resolved it, but kept cross-asset features out of the chains and
memory at `streams × max_lookback × sizeof(MarketData)`. The feature engine, which replaced the chains,
keeps one candle copy per stream and runs pair features on its graph ([[features]]).

## Decisions

- **Cross-stream synchronization is upstream, not the consumer's job.** Strategies and cross-asset
  features read aligned frames; alignment lives in the data layer's readiness ([[data-layer-v2]]). The
  §5 seam was its first form.
- **`data_logger` exports each stream update once** — a row per stream `Fresh` at the frame's column.
- **Columns are in ms (`Timeframe.TimeframeMs()`), mapped by `ceilDiv(CloseTs, strideMs)`**
  (`proto.Streams.Column`) — the first boundary at or after the close, so exact-boundary and
  boundary−1ms (Binance) closes share a column. Early closes are absorbed widely: anything in `(B − stride, B]` maps to boundary `B`, so the
  tolerance is a full finest stride (59.999s at 1m, 4m59.999s at 5m), set by the finest timeframe
  present, not the candle's own.
- **Replay ordering** was first a k-way merge (`OrderedFanIn`, by `CloseTs`) in front of V2, so lane
  skew never reached its window. The data layer replaced it with per-stream ring capacity, which
  bounds skew without ordering lanes ([[data-layer-v2]] § Reversed on 2026-10-22).
- **A stream is identified by `(provider, symbol, timeframe)`.** `proto.Subscription` carries all
  three; a derived stream's ID names its source. Consumers index the stream table. No separate
  `StreamKey` type.
- **One subscription per provider instance** for increment 1 (a provider block is a template
  materialised once per sub, §3); increment 2's multiplexing venues may take many subs per instance
  via `Init([]Subscription)`.
- **Feature state is per-stream, not per-engine.** Forced by the shared-window blocker.
- **Config scope** — top-level subscription list (§3).

## Solution

### 1. Multiple timeframes for the same symbol

The fork is **derive or subscribe**:

- **Subscribe independently** — two provider instances, `BTCUSDT@1m` and `BTCUSDT@1h`. Simple, works
  for any venue. But the two streams can disagree (different source rounding, different arrival
  times), and a 1h bar arrives once per 60 1m bars, so consumers see wildly different rates.
- **Derive by aggregation** — subscribe to the finest timeframe and roll it up. Guarantees the
  coarse series is exactly consistent with the fine one, and one venue connection serves many
  timeframes. Costs a new aggregation concept (a provider decorator? a pipeline stage? a feature?)
  and cannot produce history older than the fine subscription's warm-up.

Aggregation looks stronger for correctness and for connection economy, but it needs a home in the
architecture that does not currently exist. Note also that `Lookback()` is expressed in candles, so
the same number means different wall-clock spans per timeframe — already an open question in
[[features]] and sharper here.

### 2. Fully independent multi-subscription flows

The cheapest generalisation: N parallel single-subscription pipelines — provider instance → ticker →
feature chain → strategy — sharing only the singleton risk manager and the executors.

- Requires no change to `Subscription`, `DataProvider`, or `FeatureChain`.
- Gets multi-asset portfolios immediately, since risk is already the single portfolio owner.
- Does **not** get cross-asset features or correlated signals: the flows never meet before risk.
- Pushes the fan-in problem entirely onto `RiskManager.Init`, which takes one data channel today.

Superseded as the first increment by the seam (§5), but still the shape `RiskManager` fan-in faces.

### 3. Scope of subscriptions in config — decided

**Decided.** Subscriptions are a **top-level list**, siblings of providers, features and universes,
each naming the provider that serves it:

```json
"providers":     [ { "type": "binance_csv", "name": "binance" } ],
"subscriptions": [ { "symbol": "BTCUSDT", "timeframe": "1m", "provider": "binance" },
                   { "symbol": "BTCUSDT", "timeframe": "1h", "provider": "binance" } ]
```

The load-bearing choices:

- **No name; identity from fields.** A subscription is `{symbol, timeframe, provider}`; its `ID()` —
  the canonical `symbol:timeframe:provider` — is the reference handle, and the `(symbol, timeframe,
  provider)` tuple must be unique across the list. The config subscription *is* `proto.Subscription`.
- **Each sub names its provider.** Providers have an instance `name` (default = `type`); the
  reference resolves in the composition root.
- **A provider block is a config template.** Increment 1 materialises one provider instance per
  subscription bound to it (→ N instances), leaving `Init(sub)` untouched — *not yet
  implemented*, see State of the code. Increment 2's multiplexing venue (`Init([]Subscription)`,
  [[data-layer]]) can collapse many subs onto one instance without changing the config model.
- **Features: per-stream sets through universes** ([[features]] § Universes).
- **Strategy→sub assignment** was composition-root level, a strategy block listing subscription IDs;
  it went with the strategy contract (`docs/plans/v1-retirement.md`, [[strategy-layer]]).

**Validation split:** every cross-reference (sub→provider, feature→universe) resolves in
the composition root / `--validate-only`, no I/O. Only *capability* validation (does the venue carry
this symbol at this timeframe) stays at `Init`. Strict decoding from [[config]] applies unchanged.

Rejected: **per-provider** and **per-engine** scoping (no earlier validation, since a provider cannot
check symbols without I/O); **named-map with by-name references** (same validation benefit, more
indirection).

### 4. Active synchronisation versus free flow

The [[engine]] fan-out policy question in a new guise — the determinism-versus-liveness axis.

- **Actively synchronised, e.g. through the ticker.** A coordinating clock releases values across all
  streams in timestamp order. Deterministic and reproducible, as `docs/Backtesting.md` requires, and
  the only way to prevent look-ahead in a multi-stream backtest. Costs: the slowest stream paces
  everything, it needs bounded lookahead buffering, and `Ticker` grows from a single-channel gate into
  a multi-stream scheduler.
- **Free flow, synchronicity resolved downstream.** Providers emit independently; the seam aligns.
  Matches live trading and keeps `Ticker` as-is. Costs: non-reproducible ordering.
- **Hybrid by mode** — free flow live, coordinated replay clock in backtest. Correct in both, at the
  cost of two paths that can drift, and it forces the alignment semantics to be specified twice.

Clock models assessed for the seam:

| Model | Clock | Emission gate | Out-of-order | Jitter |
|---|---|---|---|---|
| **A — arrival-order (V1, removed)** | Next-higher `CloseTs` arrival | Arrival of an advancing candle | Singleton at current time; breaks `Now ⊆ NowFwdFill` and `Time = leg CloseTs` | Immediate, no coalescing |
| **B — data-driven** | Min `CloseTs` > current across subs | New data from any sub | Discarded (immutable boundaries) | Deadline per boundary |
| **Wall-clock** | Real-time tick (N ms) | Any new data since last tick | Not a concept (`Time` = decision time) | Absorbed into tick |
| **V2 — buffer matrix (chosen)** | Column grid at finest stride; newest datapoint advances the window | Column complete (every stream's owning candle present) | Accepted while in window — late frame emitted `Stale`; below window dropped | Absorbed by the window (2× coarsest period) |

V2 tolerated *bounded* disorder but did not order streams: with `FanIn`, per-lane tickers left replay
skew far outside its window, so an ordered merge went in front of it. The data layer settled the axis
instead: per-stream lanes released by readiness, replay skew bounded by ring capacity, and a deadline
stage per lane for live (iteration 2) — [[data-layer-v2]].

### 5. Strategy/feature input seam — `SyncEventV2` (deleted)

Decided and built: a synchronizer combinator between the per-stream feature chains and their
consumers, `SynchronizerV2.Sync(map[Subscription]<-chan ExtendedMarketData) <-chan *SyncEventV2`,
each event one forward-filled leg per stream at a column, with consumers taking
`Init(in <-chan *SyncEventV2)`. Its semantics — a column grid at the finest stride, a candle's column
the first boundary at or after its `CloseTs`, a stream's owning column, frames released once every due
stream is present — carried over into the data layer's readiness ([[data-layer-v2]]); its bounded
window and dispatch-once freshness tags did not. Lookback stayed the consumer's: the seam aligned
across streams at one instant. Deleted with the v1 engines by `docs/plans/v1-retirement.md`;
consumers read the data layer's `frame.View` and the feature engine's `FeaturesView`.

**Plans executed:** `docs/plans/multi-subscription/main.md` (stages 1–4), `docs/plans/synchronizer-v2.md`,
`docs/plans/synchronizer-v2-readiness-split.md`, `docs/plans/synchronizer-v2-test-segregation.md`,
`docs/plans/synchronizer-v2-ms-columns.md`, `docs/plans/synchronizer-v2-ordered.md`,
`docs/plans/synchronizer-v2-migration.md`, `docs/plans/data-logger-frame-limit.md`, then
`docs/plans/v1-retirement.md`.

## Open Questions

- Live ordering, pacing and derive-versus-subscribe — answered in [[data-layer-v2]]: per-stream
  lanes with a deadline stage per lane (live, iteration 2), an engine-side pacer, and coarser series
  derived where finer data exists. Replay is built in `data_logger`.
- Should `Lookback()` become duration-based rather than candle-based once one engine sees several
  timeframes?
- Does `RiskManager.Init` take one merged data channel or a keyed set? A merged channel is a smaller
  change but discards the provenance risk needs for per-symbol marking.
- What is the memory and goroutine budget per stream, and at what stream count does the
  channel-per-stage topology stop paying? Nothing measures throughput or occupancy ([[engine]]).

## WIP

**Synchronizer V2 — superseded and deleted.** The V2 migration, the frame limit and the two issues
they hit — Binance's ms `CloseTs` 1ms before the boundary, fixed with ms columns and `ceilDiv`, and
lane skew against V2's window, fixed by the ordered merge — were resolved on the v1 path (plans in
§5). The data layer replaced it; what carried over is ms columns with `ceilDiv` and `limit` counting
frames. `docs/plans/v1-retirement.md` deleted it with the v1 engines.

## Resources

- `internal/protocol/subscription.go` (`Subscription`), `internal/protocol/provider.go` (`MarketData`),
  `internal/protocol/stream.go` (`Streams`)
- `internal/engine/data/`, `internal/engine/data_logger.go`, `cmd/instantiate.go` (provider
  injection), `internal/config/config.go`
- `internal/domains/provider/binance_csv.go` (`CloseTs` parsing), `configs/data_logger.json`
- `docs/Architecture.md`, `docs/Backtesting.md`
- Related: [[data-layer]], [[features]], [[strategy-layer]], [[engine]], [[risk-management]],
  [[config]]
