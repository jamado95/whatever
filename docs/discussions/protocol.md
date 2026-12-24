# Protocol

## Topic

What `internal/protocol` holds, and the import direction between the composition root (`cmd`),
`config` and the core (`engine`, `domains`).

Objective of this discussion: a rule for what belongs in protocol, so types that cross a layer
boundary carry their own invariants there, and `cmd` and `config` reach the core only through
protocol and the registry. First application: universes.

Opened 2026-11-15 from a review of the features-layer-v2 import graph at commit `0d71d03`.

## Current Understanding

### What protocol holds

More than interfaces:

| Kind | Examples |
|---|---|
| Interfaces | `DataProvider`, `ProviderAssetIndex`, `RiskManager`, `Executor`, `Monitor`, `Exporter` |
| Config-decoded value types | `Timeframe`, `TimeframeDerivationSet` and `StreamKind`, with validating `UnmarshalJSON` |
| Exchanged values | `Asset{Symbol, Timeframe}`, what a provider serves; `MarketData{Candle, ReceivedAt}`; `Stream`, holding its identity; the exporter's `Row` |
| Structures with logic | `Streams` and `NewStreams`, `Universe` with `Validate` |
| Contracts as concrete types | `feature.Feature` with `Validate`, `Spec`, `Binder`, `Input[T]`, `FeaturesView` and `ViewOf`; `frame` rings, buffers and views |

`docs/Architecture.md` § Design Rules states the rule in § Decisions.

### Import graph

`config` imports only `protocol`. `cmd` imports `config`, `registry`, `protocol`,
`protocol/feature` and `logger`, and blank-imports the domains and `engine` so their factories
register. The core imports `config` only for the factory helpers — `Decode`, `DecodeOptions`,
`Dep`, `OptDep`, `CheckGlob`, `Duration` — never for the file's shape.

### Config-decoded types

Data entries and universes are decoded from the file and consumed by the core. Data entries are
decoded into `config.DataConfig` ([[sources]]), whose fields, timeframes and derived windows `Load`
checks once per entry. The composition root lists each entry's assets from its provider type's
`ProviderAssetIndex`, takes the direct streams its filters match, `proto.Stream{Symbol, Timeframe,
Provider}` with the entry's name as `Provider`, and passes them with each entry's `derive`, by name, to
`proto.NewStreams`, which validates nothing. Each stream holds its identity: `ID()` is `symbol:timeframe:provider`, a derived stream's `Provider` being
`derived_<source ID>`. A lane opens its provider with its stream's `Asset`. Universes are components:
`config.UniverseConfig` holds a name, a type and the type's options, and the composition root builds
each from `reg.Universes` over the stream table and injects them; `Expand` consumes `proto.Universe`,
each holding the stream table it indexes, after running `Universe.Validate` on each. The `rules`
type, in `internal/domains/universe`, checks its rules' shape and resolves them into a canonical
`proto.Universe`. Config adds the checks that
span entries — names required and unique, a universe's type present, feature → universe references,
provider names — and prefixes each error with its path.

### Embedding versus protocol values

The feature contract has the domain factory return a `feature.Feature` value, and the engine
consumes that struct, so `Validate` and binding run at the boundary for every variant. A protocol
base type embedded in a domain type enforces nothing: the core sees an interface, the outer type can
shadow promoted methods, and a zero-value embed skips its constructor.

## Decisions

Agreed 2026-11-15.

- **Protocol holds the types layers exchange, not only interfaces.** A type belongs in protocol when
  it crosses a layer boundary and its invariants hold whichever implementation produces or consumes
  it. Those invariants live on the type (`Validate`, validating `UnmarshalJSON`), not in the layer
  that reads it first. Out of protocol: mechanisms (`Decode`, `Dep`, the registry), the file's own
  shape (`Config`, `ComponentConfig`), cross-entry checks (unique names, references between blocks),
  which stay in config, and per-implementation logic, which stays in domains.
- **`cmd` and `config` reach the core only through protocol and the registry**, blank imports for
  registration excepted.
- **The core keeps importing `config` for the factory helpers** — `Decode`, `DecodeOptions`, `Dep`,
  `OptDep`, `Duration`, which read a factory's `map[string]any`, and `CheckGlob`, which checks an
  option — never for the file's shape.
  `config` imports only protocol, so no cycle.
- **Domains fill in protocol values; embedding does not enforce invariants.** The core consumes
  protocol values that domains construct, as with `feature.Feature`. Embedding only for shared data
  fields. See § Embedding versus protocol values.
- **Universes are a protocol primitive, in the root package** beside `stream.go`, `Resolved`
  renamed `ResolvedUniverse`. Rules, their shape check, `Resolve` and `Resolved` move out of config.
  Reverses [[features]] § Feature layer "Universe resolution belongs to config"; its reason, a pure
  function independent of the feature engine, still holds. Config keeps the `universes` block's
  cross-entry checks. *Revised 2026-11-18, below: only the resolved universe stays in protocol.*

Agreed 2026-11-18, executed by [`docs/plans/config-instances.md`](../plans/config-instances.md):

- **A value type is built by its constructor; a component's protocol value is validated at the
  boundary.** `NewX(…) (X, []error)` returns the value with its `Validate` errors. A value a
  component's domain factory fills in has no constructor; the composition root runs its `Validate` on
  what the factory returns, as for `feature.Feature`. Fields stay exported, so a literal (a test's) is
  checked with `Validate` too.
- **A universe is a protocol value; how it selects streams is a component's.** `proto.Universe` is
  the resolved set (formerly `ResolvedUniverse`): `Streams`, the stream table it indexes;
  `Index`, its streams' indices into it; and `Pairs`. Its `Validate` enforces what consumers rely
  on: a table, indices in it, index and pairs ascending and unique, no self-pair, both ends of a pair
  in `Index`. Selection is a universe type's, registered in `reg.Universes`: its factory fills the
  universe in that canonical form, and the composition root validates it. Amended at review: a
  `NewUniverse` constructor first normalised and validated inside the factory. Today's rules, their
  shape check and `Resolve`
  become the `rules` type in `internal/domains/universe`, so another selection (top N by volume, a
  correlation cluster) is a new factory. The rule language is a config format, not a contract between
  layers: only the resolved set crosses into the engine.
- **One stream table, shared by pointer.** Each `Universe` holds the table it was built over, never
  a copy. The table is never written after `NewStreams`. `Expand` rejects a universe over a table
  other than its own. Not a singleton: tests and research runs build several tables in one process,
  and protocol holds no state.
- **Feature results are read through protocol.** `View` and `ViewOf` move to
  `internal/protocol/feature`, `View` renamed `FeaturesView`, so strategies read results without
  importing the engine ([[features]] § Open Questions, struct results).
- **`protocol` still imports nothing outside itself** ([[features]] § Feature layer). New
  subpackages import the root, never the reverse.

## Solution

Executed: [`docs/plans/protocol-types.md`](../plans/protocol-types.md), 2026-11-17.

| Piece | Was | Now |
|---|---|---|
| `Universe`, `Rule`, `Pairs`, `Resolve`, `Resolved` | `internal/config/universe.go` | `internal/protocol/universe.go`: `Universe`, `UniverseRule`, `UniversePairs`, `ResolvedUniverse`; `Universe.Validate`, `Universe.Resolve` |
| `View`, `ViewOf`, `Pair` | `internal/engine/features/view.go`, holding the engine's `*Graph` | `internal/protocol/feature`, `View` renamed `FeaturesView`. It holds an index `New` builds once — each composed ID's `*frame.Buffer[T]`, type-erased and unexported — and the pair table; `ViewOf` pins a buffer at the view's own frame, so a view kept past the next `Step` still reads its frame |
| Universe names required and unique, feature → universe references, error paths | `config.validate`, `universePath` | Unchanged |
| `Spec` | `internal/engine/features` | `internal/protocol/feature`; `cmd` imports no engine package |
| A subscription's required fields and derived windows | `config.validate` | `proto.Subscription.Validate`, which also rejects an unknown timeframe and names the subscription in a derived window's error; duplicates stay in config, which reports none for an invalid entry |
| Protocol's description and design rule | `docs/Architecture.md` | The rule in § Decisions |

Its universe rows are superseded by the next plan, its subscription row by sources stage 2.

Executed: [`docs/plans/config-instances.md`](../plans/config-instances.md), 2026-11-18.

| Piece | Was | Now |
|---|---|---|
| Subscriptions in the file | Decoded into `proto.Subscription`, then `Validate`d by config | Decoded into `config.SubscriptionConfig`, built by the composition root with `proto.NewSubscription`, which finds duplicates |
| Universe rules, their shape check, `Resolve`, `UniversePairs` | `internal/protocol/universe.go`, checked by `Load`, resolved by `addUniverse` | The `rules` universe type in `internal/domains/universe`, registered in `reg.Universes`, built by `addUniverse` over `_streams` |
| The resolved set | `ResolvedUniverse{Streams, Pairs}`, its order kept by `Resolve` | `Universe{Streams, Index, Pairs}`, holding the stream table, filled in canonical form by its universe type, checked by `Validate` in `addUniverse`; `Expand` rejects a universe over another table |

Its subscription row is superseded by sources stage 2.

Executed: [`docs/plans/sources/stage-2-identity.md`](../plans/sources/stage-2-identity.md),
2026-12-23 ([[sources]]).

| Piece | Was | Now |
|---|---|---|
| A direct stream's identity | `Subscription{Symbol, Timeframe, Provider, Derive}`, built by `NewSubscription`, carried by `Stream.Sub`, `MarketData`, the exporter's `Row` and provider `Init`; a synthetic one per derived stream | `Stream`'s own `Symbol`, `Timeframe` and `Provider`, with `ID()`; `Row.Stream`; `MarketData{Candle, ReceivedAt}` names no stream |
| A data entry's checks | `Subscription.Validate`, per stream | `Load`, once per entry |
| The stream table's input | Subscriptions, each with its `Derive` | The direct streams, and each data entry's `derive` by name |
| What a provider serves | Its subscription, at `Init` | `Asset{Symbol, Timeframe}`, at `Open`; `MonitorSubscription.Asset` |
| `subscription.go` | `Timeframe`, `TimeframeDerivationSet`, `Subscription`, `DerivedProviderPrefix` | `timeframe.go`; `DerivedProviderPrefix` in `stream.go` |

Executed: [`docs/plans/sources/stage-3-assets.md`](../plans/sources/stage-3-assets.md) and
[`stage-3b-asset-index.md`](../plans/sources/stage-3b-asset-index.md), 2026-12-24 ([[sources]]).

| Piece | Was | Now |
|---|---|---|
| What a provider can serve | Unknown until `Open` | `ProviderAssetIndex.List() ([]Asset, error)`, called by the composition root; a data entry's streams are those its filters match |
| Whether an exporter can write | Found by `Init`, at the run's start | `Exporter.Check() error`, asked by the composition root when it builds one |

## Open Questions

- **`RiskManager.Init`'s market data names no stream.** It reads `<-chan MarketData`, which carries
  only a candle and its receive time since sources stage 2. Nothing implements it; its contract
  waits for the risk layer.

## WIP

- Implemented — `docs/plans/protocol-types.md`, steps 1 to 3.
- Implemented — [`docs/plans/config-instances.md`](../plans/config-instances.md), steps 1 to 3.
- Implemented — [`docs/plans/sources/stage-2-identity.md`](../plans/sources/stage-2-identity.md),
  steps 1 to 3. Pending: `RiskManager`'s contract (Open Questions).
- Implemented — [`docs/plans/sources/stage-3-assets.md`](../plans/sources/stage-3-assets.md) and
  [`stage-3b-asset-index.md`](../plans/sources/stage-3b-asset-index.md).

## Resources

- `internal/protocol/universe.go`, `internal/protocol/stream.go`, `internal/protocol/timeframe.go`,
  `internal/protocol/provider.go`, `internal/protocol/exporter.go`, `internal/protocol/feature/view.go`,
  `internal/domains/universe/rules.go`, `internal/config/config.go`, `cmd/instantiate.go`
- `docs/Architecture.md` § Design Rules, `docs/Protocol.md`
- Related: [[features]] (§ Feature layer, § Universes), [[config]], [[engine]] (composition root),
  [[strategy-layer]], [[sources]]
