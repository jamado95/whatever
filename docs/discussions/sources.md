# Sources

## Topic

How a config declares the data a run reads, and the streams each consumer runs on. Three blocks do
it today, `providers`, `subscriptions` and `universes`, and a large config repeats itself across all
three.

Objective of this discussion: one declaration for data, one selection language for consumers,
fewer types in code, and validation that checks a setup is ready to operate.

Opened 2026-12-21 from a review of `configs/all_features_1h.json` at commit `4e2c672`.

## Current Understanding

### Config

Stage 1 replaced `providers` and `subscriptions` with `data`; the table records the starting point.

| Block | Holds | In `all_features_1h.json` |
|---|---|---|
| `providers` | One provider instance per entry, by `name` (default `type`), with its options | 50 `binance_csv` entries, each differing only in a `file` built from symbol and timeframe |
| `subscriptions` | `{symbol, timeframe, provider, derive}`, one per direct stream | 50 entries, one per provider |
| `universes` | Named `rules` components resolved over the stream table; features bind to them by name | `binance_usdt`, selecting every stream and unused; `usdt_vs_btcusdt`, each stream paired with BTCUSDT |

Each subscription needs its own provider instance, since `data.New` rejects a shared one: the
provider block as a template built once per subscription ([[multi-subscription]] §3) was never
implemented. Stream IDs embed the provider name (`BTCUSDT:1h:btcusdt_1h`), so every reference
carries it.

### Code

Stage 2 gave `Stream` its own identity and providers `Open` and `Close`; the list records the
starting point.

- `proto.Subscription{Symbol, Timeframe, Provider, Derive}` is a direct stream's identity, carried by
  `Stream.Sub`, `MarketData`, the exporter's `Row`, provider `Init` and the data layer's provider
  map. A derived stream carries a synthetic subscription whose `Provider` is `derived_<source ID>`.
- Universes are components: `config.UniverseConfig`, `reg.Universes` and the `rules` type in
  `internal/domains/universe`, built by `addUniverse` and injected as `_universes` into the engine
  and `_universe` into feature factories. `Expand` places each spec on its universe by name. The
  manifest describes them under `engine.universes`, which the UI's manifest parser reads.
- The feature engine places features at `[2]int` coordinates, a stream being `{i, -1}`, and reads
  pairs through `feature.PairTable`: each stream's pairs, with the other end and the pair's ring
  entry.
- `proto.DataProvider` is a lifecycle, `Init(sub)`, `Streams()` (its data and error channels),
  `Start` and `Close`, beside `ID` and `Subscription`. Nothing reports what a provider can serve.
- `--validate-only` (`make validate`) builds every component and exits before the run, with no I/O:
  factories are inert (`docs/Architecture.md` § Design Rules). A provider's data is first checked at
  `Init`, when the run starts.

## Decisions

Agreed 2026-12-21 to 2026-12-23.

- **A `data` block replaces `providers` and `subscriptions`.** A data entry is a `name`, a provider
  block, `symbol` and `timeframe` filters, and `derive`, a map keyed by the entry's direct timeframes
  whose windows every symbol derives. A config may hold several entries.
- **A data entry's `name` is required and unique, and names its streams**: a direct stream's ID is
  `symbol:timeframe:name` (`BTCUSDT:1h:binance`). The rules' `provider` filter becomes `data`,
  matching names with globs.
- **Derived stream IDs are kept**: `symbol:timeframe:derived_<source ID>`
  (`BTCUSDT:1h:derived_BTCUSDT:5m:binance`). Data entry names stay barred from the `derived_` prefix.
- **The `provider` naming stays outside the config block.** The manifest stream's `provider` field
  and `Streams.Provider(i)` hold the data entry's name.
- **Each provider declares its assets** through `Assets() ([]Asset, error)`: the `{Symbol,
  Timeframe}` pairs it can serve. It sits outside the lifecycle: called on an instance built from
  its entry's provider options, before any stream exists, and free to do I/O, such as listing files
  or querying the venue. Every provider type implements it; the composition root asks once per data
  entry.
- **A data entry's direct streams are its provider's assets that its filters match.** `symbol` and
  `timeframe` are pattern lists, globs as in the rules' filters; a pattern without wildcards matches
  itself. A pattern matching no asset is an error. The filters are resolved in `internal/config`, a
  pure function over the assets. A run's manifest records the streams they resolved to, in
  `engine.streams`.
- **One provider instance per direct stream**, built from its entry's provider options as written.
  Templates are a provider's own: `binance_csv` fills `{symbol}` and `{timeframe}` in its `file`
  from the asset `Open` receives. Factories stay inert; `Assets()` and `Open` do the I/O.
- **The composition root rejects a provider declared twice**: two direct streams of equal provider
  type, options, symbol and timeframe, naming both entries. Unique names keep stream IDs from
  repeating across entries; derived IDs embed their source stream's ID.
- **`Stream` holds its own identity; `proto.Subscription` becomes `proto.Asset{Symbol, Timeframe}`**,
  without `Provider` and `Derive`. Derived streams are table entries built from each data entry's
  `derive`, with no synthetic asset: `proto.NewStreams` takes the direct streams and each entry's
  `derive` by name, applied to every direct stream of the entry at its timeframe.
- **A provider's lifecycle is `Open` and `Close`.** `Open(a Asset) (<-chan MarketData, <-chan
  error, error)` returns its channels and starts producing, replacing `Init`, `Streams()` and
  `Start`. Its lane calls it when the data layer starts, so the data layer owns the whole
  lifecycle: the engine opens no provider, and `data.New` stays free of I/O. An `Open` failure is a
  start failure and closes the layer. `MarketData` carries no identity, since each channel belongs
  to one stream. `DataProvider` is `ID`, `Assets()`, `Open` and `Close`.
- **Validation checks the whole setup is ready to operate, I/O included.** The composition root
  drives the I/O, on disk and over the network; factories stay inert. Building the stream table
  asks every provider for its assets, so `--validate-only` and every run go through it, and a run
  starts only once its setup passes. Errors are collected, as building's are.
- **Each consumer entry carries its own `rules`; named universes are removed.** Features now,
  strategies later. The rules language is kept: filters, `references`, `pairs`. Without rules a
  single-stream feature runs on every stream; a pair feature needs rules that pair. A selection used
  by several entries is written in each, accepted for now.
- **Rules are parsed and resolved in `internal/config`**: an entry's rules resolve over the stream
  table, a pure function, into stream and pair indices, which the composition root hands the
  feature engine. `internal/domains/universe` and `reg.Universes` go.
- **Pairs stay index-based**, read through `feature.PairTable`.

## Solution

Plan: [`docs/plans/sources/main.md`](../plans/sources/main.md). Executed:

- [`stage-1-data.md`](../plans/sources/stage-1-data.md) — the `data` block in place of `providers`
  and `subscriptions`, one provider instance per stream, `binance_csv`'s file template, the rules'
  `data` filter. Executed 2026-12-22.
- [`stage-2-identity.md`](../plans/sources/stage-2-identity.md) — `Stream` holding its identity,
  `proto.Asset`, `NewStreams` from the direct streams and each entry's `derive`; `DataProvider` as
  `ID`, `Open` and `Close`, each lane opening its provider, providers by direct stream index.
  Executed 2026-12-23.

Shapes for the stages to come:

```json
"data": [{
  "name": "binance",
  "provider": { "type": "binance_csv", "file": "./data/binance/{symbol}/{symbol}-{timeframe}-2026-01.csv" },
  "symbol": ["*USDT"],
  "timeframe": ["1h"]
}],
"features": [
  { "type": "rsi", "variants": [{ "period": 14 }] },
  { "type": "corr", "rules": [{ "references": ["BTCUSDT:1h:binance"] }], "variants": [{ "period": 100 }] }
]
```

`*USDT` matches the symbols whose files the template matches: under `data/binance` today, exactly
the 50 of `all_features_1h.json`, each with a `1h-2026-01` file. A feature on one data entry only
takes `{ "data": ["binance"] }` as its rule.

Built from a config:

```
data entry ──factory, inert──▶ provider ──Assets()──▶ assets, {symbol, timeframe} each
assets ──the entry's symbol and timeframe filters, in config──▶ direct streams ──▶ stream table (+ derived) ──each consumer's rules, in config──▶ stream and pair indices
direct stream ──factory, inert──▶ provider instance ──Open, by its lane at run──▶ data and error channels
```

- One selection language twice over: a data entry's filters select streams from its provider's
  assets, a consumer's rules select from the stream table. Both live in `internal/config`, which
  imports only protocol, so `cmd` still reaches the core only through protocol and the registry.
- The nested `provider` object keeps the entry's keys and the provider's apart, each read strictly
  by one reader, as `engine.options` does ([[config]]).
- Assets per provider type: `binance_csv`, the files its template matches with `{symbol}` and
  `{timeframe}` as wildcards, each pair read from its path; `binance_historical`, the venue's symbol
  list, one query, at each timeframe it serves.
- `binance_csv` reads each pair from a path, so its template names `{symbol}` and `{timeframe}`: a
  template without them declares no assets, and every pattern of its entry matches nothing.
- Other provider types template their options their own way, or not at all; the composition root
  passes options as written.

## Open Questions

- **Multiplexing.** One provider instance per direct stream now; one per data entry for a venue that
  multiplexes symbols on one socket, `Open` taking several assets and returning a channel pair each
  ([[data-layer]]).
- **The selection's type.** `proto.Universe` renamed `proto.Selection`, carried on `feature.Spec`
  in place of the universe name.
- **Filters:**
  - `exclude` patterns. `*USDT` matches stablecoin pairs (`USDCUSDT`, `FDUSDUSDT`, `USD1USDT`,
    `RLUSDUSDT`) and tokenized stocks (`INTCBUSDT`, `MUBUSDT`, `SOXLBUSDT`, …); neither data entries
    nor rules negate.
  - A symbol its provider declares at some of its entry's timeframes but not all: filtering leaves
    it without a stream at the others. Silently, reported, or an error when its pattern has no
    wildcards.
- **Validation:**
  - The flag: `--validate-only` today, or `--validate`.
  - What else it checks: the exporter's output directory now, writable, checked without creating
    it; executor credentials and venue connectivity once they exist.
  - `--describe`: the full check, or only the assets the stream table needs.

## WIP

- Design agreed 2026-12-21 to 2026-12-22. Main plan locked 2026-12-22, tiered:
  [`docs/plans/sources/main.md`](../plans/sources/main.md). Stage 1,
  [`stage-1-data.md`](../plans/sources/stage-1-data.md), implemented 2026-12-22. Stage 2,
  [`stage-2-identity.md`](../plans/sources/stage-2-identity.md), implemented 2026-12-23: iteration 1
  done. Next: the stage-3 doc (assets and filtered streams).
- Later stages still update: [[config]] (§ Dry run, universes as components), [[features]]
  (§ Universes, § Feature layer), [[protocol]] (`Universe`), [[data-layer]] § Contract
  (`Assets()`), [[multi-subscription]] §3 (the validation split), [[ui]] (the Config view's
  universes), `docs/Architecture.md` (§ Design Rules: the dry run; `internal/domains/universe` and
  the registry's `Universes`), `configs/README.md` (the mistake validation misses today),
  `docs/Commands.md` (validation), and the UI's manifest parser (`ui/src/parsers/manifest.ts`,
  `ui/src/model/manifest.ts`), which reads `engine.universes`.

## Resources

- `internal/config/config.go`, `cmd/instantiate.go`, `cmd/wire.go`
- `internal/protocol/timeframe.go`, `stream.go`, `universe.go`, `provider.go`, `exporter.go`,
  `manifest.go`, `monitor.go`
- `internal/domains/universe/rules.go`, `internal/engine/features/expand.go`, `graph.go`,
  `internal/protocol/feature/view.go` (`PairTable`)
- `internal/domains/provider/`, `internal/registry/`
- `configs/all_features_1h.json`, `configs/data_logger.json`, `configs/README.md`
- Related: [[config]], [[features]], [[protocol]], [[data-layer]], [[data-layer-v2]],
  [[multi-subscription]], [[ui]]
