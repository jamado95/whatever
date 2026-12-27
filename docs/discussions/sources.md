# Sources

## Topic

How a config declares the data a run reads, and the streams each consumer runs on. Three blocks did
it when this discussion opened, `providers`, `subscriptions` and `universes`, and a large config
repeated itself across all three.

Objective of this discussion: one declaration for data, one selection language for consumers,
fewer types in code, and validation that checks a setup is ready to operate.

Opened 2026-12-21 from a review of `configs/all_features_1h.json` at commit `4e2c672`.

## Current Understanding

### Config

Stage 1 replaced `providers` and `subscriptions` with `data`, and stage 4 `universes` with `rules` on
each feature entry; the table records the starting point.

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

Stage 2 gave `Stream` its own identity and providers `Open` and `Close`; stages 3 and 3b gave each
provider type an index of its assets, and stage 3 moved the checks of the data and the export directory
into the build. Stage 4 removed universes: the composition root evaluates each feature entry's rules,
and the engine knows streams and features only. The list records the starting point.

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

Agreed 2026-12-21 to 2026-12-24.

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
- **Each provider type declares its assets** through a `ProviderAssetIndex`, whose `List() ([]Asset,
  error)` returns the `{Symbol, Timeframe}` pairs it can serve. It is a type of its own, beside the
  provider: the composition root builds one per data entry from the entry's provider options, before any
  stream or provider exists. `List` is free to do I/O: a CSV provider's lists its files, an API
  provider's will query its API. Only `binance_csv`'s lists them so far; `binance_historical`'s is an
  error, so no data entry can use it.
- **A provider type registers its provider's factory and its index's in one call**, both required:
  `reg.Providers.Register` panics without either. `Create` and `CreateAssetIndex` each build one without
  the other.
- **A data entry's direct streams are its provider's assets that its filters match.** `symbol` is a
  list of globs, `timeframe` one of exact timeframes, as in the rules' filters. A symbol pattern
  matching nothing at any of the entry's timeframes is an error; at only some of them, a warning, and
  the run goes on without those streams. The filters are resolved in `internal/config`, a pure
  function over the assets (`DataConfig.Directs`). A run's manifest records the streams they resolved
  to, in `engine.streams`.
- **An error in a data entry holds back the stream table**, and so what the features' rules select, and
  the engine: a table missing its streams would make the rules naming or matching them errors too.
- **One provider instance per direct stream**, built from its entry's provider options as written.
  Templates are a provider's own: `binance_csv` fills `{symbol}` and `{timeframe}` in its `file`
  from the asset `Open` receives. Factories stay inert; the index's `List` and the provider's `Open` do
  the I/O.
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
  to one stream. `DataProvider` is `ID`, `Open` and `Close`.
- **Validation checks the whole setup is ready to operate, I/O included.** The composition root
  drives the I/O, on disk and over the network; factories stay inert. Building the stream table
  lists every data entry's assets, so `--validate-only`, `--describe` and every run go through it,
  and a run starts only once its setup passes. Errors are collected, as building's are.
- **An exporter checks its own destination**, `Exporter.Check() error`, called by the composition root
  when it builds one: `output_dir` is the `jsonl` exporter's option, which nothing else reads. It passes
  when the directory, or its nearest existing parent, is writable, and creates nothing.
- **Each consumer entry carries its own `rules`; named universes are removed.** Features now,
  strategies later. The rules language is kept: filters, `references`, `pairs`. Without rules a
  single-stream feature runs on every stream; a pair feature needs rules that pair. A selection used
  by several entries is written in each, accepted for now.
- **Rules are parsed and evaluated in `internal/config`**: `FeatureConfig.Select`, a pure function over
  the stream table, gives the streams an entry's rules select and the pairs they make, as indices. No
  type replaces the universe: the two lists live in the composition root only.
- **A feature spec says where it runs**: `feature.Spec.At`, the coordinates of its streams, or of its
  pairs for a pair feature. `Expand` places each spec there and knows no rule.
- **A rule that matches nothing is an error**: a `symbol` or `data` value matching no stream, a name no
  stream has, or filters that together match none. A pair feature whose entry makes no pair is one too.
  A `timeframe` or `kind` matching nothing beside one that does is not reported.
- **Every bad rule is reported in one pass, by path** (`features[7] (corr).rules[0]`): decoding and shape
  by `Load`, what a rule selects by the build. A disabled entry's rules are not read.
- **A feature factory gets the stream table and its entry's pairs**, `_streams` and `_pairs`, which
  `corr` checks for one bar length.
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
- [`stage-3-assets.md`](../plans/sources/stage-3-assets.md) — `binance_csv`'s assets; each data
  entry's streams from its provider's assets, symbol globs included; `Exporter.Check()`; both on every
  run and dry run. Executed 2026-12-24.
- [`stage-3b-asset-index.md`](../plans/sources/stage-3b-asset-index.md) — assets listed by a
  `ProviderAssetIndex` registered with each provider type, and no longer by the provider. Executed
  2026-12-24.
- [`stage-4-rules.md`](../plans/sources/stage-4-rules.md) — `rules` on each feature entry, evaluated by
  the composition root into its specs' `At`; universes removed from config, protocol, the registry, the
  engine and the manifest; feature errors naming their entry. Executed 2026-12-27.

A data entry, and features with their `rules`:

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
data entry ──factory, inert──▶ provider asset index ──List()──▶ assets, {symbol, timeframe} each
assets ──the entry's symbol and timeframe filters, in config──▶ direct streams ──▶ stream table (+ derived) ──each feature entry's rules, in config──▶ streams or pairs, on its specs
direct stream ──factory, inert──▶ provider instance ──Open, by its lane at run──▶ data and error channels
```

- One selection language twice over: a data entry's filters select streams from its provider's
  assets, a consumer's rules select from the stream table. Both live in `internal/config`, which
  imports only protocol, so `cmd` still reaches the core only through protocol and the registry.
- The nested `provider` object keeps the entry's keys and the provider's apart, each read strictly
  by one reader, as `engine.options` does ([[config]]).
- `binance_csv`'s assets are the files its template matches with `{symbol}` as a wildcard at each
  timeframe, each pair read from its path. So its template must name `{symbol}` and `{timeframe}`: one
  without them is an error when the index is built, and one matching no file an error naming it.
- Other provider types template their options their own way, or not at all; the composition root
  passes options as written.

## Open Questions

- **Multiplexing.** One provider instance per direct stream now; one per data entry for a venue that
  multiplexes symbols on one socket, `Open` taking several assets and returning a channel pair each
  ([[data-layer]]).
- **`binance_historical`'s assets**, from its API: the venue's symbol list, one query
  (`/exchangeInfo`), at each timeframe it serves. Whether delisted symbols count: `*USDT` matched 800
  symbols on 2026-12-23, 538 of them trading, and the API still served the delisted ones tried.
- **`exclude` patterns.** `*USDT` matches stablecoin pairs (`USDCUSDT`, `FDUSDUSDT`, `USD1USDT`,
  `RLUSDUSDT`) and tokenized stocks (`INTCBUSDT`, `MUBUSDT`, `SOXLBUSDT`, …); neither data entries
  nor rules negate.
- **What else validation checks**: executor credentials and venue connectivity, once they exist.

## WIP

- Design agreed 2026-12-21 to 2026-12-22. Main plan locked 2026-12-22, tiered:
  [`docs/plans/sources/main.md`](../plans/sources/main.md). Stage 1,
  [`stage-1-data.md`](../plans/sources/stage-1-data.md), implemented 2026-12-22. Stage 2,
  [`stage-2-identity.md`](../plans/sources/stage-2-identity.md), implemented 2026-12-23: iteration 1
  done. Stage 3, [`stage-3-assets.md`](../plans/sources/stage-3-assets.md), and stage 3b,
  [`stage-3b-asset-index.md`](../plans/sources/stage-3b-asset-index.md), implemented 2026-12-24:
  iteration 2 done, but for `binance_historical`'s assets. Stage 4,
  [`stage-4-rules.md`](../plans/sources/stage-4-rules.md), implemented 2026-12-27: iteration 3, the
  last, done.
- To adapt in the UI, apart from this plan: its manifest parser and its Config view, which expect
  universes ([[ui]] § Open Questions).

## Resources

- `internal/config/config.go`, `rules.go`, `cmd/instantiate.go`, `cmd/wire.go`
- `internal/protocol/timeframe.go`, `stream.go`, `provider.go`, `exporter.go`, `manifest.go`,
  `monitor.go`
- `internal/engine/features/expand.go`, `graph.go`, `internal/protocol/feature/feature.go` (`Spec`),
  `view.go` (`PairTable`)
- `internal/domains/provider/`, `internal/registry/`
- `configs/all_features_1h.json`, `configs/data_logger.json`, `configs/README.md`
- Related: [[config]], [[features]], [[protocol]], [[data-layer]], [[data-layer-v2]],
  [[multi-subscription]], [[ui]]
