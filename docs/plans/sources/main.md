# Sources — main plan

## Context

[sources.md](../../discussions/sources.md) replaces the config's `providers`, `subscriptions` and
`universes` with `data` entries and per-consumer `rules`, and cuts the types behind them. Today
`configs/all_features_1h.json` spends 100 lines on one-to-one providers and subscriptions, stream
IDs carry generated provider names, `proto.Subscription` doubles as stream identity with a
synthetic one per derived stream, a provider's lifecycle spreads over `Init`, `Streams()` and
`Start`, and validation never touches the data a run reads.

Iteration 1 brings in the `data` block and cuts stream identity and the provider lifecycle to their
final shape. Iteration 2 has providers declare their assets and builds each data entry's streams by
filtering them, globs included. Iteration 3 replaces named universes with rules on each feature
entry.

This is the **main** doc of a tiered plan: it fixes the iterations and their stages. Each stage's
fine-grained plan is its own doc, approved before that stage is implemented. Do not implement from
this doc.

## Decisions carried in

From [sources.md](../../discussions/sources.md) § Decisions:

- **A `data` block replaces `providers` and `subscriptions`**: each entry a required, unique `name`,
  a provider block, `symbol` and `timeframe` filters, `derive`; several entries per config. A
  direct stream's ID is `symbol:timeframe:name`. The rules' `provider` filter becomes `data`.
- **Provider types declare their assets** through a `ProviderAssetIndex`, `List() ([]Asset, error)`,
  registered with the provider, free to do I/O, built once per data entry.
- **A data entry's direct streams are its provider's assets its filters match**: symbol globs and
  exact timeframes, as in the rules. A symbol pattern matching no asset at any of the entry's
  timeframes is an error, at some of them a warning. Resolved in `internal/config`.
- **One provider instance per direct stream**, built from its entry's provider options as written.
  Templates are the provider's own: `binance_csv` fills `{symbol}` and `{timeframe}` in `file`.
- **A provider declared twice is an error**: equal provider type, options, symbol and timeframe.
- **`Stream` holds its own identity; `proto.Subscription` becomes `proto.Asset{Symbol,
  Timeframe}`.** Derived streams carry no synthetic asset.
- **`DataProvider` is `ID`, `Open` and `Close`.** `Open(a Asset) (<-chan MarketData,
  <-chan error, error)` replaces `Init`, `Streams()` and `Start`; the lane calls it, so the data
  layer owns the lifecycle. `MarketData` carries no identity.
- **Validation checks the setup is ready to operate, I/O included**, in the composition root:
  building the stream table lists every data entry's assets, and building an exporter asks it
  whether it can write, so `--validate-only`, `--describe` and every run go through both.
- **Each consumer entry carries its own `rules`; named universes are removed.** Rules are parsed and
  resolved in `internal/config` into stream and pair indices; pairs are read through
  `feature.PairTable`.

## Decisions taken by this plan

- **Protocol changes, planned here** (`docs/Architecture.md`: protocol changes only when planned):
  `Subscription` to `Asset`, `Stream` and `NewStreams`, `DataProvider`, `MarketData`, the exporter's
  `Row` and `MonitorSubscription`'s field (stage 2); `DataProvider.Assets()` and `Exporter.Check()`
  (stage 3); `ProviderAssetIndex` in place of `DataProvider.Assets()` (stage 3b); `Universe` and
  `feature.Spec` (stage 4); the manifest's stream and universe descriptions where those stages change
  what they describe.
- **Hard cut.** Each removed block becomes an unknown field under strict decoding, as `strategies`
  and `ticker` did; no compatibility layer. `configs/*.json`, `cmd/testdata/describe.json` and
  `configs/README.md` move in the stage that changes their shape.
- **Stage 1 leaves protocol untouched.** Until stage 3 a data entry's `symbol` and `timeframe` are
  expanded as their product into today's `proto.Subscription`, the entry's name in `Provider`, so
  stream IDs take their final form, `symbol:timeframe:name`, before stage 2 cuts the type. For
  lists without wildcards whose data all exists, the product and stage 3's filter build the same
  streams.
- **Patterns with wildcards are rejected until stage 3**, naming it in the error, so no stage
  accepts a config it cannot run.
- **The JSONL row shape does not change.** Stream IDs change value in stage 1; fields stay.
- **Tests.**
  - Unit tests per package; each stage leaves `make check` clean, and `make validate` and `make run`
    working on both checked-in configs.
  - The golden manifest is rewritten deliberately where a stage changes it
    (`go test ./cmd -run TestDescribe -update`), its diff reviewed.
  - From stage 3, `cmd` tests list fixture CSVs under `cmd/testdata`.

## Structure

Tiered; this doc locked 2026-12-22. Stage docs live beside this one, produced iteratively:

- [`stage-1-data.md`](stage-1-data.md) — *implemented 2026-12-22.*
- [`stage-2-identity.md`](stage-2-identity.md) — *implemented 2026-12-23.*
- [`stage-3-assets.md`](stage-3-assets.md) — *implemented 2026-12-24.*
- [`stage-3b-asset-index.md`](stage-3b-asset-index.md) — *implemented 2026-12-24.*
- [`stage-4-rules.md`](stage-4-rules.md) — *implemented 2026-12-27.*

Ordering: each stage on the one before. Stage 4 needs only stage 1's `data` filter, but shares
`data_logger.go`, the manifest and stage 3's pattern matching, so it runs last.

Target:

```
config: data[] ─┐                                 features[] (rules each)
                ▼                                           │
cmd:  asset index per data entry ─List()─▶ assets           │
      assets ─the entry's filters, in config─▶ direct streams ─▶ proto.Streams (+ derived)
      provider instance per direct stream (inert)                          │
                                         rules per entry, in config ─▶ streams or pairs ─▶ feature.Spec.At
engine: data.New(streams, providers by stream index) ─▶ lane: Open(asset) ─▶ data, errs ─▶ normalise ─▶ align
```

## Iteration 1 — data entries and stream identity

**Goal.** Configs declare data entries; stream identity and the provider lifecycle take their final
shape.

### Stage 1 — the `data` block ✅ implemented

- **Goal:** `data` replaces `providers` and `subscriptions`; protocol unchanged.
- **Touches:**
  - `internal/config/config.go`: `DataConfig` (`name`, `provider` with its `type` and options,
    `symbol`, `timeframe`, `derive`) in place of `Providers` and `Subscriptions`; names required,
    unique and not `derived_`-prefixed; lists non-empty; a wildcard is an error until stage 3.
  - `cmd/instantiate.go`, `cmd/wire.go`: each entry expanded into subscriptions, `Provider` its
    name; one provider instance per subscription from the entry's options as written; a provider
    declared twice is an error naming both entries; the sub → provider resolution goes.
  - `internal/domains/provider/binance_csv.go`: `file` as a template, filled from the subscription
    at `Init`.
  - `internal/domains/universe/rules.go`: `provider` filter renamed `data`.
  - `configs/data_logger.json`, `configs/all_features_1h.json`, `cmd/testdata/describe.json`, the
    golden manifest, `configs/README.md` (§ Providers and § Subscriptions become § Data).
- **Boundary:** `proto.Subscription`, `DataProvider` and the data layer unchanged.
- **Acceptance:**
  - both configs run with stream IDs `symbol:timeframe:name`; rows otherwise as before;
  - path-named errors for a missing or duplicate name, a `derived_` name, an empty list, a wildcard,
    a provider declared twice;
  - `providers` and `subscriptions` are unknown fields;
  - `make check` clean.

### Stage 2 — stream identity and the provider lifecycle ✅ implemented

- **Goal:** `Stream` holds identity; `DataProvider` is `ID`, `Open`, `Close`; the data layer owns
  providers.
- **Touches:**
  - `internal/protocol`: `Subscription` becomes `Asset{Symbol, Timeframe}`; `Stream` with its
    symbol, timeframe and data entry name, `ID()`; `NewStreams` from the expanded direct streams and
    their windows, derived streams without a synthetic asset; `DataProvider` without
    `Subscription()`, `Init`, `Streams()`, `Start`, with `Open`; `MarketData{Candle, ReceivedAt}`;
    the exporter's `Row` naming its stream; `MonitorSubscription`'s field.
  - `internal/domains/provider`: `baseProvider` without its `sub`; `Open` in both providers.
  - `internal/engine/data`: providers by direct stream index; the lane calls `Open` in `run`;
    errors named by stream ID; the one-instance-per-stream check kept.
  - `internal/engine/data_logger.go`: no provider `Init` loop; `_providers` by stream index;
    `Describe`.
  - `cmd`: building `Stream`s and providers by index; `internal/logger`; `datatest`; tests.
- **Boundary:** no assets yet; streams still the product of each entry's lists.
- **Acceptance:**
  - stream IDs and rows unchanged from stage 1;
  - an `Open` failure closes the layer and names its stream; lanes open in stream order;
  - the data layer's tests and the reference tests pass; benchmarks of readiness and aggregation
    no slower, recorded in the stage doc;
  - `make check` clean.

### Iteration 1 — done when ✅ met (stage 2)

- Stages 1 and 2 accepted; both configs run on data entries.
- `docs/Architecture.md` (protocol, the data layer's API), `configs/README.md` and the discussion
  docs below describe data entries, `Stream` identity and `Open`/`Close`.

## Iteration 2 — assets

### Stage 3 — assets and filtered streams ✅ implemented

- **Goal:** providers declare their assets; each data entry's direct streams are the assets its
  filters match, globs included; building does the I/O, on `--validate-only` and every run.
- **Touches:**
  - `internal/protocol`: `DataProvider.Assets() ([]Asset, error)`; `Exporter.Check() error`.
  - `binance_csv`: the files its template matches, `{symbol}` and `{timeframe}` as wildcards, each
    pair read from its path; a template must name both. `binance_historical`: an error, its assets out
    of scope below.
  - `internal/config`: symbol globs accepted; the filter, a pure function from assets and an entry's
    lists to its direct streams, a pattern matching nothing an error, or a warning at only some
    timeframes; the glob check, shared with the rules.
  - `cmd`: one instance per data entry asked for its assets; the product replaced by the filter;
    errors collected, path-named from the entry; the exporter asked for its check.
  - `jsonl`: its output directory checked writable without creating it.
  - `cmd/testdata`: fixture CSVs for the describe test. `configs/all_features_1h.json`: `*USDT`.
  - `docs/Architecture.md` § Design Rules: building does I/O in the composition root; factories stay
    inert. `docs/Commands.md` § Config validation; `configs/README.md` (§ Data's filters, § Common
    errors: the two mistakes that pass validation today fail it).
- **Acceptance:**
  - `all_features_1h.json` with `*USDT` builds the same 50 streams as its explicit list; both
    configs build the streams they built in stage 2;
  - a pattern matching nothing, as for a missing CSV, a template without placeholders and an
    unwritable output directory each fail `--validate-only` and a run before anything starts, every
    error reported in one pass;
  - a pattern matching at some of its entry's timeframes warns and runs on the streams it has;
  - overlapping patterns collapse; the manifest lists the resolved streams;
  - assets over fixture directories;
  - `make check` clean.

### Stage 3b — provider asset indices ✅ implemented

- **Goal:** a `ProviderAssetIndex` lists a data entry's assets, so no provider is built only to be
  asked; every provider type has one.
- **Touches:**
  - `internal/protocol`: `ProviderAssetIndex`; `DataProvider` without `Assets`.
  - `internal/registry`: `Providers` registers a provider's factory with its index's, both required.
  - `internal/domains/provider`: both indices. `cmd/instantiate.go`: `addData`.
- **Boundary:** streams, manifests, rows and error messages unchanged.
- **Acceptance:**
  - both configs give the manifests they gave in stage 3;
  - registering a provider without its index panics;
  - `make check` clean.

## Iteration 3 — rules on consumers

### Stage 4 — rules on feature entries ✅ implemented

- **Goal:** each feature entry carries `rules`; named universes are removed.
- **Touches:**
  - `internal/config`: `FeatureConfig.Rules` in place of `Universe`; the rules, their shape checks
    and their evaluation over the stream table, `FeatureConfig.Select`, from
    `internal/domains/universe`, which goes; `Universes`, `UniverseConfig` and the universe checks go.
  - `internal/registry`: `Universes` goes.
  - `internal/protocol`: `Universe` goes, and nothing replaces it; `feature.Spec` carries where it
    runs, `At`; the manifest without `engine.universes` and a feature's `universe`, its version still 1.
  - `cmd/instantiate.go`: each entry's rules evaluated through `internal/config`, their streams or pairs
    on its specs, its pairs injected into its factories (`corr`'s bar-length check); feature errors
    naming their entry; `addUniverse`, `withUniverse`, `_universes` go.
  - `internal/engine/features/expand.go`: placement from each spec's `At`; the universe map
    and its errors go. `internal/engine/data_logger.go`: no `_universes`; `Describe`.
  - `configs/data_logger.json` (`same_bar` as `corr`'s rules), `configs/all_features_1h.json`,
    `cmd/testdata/describe.json`, the golden manifest, `configs/README.md` (§ Universes becomes
    § Rules).
- **Boundary:** `ui/` unchanged; its manifest parser requires the removed fields, and is adapted apart
  from this plan.
- **Acceptance:**
  - both configs place every feature where they did, the manifest's `engine.features` unchanged
    but for the removed `universe`;
  - a pair feature without pairing rules, a reference no stream has and a rule matching nothing are
    errors path-named from the feature entry;
  - `universes` is an unknown field;
  - `make check` clean.

### Iteration 3 — done when ✅ met (stage 4)

- Stage 4 accepted; no named universe remains in code, configs or docs, past plans and decisions
  excepted.

## Targeted discussion-doc updates (as stages land)

- [sources.md](../../discussions/sources.md): Solution references each stage doc; Open Questions
  closed as stages decide them; WIP per stage.
- [README.md](../../discussions/README.md): the sources row's state.
- [config.md](../../discussions/config.md): the blocks (1); § Dry run and the I/O decisions, the
  filters (3); universes as components, rules in config (4).
- [multi-subscription.md](../../discussions/multi-subscription.md) §3: the config scope and the
  provider template (1); the validation split (3).
- [protocol.md](../../discussions/protocol.md): `Asset` and `Stream` (2); `Universe` (4).
- [data-layer.md](../../discussions/data-layer.md) § Contract: `Open`/`Close` (2); assets (3, 3b).
- [data-layer-v2.md](../../discussions/data-layer-v2.md): § Subscriptions and the grid (1, 2); the
  lifecycle (2).
- [features.md](../../discussions/features.md): § Universes and § Feature layer (4).
- [ui.md](../../discussions/ui.md): the manifest, and what the UI has to adapt (4).
- `docs/Architecture.md`: protocol (2, 4); the data layer's API (2); § Design Rules (3);
  `internal/domains/universe` and the registry (4).
- `docs/Commands.md`: § Config validation (3, 4).
- `configs/README.md`: every stage.

## Out of scope

- `binance_historical`'s assets, from its API; until then no data entry can use it.
- One provider instance per data entry, multiplexing its streams.
- Reusing one rule set across consumer entries.
- Rules on strategies, which have no contract yet.
- `ui/`: its manifest parser and Config view, which expect universes.
- New provider types.

## Open items to resolve within stages

- ~~`derive`'s shape: a map keyed by direct timeframe, or a list per entry (stage 1).~~ A map keyed
  by direct timeframe (stage 1).
- Derived stream IDs: kept, `symbol:timeframe:derived_<source ID>` (stage 2).
- The manifest stream's `provider` field: kept, holding its data entry's name (stage 2).
- The flag: `--validate-only`, kept; `--describe` makes the same checks (stage 3).
- A symbol declared at only some of its entry's timeframes: a warning when its pattern matches nothing
  there (stage 3).
- `exclude` patterns: left open in [sources.md](../../discussions/sources.md).
