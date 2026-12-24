# Stage 1 — the `data` block (sources, iteration 1)

## Context

[main.md](main.md) stage 1. A config declares its data in two blocks today: `providers`, one
instance per entry under a `name`, and `subscriptions`, one per direct stream, each naming its
provider. Every stream needs its own provider entry, and its ID embeds that entry's name
(`BTCUSDT:5m:btcusdt_5m`). This stage replaces both blocks with `data`, and leaves protocol
untouched. The composition root expands each data entry into today's `proto.Subscription`, with the
entry's name in `Provider`, and builds one provider instance per subscription. Stream IDs take their
final form, `symbol:timeframe:name`.

```
data[i] ──Load: shape checks──▶ config.DataConfig
        ──cmd: symbol × timeframe──▶ proto.NewSubscription(symbol, tf, name, derive[tf]) ──▶ proto.NewStreams
        ──cmd: per subscription──▶ reg.Providers.Create(type, options) ──▶ providers by subscription ──▶ _providers
binance_csv Init(sub) ──{symbol}, {timeframe} filled──▶ the file it reads
```

Closes the main plan's open item on `derive`'s shape.

## Decisions

- **`derive` is a map keyed by the entry's direct timeframes**, each value a list as today
  (`TimeframeDerivationSet`); every symbol of the entry derives the same windows. `data_logger.json`
  derives 1h from 5m and 1d from 1h, so a list per entry would split it into three entries, each with
  its own name in its stream IDs.
- **The entry**, in `internal/config`:

  ```json
  {
    "name": "binance",
    "provider": { "type": "binance_csv", "file": "./data/binance/{symbol}/{symbol}-{timeframe}-2024-01.csv" },
    "symbol": ["BTCUSDT", "ETHUSDT"],
    "timeframe": ["5m", "1h", "1d"],
    "derive": { "5m": ["1h"], "1h": ["1d"] }
  }
  ```

  ```go
  type DataConfig struct {
      Name      string                                           `json:"name"`
      Provider  ComponentConfig                                  `json:"provider"`
      Symbol    []string                                         `json:"symbol"`
      Timeframe []proto.Timeframe                                `json:"timeframe"`
      Derive    map[proto.Timeframe]proto.TimeframeDerivationSet `json:"derive"`
  }
  ```

- **`ComponentConfig` is the provider block**, with `type` as its only reserved key. `name` and
  `disabled` go with the `providers` block: inside `provider` they reach the factory, whose strict
  decoding rejects them. The missing-type check moves from `UnmarshalJSON` to `validate`, so it is
  path-named.
- **`Load` checks each entry**, collecting errors, path-named `data[i] (name)`:
  - at least one entry;
  - `name` required, unique, not starting with `derived_`;
  - `provider.type` required;
  - `symbol` and `timeframe` required and non-empty, with no empty or repeated value;
  - a symbol holding a glob metacharacter (`*`, `?`, `[`, `\`) is an error, `globs are not supported
    yet`, until stage 3;
  - each `derive` key is one of the entry's timeframes. An unknown timeframe fails here too: map keys
    decode without `Timeframe.UnmarshalJSON`. Each window must be coarser than its key and a multiple
    of it. That is `Subscription.Validate`'s rule, checked once per entry instead of once per stream.
- **The composition root builds each entry in config order.** Subscriptions come symbol by symbol,
  each across the timeframes, every one `proto.NewSubscription(symbol, tf, name, derive[tf])`. Then
  one provider per subscription, each built from a copy of the entry's options.
  - An unregistered type or a factory error is reported once per entry, `data[i] (name).provider:
    …`, and the entry gets no providers.
  - The engine is then not built, as for any unresolved dependency.
- **A provider declared twice is an error naming both entries.** That means two subscriptions from
  different entries with equal provider type, options and `{symbol, timeframe}`, for example
  `data[2] (b): BTCUSDT 1h is declared by data[0] (a) too`.
  - Options are compared by their JSON encoding, which sorts keys, so they compare as written:
    `./data/x` and `data/x` differ.
  - `Load` already rejects repeats within one entry.
- **`components.providers` is keyed by subscription**, `map[proto.Subscription]proto.DataProvider`.
  `wire` injects it as `_providers` unchanged. Its sub → provider resolution and the unresolved
  reference error go.
- **`binance_csv`'s `file` is a template.** `Init` fills `{symbol}` and `{timeframe}` from the
  subscription, and a file without placeholders is used as written. Its existence is still checked
  at `Init`.
- **The rules' `provider` filter becomes `data`**: globs over data entry names, with a derived stream
  matching its source's.
- **Removed:**
  - `Config.Providers`, `Config.Subscriptions` and `SubscriptionConfig`;
  - `ComponentConfig.Name` and `ComponentConfig.Disabled`;
  - `addProvider`;
  - the duplicate-subscription check, since unique names and `Load`'s repeat checks already keep
    stream IDs unique.

  Disabled providers have no replacement: one could only be disabled while nothing referenced it.

## Step 1 — `binance_csv`'s template

### Changes — `internal/domains/provider/binance_csv.go`

- `BinanceCSVConfig.File`'s comment: a path whose `{symbol}` and `{timeframe}` are filled from the
  subscription at `Init`.
- `BinanceCSVProvider` gains `path string`. `Init` sets it with
  `strings.NewReplacer("{symbol}", sub.Symbol, "{timeframe}", string(sub.Timeframe))`, then checks
  that it exists. `run` opens `path`, and errors name it.

### Tests — `internal/domains/provider/binance_csv_test.go`

- `TestInitFillsTemplate` uses a template over a temp dir holding `BTCUSDT-1h.csv` with one row.
  `Init` for BTCUSDT 1h, then `Start`, yields that row's candle.
- A file without placeholders is read as written.
- A missing filled file fails `Init`, and the error names the filled path.

### Acceptance

`go test ./internal/domains/provider` clean; `make validate` and `make run` unchanged.

## Step 2 — the rules' `data` filter

### Changes — `internal/domains/universe/rules.go`

`Rule.Provider` becomes `Rule.Data` (`json:"data"`), globs over data entry names. Its shape errors
are path-named `.data[i]`, and `matches` reads `st.Provider(i)` as before.

### Tests — `internal/domains/universe/rules_test.go`

The `provider` filter's cases are renamed to `data`, and a rule holding `provider` is an unknown
field. No checked-in config uses the filter.

### Acceptance

`go test ./internal/domains/universe` clean.

## Step 3 — the `data` block

### Changes — `internal/config/config.go`

- `Config.Data []DataConfig` (`json:"data"`) replaces `Providers` and `Subscriptions`, and
  `SubscriptionConfig` goes.
- `ComponentConfig` keeps `Type` and `Opts`. Its `UnmarshalJSON` takes `type` when it is a string
  and leaves every other key in `Opts`.
- `validate` checks the data entries as above, in place of the subscription and provider checks.
  `dataPath(i, name)` builds the prefix, as `universePath` does.

### Changes — `cmd/instantiate.go`

- `components`:
  - `subscriptions []proto.Subscription` stays: every entry's, in order, nil when one failed;
  - `providers` becomes `map[proto.Subscription]proto.DataProvider`.
- `addData(cfg []config.DataConfig, log)` replaces `addSubscriptions` and `addProvider`. Per entry,
  in order:
  - its subscriptions;
  - its providers, unless the type is unregistered or the factory fails;
  - then, across entries, the provider declared twice.

  `instantiate` calls it in place of both. The stream table and universes still follow only when
  every subscription built.
- `created provider: <type> for <subscription ID>` is logged per instance.

### Changes — `cmd/wire.go`

- Step 1, the reference check, goes.
- `_providers` is `c.providers`.
- Dependencies are unresolved when there are no subscriptions, or when a subscription has no
  provider. Either error is already reported.

### Changes — configs

- `configs/data_logger.json` becomes one entry, `binance`: BTCUSDT and ETHUSDT, timeframes `5m`,
  `1h` and `1d`, derive `{"5m": ["1h"], "1h": ["1d"]}`, file
  `./data/binance/{symbol}/{symbol}-{timeframe}-2024-01.csv`. Its streams become
  `BTCUSDT:5m:binance`, `BTCUSDT:1h:derived_BTCUSDT:5m:binance`, and so on.
- `configs/all_features_1h.json` becomes one entry, `binance`: its 50 symbols listed, `1h`, file
  `./data/binance/{symbol}/{symbol}-{timeframe}-2026-01.csv`. `usdt_vs_btcusdt` references
  `BTCUSDT:1h:binance`.
- `cmd/testdata/describe.json` becomes two entries over the same five streams:
  - `btc`: BTCUSDT, `5m` and `1d`, derive `{"5m": ["1h"]}`;
  - `eth`: ETHUSDT, `5m`;
  - both with file `./testdata/{symbol}-{timeframe}.csv`.

  The golden `describe.manifest.json` is rewritten. Its diff should hold only stream IDs, `provider`
  names and the embedded config.

### Tests

- `internal/config/config_test.go`:
  - `validConfig` moves to `data`;
  - `Load` of a full entry: name, provider type and options, lists, derive;
  - each `Load` error above, every one collected in one pass;
  - `providers` and `subscriptions` are unknown fields;
  - `name` inside `provider` is left in `Opts`.

  These replace the tests of the removed blocks: provider names and their default, subscriptions,
  derive on a subscription, and `derived_` provider names.
- `cmd/instantiate_test.go`:
  - `addData` builds subscriptions symbol by symbol, with the entry's name as provider and `derive`
    per timeframe;
  - each subscription gets its own provider instance;
  - an unregistered type and a factory error are each reported once per entry, which then has no
    providers;
  - a provider declared twice names both entries;
  - options differing in one key are not duplicates.

  The tests of disabled providers and duplicate subscriptions go with them.
- `cmd/wire_test.go`:
  - `stubComponents` keys providers by subscription;
  - `TestWireUnresolvedSubscriptionProvider` becomes a subscription without a provider. That leaves
    the engine unbuilt and adds no error.
- `cmd/main_test.go`:
  - `csvProvider` becomes a data entry helper;
  - `TestBuildUnresolvedSubscriptionProvider` and `TestDescribeInvalidConfig`'s invalid config use an
    unregistered provider type instead.

### Acceptance

- `go test ./...` clean.
- Before this step, run `make run` and set its export aside. After it, `make run`'s export equals the
  set-aside one once stream IDs are mapped (`BTCUSDT:5m:btcusdt_5m` → `BTCUSDT:5m:binance`, derived
  IDs likewise).
- `make validate CONFIG=configs/all_features_1h.json` clean, with streams `<symbol>:1h:binance`.
- `go test ./cmd -run TestDescribe -update`, with the golden's diff reviewed as above.
- `make check` clean.

## Step 4 — documentation

- `configs/README.md`:
  - § Start here and § Blocks;
  - § Providers and § Subscriptions become § Data: its fields, the options per provider type,
    `binance_csv`'s template, stream IDs;
  - § Universes: the `data` filter, and § Examples written as data entries over the same five direct
    streams;
  - § Manifest: a stream's `provider` holds its data entry's name;
  - § Common errors: the new errors replace the removed ones;
  - the strictness bullets say data entries where they say subscriptions.
- `docs/Architecture.md` § Design Rules: the composition root expands each data entry into
  subscriptions, with one provider instance each.
- [config.md](../../discussions/config.md): § Path from file to component, and any decision naming
  the removed blocks.
- [multi-subscription.md](../../discussions/multi-subscription.md) §3: superseded by
  [sources.md](../../discussions/sources.md). The provider block as a template is implemented as one
  instance per direct stream, and the validation split stands until stage 3.
- [data-layer-v2.md](../../discussions/data-layer-v2.md) § Subscriptions and the grid: derivations
  are declared per data entry, keyed by direct timeframe; uniqueness comes from entry names; the
  derived ID example is updated.
- [features.md](../../discussions/features.md): the example's `provider` filter becomes `data`.
- [sources.md](../../discussions/sources.md):
  - Decisions record `derive`'s shape, closing its open question;
  - Solution references this doc;
  - WIP.
- [main.md](main.md): stage 1 implemented; its open item closed.
- [README.md](../../discussions/README.md): the sources row.

## Out of scope

- Globs and readiness checks (stage 3). Until then, an entry with several streams and a
  `binance_csv` file without placeholders reads one file for every stream; stage 3 catches it, as
  that template declares no assets.
- `disabled` on a data entry.
- Protocol: `Subscription`, `DataProvider`, the stream table, the manifest's shape (stage 2).

## Verification

```bash
# step 1
go test ./internal/domains/provider
# step 2
go test ./internal/domains/universe
# step 3 (export set aside from make run beforehand)
go test ./...
make validate
make run
make validate CONFIG=configs/all_features_1h.json
go test ./cmd -run TestDescribe -update
# every step
make check
```
