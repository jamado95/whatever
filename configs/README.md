# Config guide

How to fill in a config file for the engine. One JSON file describes one run: where the data comes
from, which streams to follow, what to compute on them, and which engine runs it.

| Config | Runs |
|---|---|
| `data_logger.json` | BTCUSDT and ETHUSDT at 5m, 1h and 1d, direct and derived; `corr` on pairs of one bar length |
| `all_features_1h.json` | Every Binance USDT symbol under `data/binance` at 1h, 2026; every feature type on every stream, `corr` on each symbol paired with BTCUSDT |

## Start here

A complete `data_logger` config: BTCUSDT 5m with a rolling 1h derived from it, plus a direct 1d.

```json
{
  "data": [
    {
      "name": "binance",
      "provider": { "type": "binance_csv", "file": "./data/binance/{symbol}/{symbol}-{timeframe}-2024-01.csv" },
      "symbol": ["BTCUSDT"],
      "timeframe": ["5m", "1d"],
      "derive": { "5m": ["1h"] }
    }
  ],
  "universes": [
    { "name": "intraday", "type": "rules", "rules": [{ "timeframe": ["5m", "1h"] }] }
  ],
  "features": [
    { "type": "rsi", "universe": "intraday", "variants": [{ "period": 14 }] },
    { "type": "ema", "variants": [{ "period": 20 }, { "period": 50 }] }
  ],
  "engine": {
    "type": "data_logger",
    "exporter": { "type": "jsonl", "output_dir": "data/exports" },
    "options": { "limit": 1000, "pacer": { "type": "fixed", "interval": "50ms" } }
  }
}
```

Check a file without running it, that its data exists and its export directory is writable included:

```bash
make validate CONFIG=configs/my_config.json
```

The config is strict:

- Unknown keys and invalid values are errors, never ignored.
- Errors name their path. File errors are reported together first; once they are fixed, construction
  errors are (data entries, universes, features and the exporter among them). A data entry's error, such
  as a symbol without data, holds back the universes and the engine until it is fixed.
- Feature entries and the exporter with `"disabled": true` are skipped and not checked.

## Blocks

| Block | Required | Holds |
|---|---|---|
| `data` | yes, at least one entry | The data to read: each entry a provider and the streams it serves |
| `features` | no | Indicators computed on the streams |
| `universes` | no | Named sets of streams and pairs that features bind to |
| `engine` | yes | Which engine runs, its exporter and options |

## Data

| Field | Meaning |
|---|---|
| `name` | Required and unique; names the entry's streams. Must not start with `derived_` |
| `provider` | The provider: its `type` and options, below |
| `symbol` | The markets, by name or glob (`*`, `?`, `[…]`): `["BTCUSDT", "ETHUSDT"]`, `["*USDT"]` |
| `timeframe` | Bar sizes, exact: `1m`, `5m`, `15m`, `1h`, `1d` |
| `derive` | Optional: rolling windows per direct timeframe, each coarser than it and a multiple of it, e.g. `{"5m": ["1h", "1d"], "1h": ["1d"]}` |

A provider lists its assets, the symbols and timeframes it has data for. An entry has one direct stream
per asset that a `symbol` matches at one of its `timeframe`s, each read by its own provider instance
built from `provider`. An asset matched twice, as by `["BTCUSDT", "*USDT"]`, is one stream.

- A `symbol` matching nothing at any of the entry's timeframes is an error.
- One matching nothing at some of them is a warning, and those streams are skipped. A glob needs one
  symbol per timeframe: another it matches elsewhere, without data there, is not reported.
- A symbol or timeframe listed twice is an error, as is one provider declared by two entries: the same
  type and options, for the same symbol and timeframe.

Per provider type:

| Type | Options |
|---|---|
| `binance_csv` | `file`, required: the path of its Binance kline CSVs, naming both `{symbol}` and `{timeframe}`, e.g. `./data/binance/{symbol}/{symbol}-{timeframe}-2024-01.csv` |
| `binance_historical` | Not usable yet: it cannot list its assets. `startTime`, `endTime`: Unix ms, `0` = unbounded; `endTime` after `startTime` |

`binance_csv`'s assets are the files matching `file`: each symbol and timeframe is read from the path,
and `{symbol}` written twice must be the same symbol. Files at other timeframes, as `4h`, are ignored.

Every stream has an ID, the name universes use:

- A direct stream's ID is `symbol:timeframe:name`: `BTCUSDT:5m:binance`.
- A derived stream's is `symbol:timeframe:derived_<source ID>`: `BTCUSDT:1h:derived_BTCUSDT:5m:binance`.

## Features

| Field | Meaning |
|---|---|
| `type` | The feature type, below |
| `disabled` | `true` skips the entry |
| `universe` | Optional: the name of the universe it runs on |
| `variants` | One instance per entry, each its own options. Absent: one instance without options |

| Type | Options | Instance ID |
|---|---|---|
| `sma` | `period`, required | `sma_20` |
| `ema` | `period`, required; `smoothing`, default `2` | `ema_20_s2`; `ema_20_s3` with `smoothing` 3 |
| `rsi` | `period`, required | `rsi_14` |
| `vwap` | `period`, required | `vwap_20` |
| `engulfing_candle` | none | `engulfing_candle` |
| `returns` | `period`, required | `returns_1`; its value is an object, `{"simple": …, "log": …}` |
| `zscore` | `period`, at least 2; reads `rsi` | `zscore_50-rsi_14`: one instance per `rsi` variant |
| `corr` | `period`, at least 2; reads `returns`; a pair feature | `corr_100-returns_1`: one instance per `returns` variant |

Two instances with the same ID are an error: they are configured identically. A type may appear in
several entries, each with its own universe (`rsi` 14 on one, 21 on another); an ID configured
twice, in one entry or across entries, is still an error.

A type that reads another (`zscore` reads `rsi`) runs once per variant of it, its ID naming the
variant after a `-`; the type read needs an enabled entry, or the config is an error.

`corr` correlates the log returns of a pair's two streams over their last `period` bars. Its
universe's pairs must share a bar timeframe: a 5m stream paired with a 1h one is an error, while a
rolling 1h paired with a direct 1h is fine. It has no value while either stream's last `period` bars
have a gap.

## Universes

`data_logger` places its features on them when it is built, so `make validate` checks the
placement, and runs them there on the feature engine, with the feature types of
`internal/domains/features`.

A universe is a `name`, a `type` and the type's options. Names are unique and `type` is required.
`rules`, the one type, takes a list of `rules`; its streams and pairs are the union of what its rules
select. A rules universe needs at least one rule; an unused universe is valid. Universes are built
with the other components, so their errors are reported with construction errors.

**Filters** choose streams. A list is OR, fields are AND, an absent field does not constrain, and
an empty list or value is an error.

| Filter | Matches | Example |
|---|---|---|
| `symbol` | The symbol; globs (`*`, `?`, `[…]`) | `["*USDT"]` |
| `timeframe` | The bar size; a derived stream's is its window | `["1h"]` |
| `data` | The data entry's name; globs; a derived stream matches its source's | `["binance*"]` |
| `kind` | `direct` or `derived` | `["direct"]` |

**Rules** take filters and at most one pairing:

| Rule | Selects |
|---|---|
| Filters only | The streams passing them |
| `references` | Each referenced stream, paired with every stream passing the filters |
| `pairs`: a list | The pairs as written; takes no filter |
| `pairs`: `"*"` | Every pair of the streams passing the filters |

- `references` and `pairs` name streams by their stream IDs, taken as named: filters, `kind`
  included, choose partners only. A name that is no stream's ID is an error.
- Pairs are unordered; a stream is never paired with itself; duplicates collapse.

**Binding.** `universe` on a feature entry runs it on the universe's streams; without one, a
single-stream feature runs on every stream. A pair feature runs on the universe's pairs, so it must
name a universe that has pairs, as `corr` does. A feature's dependencies run on every
stream it runs on, both ends of a pair included, beyond their own universe. A universe a feature
uses must select at least one stream.

### Examples

Two data entries, five direct streams:

```json
{ "name": "intraday", "provider": { "type": "binance_csv", "file": "./data/binance/{symbol}/{symbol}-{timeframe}-2024-01.csv" },
  "symbol": ["BTCUSDT", "ETHUSDT"], "timeframe": ["5m"], "derive": { "5m": ["1h"] } },
{ "name": "hourly", "provider": { "type": "binance_csv", "file": "./data/binance/{symbol}/{symbol}-{timeframe}-2024-01.csv" },
  "symbol": ["BTCUSDT", "SOLUSDT", "ETHBTC"], "timeframe": ["1h"] }
```

give seven streams:

| | Stream ID | Kind |
|---|---|---|
| A | `BTCUSDT:5m:intraday` | direct |
| B | `BTCUSDT:1h:derived_BTCUSDT:5m:intraday` | derived from A |
| C | `BTCUSDT:1h:hourly` | direct |
| D | `ETHUSDT:5m:intraday` | direct |
| E | `ETHUSDT:1h:derived_ETHUSDT:5m:intraday` | derived from D |
| F | `SOLUSDT:1h:hourly` | direct |
| G | `ETHBTC:1h:hourly` | direct |

One rule each:

| Rule | Streams | Pairs | Shows |
|---|---|---|---|
| `{}` | A–G | — | no filter selects every stream |
| `{"symbol": ["*USDT"]}` | A–F | — | a glob |
| `{"timeframe": ["1h"]}` | B C E F G | — | derived streams match their window |
| `{"timeframe": ["1h"], "kind": ["direct"]}` | C F G | — | `kind` drops derived streams |
| `{"symbol": ["BTCUSDT", "ETHUSDT"], "timeframe": ["1h"]}` | B C E | — | OR within a field, AND across |
| `{"data": ["intraday"]}` | A B D E | — | derived streams match their source's entry |
| `{"references": ["BTCUSDT:1h:hourly"], "timeframe": ["1h"]}` | B C E F G | CB CE CF CG | a reference against every partner, never itself |
| `{"references": ["BTCUSDT:5m:intraday"], "symbol": ["*USDT"], "timeframe": ["1h"]}` | A B C E F | AB AC AE AF | the reference is taken as named: filters choose partners |
| `{"references": ["BTCUSDT:1h:hourly", "SOLUSDT:1h:hourly"], "symbol": ["ETH*"], "timeframe": ["1h"]}` | C E F G | CE CG FE FG | references are not paired with each other; `ETH*` matches `ETHBTC` |
| `{"references": ["BTCUSDT:1h:derived_BTCUSDT:5m:intraday"], "timeframe": ["1h"], "kind": ["direct"]}` | B C F G | BC BF BG | a derived reference by its ID; `kind` chooses partners only |
| `{"references": ["BTCUSDT:1h:intraday"]}` | error | | no stream has that ID: a derived stream is named by its own |
| `{"pairs": [["BTCUSDT:1h:hourly", "ETHUSDT:1h:derived_ETHUSDT:5m:intraday"], ["SOLUSDT:1h:hourly", "ETHBTC:1h:hourly"]]}` | C E F G | CE FG | explicit pairs, as written |
| `{"pairs": [["BTCUSDT:1h:hourly", "SOLUSDT:1h:hourly"]], "kind": ["direct"]}` | error | | explicit pairs take no filter |
| `{"pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"]}` | B C E F | BC BE BF CE CF EF | every pair, same-symbol included |
| `{"pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"], "kind": ["direct"]}` | C F | CF | `kind` keeps one stream per symbol here |
| `{"pairs": "*", "symbol": ["BTCUSDT"]}` | A B C | AB AC BC | pairs across timeframes |

A universe of three rules:

```json
{ "name": "majors", "type": "rules", "rules": [
  { "pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"], "kind": ["direct"] },
  { "pairs": [["SOLUSDT:1h:hourly", "BTCUSDT:1h:hourly"]] },
  { "symbol": ["ETHBTC"] }
] }
```

resolves to streams C F G and the single pair CF: rules union, a pair written either way is one pair,
and a rule without a pairing adds streams only.

Bound to features:

```json
"universes": [{ "name": "usdt", "type": "rules", "rules": [{ "symbol": ["*USDT"] }] }],
"features": [
  { "type": "rsi", "universe": "usdt", "variants": [{ "period": 14 }] },
  { "type": "ema", "variants": [{ "period": 20 }] }
]
```

`rsi_14` runs on A–F, `ema_20_s2` on A–G.

Pairing by bar length, as `corr` needs, with one rule per timeframe (`configs/data_logger.json`):

```json
{ "name": "same_bar", "type": "rules", "rules": [
  { "pairs": "*", "timeframe": ["5m"] },
  { "pairs": "*", "timeframe": ["1h"] }
] }
```

Each rule pairs only its own streams, so no 5m stream is paired with a 1h one.

## Engine

| Field | Meaning |
|---|---|
| `type` | `data_logger` |
| `exporter` | Optional: `type` `jsonl`, `output_dir` (required; created by the run, checked writable by `make validate`), `disabled` |
| `options.limit` | Frames to run, `0` = unlimited |
| `options.pacer` | Pacing: `{ "type": "fixed", "interval": "50ms" }` waits between frames; `unpaced`, or no `pacer`, runs as fast as the data allows |

The `jsonl` exporter writes `data_logger_<first close>_<last close>.jsonl`, one row
per stream update, and the run's manifest beside it, `data_logger_<first close>_<last close>.manifest.json`
([Manifest](#manifest)):

```json
{"stream": "BTCUSDT:1h:binance", "symbol": "BTCUSDT", "timeframe": "1h", "timestamp": 1704430799999,
 "open": 43465.21, "high": 43629.99, "low": 43187.89, "close": 43589.88, "volume": 1790.05634,
 "features": {"returns_1": {"simple": 0.0029, "log": 0.0029}, "rsi_14": 48.39,
              "corr_100-returns_1": {"ETHUSDT:1h:binance": 0.885,
                                     "BTCUSDT:1h:derived_BTCUSDT:5m:binance": 1}}}
```

- `stream` is the stream's ID; a derived stream's `timeframe` is its window's.
- `features` holds the values computed at the row's close, `{}` when none. A pair feature's value is
  keyed by the other stream's ID, and the same value is in the other stream's row.

### Manifest

A manifest holds what the engine builds from a config, beside the config itself. `--describe <path>`
(`make describe`) writes a config's without running it; every run with a `jsonl` exporter writes its
own beside its rows, when the exporter closes. A run killed hard leaves neither file.

| Field | Holds |
|---|---|
| `version` | The manifest format, `1` |
| `config` | The config file as loaded |
| `engine.type`, `engine.options` | The engine and its parsed options, defaults included |
| `engine.lookback`, `engine.stride_ms` | Bars every result ring holds; ms per column |
| `engine.streams` | The stream table in order: `id`, `symbol`, `timeframe`, `provider` (its data entry's name; a derived stream's source's), `kind`, `source` (a derived stream's source ID), `period`, `window` |
| `engine.universes` | By name: `streams` and `pairs`, by stream ID |
| `engine.features` | By composed ID: `type`, `variant`, `universe` (its entry's), `pair`, `lookback`, `value` (`kind` `float`, `int` or `struct`, with a struct's `fields`), `deps` (type → composed ID), and the `streams` or `pairs` it runs on, dependencies pulled beyond their universe included |

## Common errors

| Mistake | Error |
|---|---|
| A misspelt key | `failed to parse config: json: unknown field "timeframes"` |
| A `providers` or `subscriptions` block, replaced by `data` | `failed to parse config: json: unknown field "providers"` |
| A `strategies` block, retired with the strategy contract | `failed to parse config: json: unknown field "strategies"` |
| A misspelt universe option | `universe "btc": json: unknown field "refrences"` |
| An invalid timeframe | `failed to parse config: invalid timeframe "1hr", want one of [1m 5m 15m 1h 1d]` |
| An invalid `kind` | `universe "btc": invalid stream kind "window", want one of [direct derived]` |
| `pairs` neither `"*"` nor a list | `universe "btc": pairs must be "*" or a list of pairs, got "all"` |
| A data entry without a name | `data[1]: missing required 'name' field` |
| Two data entries with one name | `data[1] (binance): duplicate name "binance"` |
| A data entry named `derived_…` | `data[1] (derived_1d): name must not start with "derived_"` |
| A provider without a type | `data[0] (binance).provider: missing required 'type' field` |
| A symbol listed twice | `data[0] (binance).symbol[2]: repeated value "BTCUSDT"` |
| An invalid glob in `symbol` | `data[0] (binance).symbol[0]: invalid glob "[BTC"` |
| A `derive` key not among the timeframes | `data[0] (binance).derive: "1d" is not one of the entry's timeframes` |
| A derived window not coarser | `data[0] (binance).derive.1d: "1h" must be coarser than "1d"` |
| A feature naming an unknown universe | `features[0] (rsi): unknown universe "usdt"` |
| A universe without a type | `universes[0] (btc): missing required 'type' field` |
| An unknown universe type | `universe "btc": type "rulez" not registered` |
| An empty list in a rule | `universe "btc": rules[0].symbol: empty list` |
| `references` and `pairs` in one rule | `universe "btc": rules[1]: references and pairs are exclusive` |
| A filter on explicit pairs | `universe "btc": rules[1]: explicit pairs take no filter` |
| A name that is no stream's ID | `universe "btc": rules[1].references[0]: no stream has ID "BTCUSDT:1h:intraday"` |
| A used universe selecting nothing | `universe "btc": selects no streams` |
| An unregistered provider type | `data[0] (binance).provider: type "binance_cvs" not registered` |
| A misspelt provider option | `data[0] (binance).provider: json: unknown field "flie"` |
| A `binance_csv` file missing a placeholder | `data[0] (binance).provider: 'file' must name {symbol} and {timeframe}` |
| A `binance_csv` file no path matches | `data[0] (binance).provider: no file matches ./data/binanse/{symbol}-{timeframe}.csv` |
| A symbol without data | `data[0] (binance).symbol[1]: "NOPEUSDT" matches no asset at [5m 1h]` |
| A data entry on `binance_historical` | `data[0] (binance).provider: listing assets is not supported yet` |
| One provider in two data entries | `data[1] (hourly): BTCUSDT 1h is declared by data[0] (binance) too` |
| An unregistered feature type | `feature "macd" not registered` |
| A misspelt feature option | `feature "rsi" variant 0: json: unknown field "periodd"` |
| `corr` pairing different timeframes | `feature "corr" variant 0: pairs must share a bar length, but 2 of 3 do not; the first: BTCUSDT:1h:binance (1h) and BTCUSDT:5m:binance (5m)` |
| Two identical variants | `engine "data_logger": features: rsi_14 is configured twice` |
| An `output_dir` that cannot be written | `exporter "jsonl": output_dir /srv/exports: /srv is not writable: permission denied` |
| `fixed` pacing without an interval | `engine "data_logger": pacer: 'interval' is required and must be positive when type is "fixed"` |

A symbol without data at some of its entry's timeframes only logs a warning, and the run goes on without
those streams:

| Mistake | Warning |
|---|---|
| A missing CSV file, others of its symbol found | `data[0] (binance).symbol[0]: "BTCUSDT" matches no asset at [15m], skipped` |
