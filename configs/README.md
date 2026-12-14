# Config guide

How to fill in a config file for the engine. One JSON file describes one run: where the data comes
from, which streams to follow, what to compute on them, and which engine runs it.

## Start here

A complete `data_logger` config: BTCUSDT 5m with a rolling 1h derived from it, plus a direct 1d.

```json
{
  "providers": [
    { "type": "binance_csv", "name": "btc_5m", "file": "./data/binance/BTCUSDT/BTCUSDT-5m-2024-01.csv" },
    { "type": "binance_csv", "name": "btc_1d", "file": "./data/binance/BTCUSDT/BTCUSDT-1d-2024-01.csv" }
  ],
  "subscriptions": [
    { "symbol": "BTCUSDT", "timeframe": "5m", "provider": "btc_5m", "derive": ["1h"] },
    { "symbol": "BTCUSDT", "timeframe": "1d", "provider": "btc_1d" }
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

Check a file without running it:

```bash
make validate CONFIG=configs/my_config.json
```

The config is strict:

- Unknown keys and invalid values are errors, never ignored.
- Errors name their path. File errors are reported together first; once they are fixed, construction
  errors are (subscriptions and every universe error among them). A subscription error holds back
  the universes and the engine until it is fixed.
- Blocks with `"disabled": true` are skipped and not checked.

## Blocks

| Block | Required | Holds |
|---|---|---|
| `providers` | yes | Data sources, one instance per subscription |
| `subscriptions` | yes, at least one | The streams to follow |
| `features` | no | Indicators computed on the streams |
| `universes` | no | Named sets of streams and pairs that features bind to |
| `engine` | yes | Which engine runs, its exporter and options |

## Providers

| Field | Meaning |
|---|---|
| `type` | `binance_csv` or `binance_historical` |
| `name` | The instance name subscriptions reference. Defaults to `type`; unique among enabled providers; must not start with `derived_` |
| `disabled` | `true` skips the provider |

Per type:

| Type | Options |
|---|---|
| `binance_csv` | `file`, required: a Binance kline CSV. Its existence is checked when the run starts, not by `make validate` |
| `binance_historical` | `startTime`, `endTime`: Unix ms, `0` = unbounded; `endTime` after `startTime`. Fetched from the Binance API when the run starts |

Give each subscription its own provider instance: two subscriptions naming one provider fail when the
run starts.

## Subscriptions

| Field | Meaning |
|---|---|
| `symbol` | The market, e.g. `BTCUSDT` |
| `timeframe` | Bar size: `1m`, `5m`, `15m`, `1h`, `1d` |
| `provider` | The `name` of an enabled provider |
| `derive` | Optional: rolling windows built from this stream, each coarser than `timeframe` and a multiple of it, e.g. `["1h", "1d"]` from `5m` |

Every stream has an ID, the name universes use:

- A direct stream's ID is its subscription's, `symbol:timeframe:provider`: `BTCUSDT:5m:btc_5m`.
- A derived stream's is `symbol:timeframe:derived_<source ID>`: `BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m`.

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
| `provider` | The provider instance name; globs; a derived stream matches its source's | `["btc_*"]` |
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

Five subscriptions, one provider instance each:

```json
{ "symbol": "BTCUSDT", "timeframe": "5m", "provider": "btc_5m", "derive": ["1h"] },
{ "symbol": "BTCUSDT", "timeframe": "1h", "provider": "btc_1h" },
{ "symbol": "ETHUSDT", "timeframe": "5m", "provider": "eth_5m", "derive": ["1h"] },
{ "symbol": "SOLUSDT", "timeframe": "1h", "provider": "sol_1h" },
{ "symbol": "ETHBTC",  "timeframe": "1h", "provider": "ethbtc_1h" }
```

give seven streams:

| | Stream ID | Kind |
|---|---|---|
| A | `BTCUSDT:5m:btc_5m` | direct |
| B | `BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m` | derived from A |
| C | `BTCUSDT:1h:btc_1h` | direct |
| D | `ETHUSDT:5m:eth_5m` | direct |
| E | `ETHUSDT:1h:derived_ETHUSDT:5m:eth_5m` | derived from D |
| F | `SOLUSDT:1h:sol_1h` | direct |
| G | `ETHBTC:1h:ethbtc_1h` | direct |

One rule each:

| Rule | Streams | Pairs | Shows |
|---|---|---|---|
| `{}` | A–G | — | no filter selects every stream |
| `{"symbol": ["*USDT"]}` | A–F | — | a glob |
| `{"timeframe": ["1h"]}` | B C E F G | — | derived streams match their window |
| `{"timeframe": ["1h"], "kind": ["direct"]}` | C F G | — | `kind` drops derived streams |
| `{"symbol": ["BTCUSDT", "ETHUSDT"], "timeframe": ["1h"]}` | B C E | — | OR within a field, AND across |
| `{"provider": ["*_5m"]}` | A B D E | — | derived streams match their source's provider |
| `{"references": ["BTCUSDT:1h:btc_1h"], "timeframe": ["1h"]}` | B C E F G | CB CE CF CG | a reference against every partner, never itself |
| `{"references": ["BTCUSDT:5m:btc_5m"], "symbol": ["*USDT"], "timeframe": ["1h"]}` | A B C E F | AB AC AE AF | the reference is taken as named: filters choose partners |
| `{"references": ["BTCUSDT:1h:btc_1h", "SOLUSDT:1h:sol_1h"], "symbol": ["ETH*"], "timeframe": ["1h"]}` | C E F G | CE CG FE FG | references are not paired with each other; `ETH*` matches `ETHBTC` |
| `{"references": ["BTCUSDT:1h:derived_BTCUSDT:5m:btc_5m"], "timeframe": ["1h"], "kind": ["direct"]}` | B C F G | BC BF BG | a derived reference by its ID; `kind` chooses partners only |
| `{"references": ["BTCUSDT:1h:btc_5m"]}` | error | | no stream has that ID: a derived stream is named by its own |
| `{"pairs": [["BTCUSDT:1h:btc_1h", "ETHUSDT:1h:derived_ETHUSDT:5m:eth_5m"], ["SOLUSDT:1h:sol_1h", "ETHBTC:1h:ethbtc_1h"]]}` | C E F G | CE FG | explicit pairs, as written |
| `{"pairs": [["BTCUSDT:1h:btc_1h", "SOLUSDT:1h:sol_1h"]], "kind": ["direct"]}` | error | | explicit pairs take no filter |
| `{"pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"]}` | B C E F | BC BE BF CE CF EF | every pair, same-symbol included |
| `{"pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"], "kind": ["direct"]}` | C F | CF | `kind` keeps one stream per symbol here |
| `{"pairs": "*", "symbol": ["BTCUSDT"]}` | A B C | AB AC BC | pairs across timeframes |

A universe of three rules:

```json
{ "name": "majors", "type": "rules", "rules": [
  { "pairs": "*", "symbol": ["*USDT"], "timeframe": ["1h"], "kind": ["direct"] },
  { "pairs": [["SOLUSDT:1h:sol_1h", "BTCUSDT:1h:btc_1h"]] },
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
| `exporter` | Optional: `type` `jsonl`, `output_dir` (required), `disabled` |
| `options.limit` | Frames to run, `0` = unlimited |
| `options.pacer` | Pacing: `{ "type": "fixed", "interval": "50ms" }` waits between frames; `unpaced`, or no `pacer`, runs as fast as the data allows |

The `jsonl` exporter writes `data_logger_<first close>_<last close>.jsonl`, one row
per stream update, and the run's manifest beside it, `data_logger_<first close>_<last close>.manifest.json`
([Manifest](#manifest)):

```json
{"stream": "BTCUSDT:1h:btcusdt_1h", "symbol": "BTCUSDT", "timeframe": "1h", "timestamp": 1704430799999,
 "open": 43465.21, "high": 43629.99, "low": 43187.89, "close": 43589.88, "volume": 1790.05634,
 "features": {"returns_1": {"simple": 0.0029, "log": 0.0029}, "rsi_14": 48.39,
              "corr_100-returns_1": {"ETHUSDT:1h:ethusdt_1h": 0.885,
                                     "BTCUSDT:1h:derived_BTCUSDT:5m:btcusdt_5m": 1}}}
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
| `engine.streams` | The stream table in order: `id`, `symbol`, `timeframe`, `provider` (a derived stream's source's), `kind`, `source` (a derived stream's source ID), `period`, `window` |
| `engine.universes` | By name: `streams` and `pairs`, by stream ID |
| `engine.features` | By composed ID: `type`, `variant`, `universe` (its entry's), `pair`, `lookback`, `value` (`kind` `float`, `int` or `struct`, with a struct's `fields`), `deps` (type → composed ID), and the `streams` or `pairs` it runs on, dependencies pulled beyond their universe included |

## Common errors

| Mistake | Error |
|---|---|
| A misspelt key | `failed to parse config: json: unknown field "subscribtions"` |
| A `strategies` block, retired with the strategy contract | `failed to parse config: json: unknown field "strategies"` |
| A misspelt universe option | `universe "btc": json: unknown field "refrences"` |
| An invalid timeframe | `failed to parse config: invalid timeframe "1hr", want one of [1m 5m 15m 1h 1d]` |
| An invalid `kind` | `universe "btc": invalid stream kind "window", want one of [direct derived]` |
| `pairs` neither `"*"` nor a list | `universe "btc": pairs must be "*" or a list of pairs, got "all"` |
| A subscription without a provider | `subscriptions[1]: missing required 'provider' field` |
| The same subscription twice | `subscriptions[2]: duplicate subscription "BTCUSDT:1d:btc_1d"` |
| A derived window not coarser | `subscriptions[1]: derive "1h" of BTCUSDT:1d:btc_1d must be coarser than "1d"` |
| Two providers with one name | `providers[1]: duplicate provider name "btc_5m"` |
| A provider named `derived_…` | `providers[1]: name "derived_1d" must not start with "derived_"` |
| A feature naming an unknown universe | `features[0] (rsi): unknown universe "usdt"` |
| A universe without a type | `universes[0] (btc): missing required 'type' field` |
| An unknown universe type | `universe "btc": type "rulez" not registered` |
| An empty list in a rule | `universe "btc": rules[0].symbol: empty list` |
| `references` and `pairs` in one rule | `universe "btc": rules[1]: references and pairs are exclusive` |
| A filter on explicit pairs | `universe "btc": rules[1]: explicit pairs take no filter` |
| A name that is no stream's ID | `universe "btc": rules[1].references[0]: no stream has ID "BTCUSDT:1h:btc_5m"` |
| A used universe selecting nothing | `universe "btc": selects no streams` |
| A subscription naming an unknown provider | `subscriptions[1] (BTCUSDT:1d:ghost) references provider "ghost", which was not instantiated (disabled or missing)` |
| An unregistered feature type | `feature "macd" not registered` |
| A misspelt feature option | `feature "rsi" variant 0: json: unknown field "periodd"` |
| `corr` pairing different timeframes | `feature "corr" variant 0: pairs must share a bar length, but 2 of 3 do not; the first: BTCUSDT:1h:btc_1h (1h) and BTCUSDT:5m:btc_5m (5m)` |
| Two identical variants | `engine "data_logger": features: rsi_14 is configured twice` |
| `fixed` pacing without an interval | `engine "data_logger": pacer: 'interval' is required and must be positive when type is "fixed"` |

Two mistakes pass `make validate` and fail when the run starts:

| Mistake | Error |
|---|---|
| A missing CSV file | `provider of BTCUSDT:1d:btc_1d: init: file does not exist: ./data/nope.csv` |
| Two subscriptions on one provider | `data: subscriptions "BTCUSDT:1d:btc_5m" and "BTCUSDT:5m:btc_5m" share one provider instance` |
