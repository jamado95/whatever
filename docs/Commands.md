# Commands

Every command runs from the **repo root** — `cmd/main.go` loads its config (default
`configs/data_logger.json`) relative to the current directory, and the `uv` project lives at the
root.

Go tooling is driven by the `Makefile`. Python tooling is managed by [uv](https://docs.astral.sh/uv/)
from `pyproject.toml` / `uv.lock`; `uv run` provisions the interpreter and syncs `.venv` on demand,
so there is no Python setup step.

⚠️ marks commands that are currently broken — see [Known broken commands](#known-broken-commands).

---

## Core Engine

### Build & run

| Command | Description |
|---|---|
| `make build` | Compile the engine to `./whatever`. |
| `make run [CONFIG=]` | Run the engine from source (`CONFIG` defaults to `configs/data_logger.json`). |
| `make validate [CONFIG=]` | Validate a config and exit without running anything. |
| `make describe [CONFIG=]` | Write a config's manifest to `data/manifests/<config stem>.manifest.json` without running anything. |
| `./whatever [flags]` | Run a previously built binary. |

The config file format — every block and field, universes by example, common errors — is in
[configs/README.md](../configs/README.md).

Engine type, provider, features, symbol and limits are all set in the config file; the flags
below only choose *which* file and *whether to run it*. Ctrl-C shuts down cleanly. Configs live in
`configs/`. As checked in, `make run` executes the `data_logger` engine
([below](#data-logger-run)), the only one registered.

| Flag | Description |
|---|---|
| `--config <path>` | Config file to load. Default `configs/data_logger.json`. |
| `--validate-only` | Construct every enabled component, report any config errors, then exit without running the engine. |
| `--describe <path>` | As `--validate-only`, then write the config's manifest to `<path>`, creating its directory: the config as loaded and what the engine builds from it — streams, universes, features by composed ID (`configs/README.md` § Engine). An invalid config writes nothing. Takes precedence over `--validate-only`. |

```bash
# Run against an alternative config
make run CONFIG=configs/my_config.json

# Check a config without connecting to a data source or writing exports
make validate
./whatever --config configs/generated-042.json --validate-only

# Write the default config's manifest to data/manifests/data_logger.manifest.json
make describe
```

### Data logger run

`configs/data_logger.json`, the default config, runs the `data_logger` engine on the data layer
(`internal/engine/data`) and the feature engine (`internal/engine/features`): for BTCUSDT and ETHUSDT
each, 5m deriving a rolling 1h, 1h deriving a rolling 1d, and a direct 1d, from the 2024-01
`binance_csv` files, `unpaced` and `limit` 10000 frames. Its features are
`engulfing_candle`, `vwap` 20 and 50, `rsi` 14 and 21, `ema` 20 and 50 (`sma` disabled), `returns_1`,
`zscore_50` over `rsi` and `corr_100-returns_1` on the `same_bar` universe: the 5m pair, and every
pair of the four 1h streams. Each frame is logged (`event=frame`); every stream update is exported
once as a row to one JSONL file in `data/exports/` (`data_logger_<start>_<end>.jsonl`), the streams'
rows mixed, with the run's manifest beside it (`data_logger_<start>_<end>.manifest.json`, as
`--describe` writes it). A row names its
`stream`, then its `symbol`, `timeframe`, candle and `features`; a pair feature's value is keyed by the
other stream's ID (`configs/README.md` § Engine). The rolling 1h updates at every 5m close, the rolling
1d at every 1h close. Feature keys are the feature IDs, defaults included (`ema_20_s2`).
`scripts/plot_market_data.py` does not read these rows yet.

```bash
# CONFIG defaults to configs/data_logger.json
make validate
make run
```

### Config validation

Configs are validated strictly. Unknown keys, wrong value types and out-of-range enum values
are startup errors naming the offending path, rather than being silently ignored:

```
configs/data_logger.json: feature "ema" variant 0: json: unknown field "smoothingg"
configs/data_logger.json: engine "data_logger": invalid pacer type "fixedinterval", want one of [unpaced fixed]
configs/data_logger.json: failed to parse config: invalid timeframe "1hr", want one of [1m 5m 15m 1h 1d]
```

A single run reports every independent problem it finds, not just the first. Components disabled
with `"disabled": true` are not validated. Because no component performs I/O when constructed,
`--validate-only` is a genuine dry run — nothing is fetched and no files are written.

If a component the engine depends on fails to build, the engine is not constructed — building it
would fail for a reason already reported. The run says so, and errors inside the engine's `options`
block surface on the next run, once the dependency is fixed.

### Checks

| Command | Description |
|---|---|
| `make test` | Run the Go test suite — covers `cmd`, `internal/config`, `internal/engine`, `internal/engine/data`, `internal/engine/features`, `internal/protocol`, `internal/protocol/feature`, `internal/protocol/frame`, `internal/flow/timing`, `internal/domains/features` and providers; the remaining packages report "no test files". |
| `make fmt` | Format all Go sources and fix imports with `goimports -w`. |
| `make tidy` | Prune and sync `go.mod` / `go.sum`. |
| `make lint` | Run `staticcheck` over every package. |
| `make check` | Run `fmt` → `tidy` → `test` → `lint` in sequence. |
| `go test ./cmd -run TestDescribe -update` | Rewrite the golden manifest `cmd/testdata/describe.manifest.json` from `cmd/testdata/describe.json`, after a deliberate change to the manifest. |
| `go build ./...` | Compile every package without producing a binary. |
| `go vet ./...` | Go's built-in static analysis. |
| `go test -run '^$' -bench Readiness -benchmem ./internal/engine/data/` | Benchmark align → `pipe.FanIn` → readiness at 10, 100 and 1000 1m streams, per released column and per evaluate. |
| `go test -run '^$' -bench Aggregate -benchmem ./internal/engine/data/` | Benchmark rolling aggregation at 10, 100 and 1000 derived streams, per column and per derivation. |
| `go test -run '^$' -bench Step -benchmem ./internal/engine/features/` | Benchmark a feature engine frame at 10, 100 and 1000 direct 5m streams, each running the enabled features of stage 7's default config (`engulfing_candle`, `vwap` 20 and 50, `ema` 20 and 50), per frame and per stream (`BenchmarkStep`); and with `returns_1`, `zscore_50-rsi_14` and `corr_100-returns_1` added, each stream paired with five references at 10, 100 and 1000 streams and every pair at 10 and 100, per frame, stream and pair (`BenchmarkStepGraph`). |
| `go test -count=1 -run Reference -v ./internal/engine/data/` | Compare rolling 1h and 1d from 5m with the direct bars of the BTCUSDT reference dataset (`data/binance/BTCUSDT/BTCUSDT-{5m,1h,1d}-2024-01.csv`, all of 2024) over a random four-month sample, logged. Skipped without the files; `-count=1` bypasses the test cache, which would otherwise replay the last sample. |
| `go test -count=1 -run Reference -v ./internal/engine/features/` | Compare every feature type (`internal/domains/features`) with a brute-force evaluation over BTCUSDT and ETHUSDT, each 5m deriving 1h and 1d beside direct 1h and 1d (`data/binance/ETHUSDT/ETHUSDT-{5m,1h,1d}-2024-01.csv` too), `corr` on every pair of one bar length below a day. Over a random four-month sample, logged, at every frame and updated stream or pair. Skipped without the files. |

`make fmt` and `make lint` need the tools on `PATH`:

```bash
go install golang.org/x/tools/cmd/goimports@latest
go install honnef.co/go/tools/cmd/staticcheck@latest
```

### Data acquisition

Feeds the data layer: `binance-klines` produces the CSV archives that the `binance_csv` provider
reads; the market-info commands are for looking up symbols before configuring a run.

| Command | Description |
|---|---|
| `make binance-klines SYMBOL= INTERVAL= START= END= [OUT=]` | Download Binance kline CSVs (`OUT` defaults to `./data/binance`). |
| `make binance-pairs [QUOTE=] [SEARCH=] [JSON=1]` | List available trading pairs. |
| `make binance-ticker SYMBOL= [JSON=1]` | Fetch 24h stats for one symbol. |
| `make binance-tickers [QUOTE=] [JSON=1]` | Fetch 24h stats for all symbols. |
| `make coinbase-candles PRODUCT= INTERVAL= [START=] [END=] [OUT=] [FILL=1]` | Download raw Coinbase candles, spread across the Exchange and Advanced Trade APIs, saving the raw response bodies, one `.jsonl` per product, interval and year (`PRODUCT=all` for every online product; `INTERVAL` comma-separated; `OUT` defaults to `./data/coinbase`). Walks newest to oldest; resumable, years with a `.jsonl` are skipped. `FILL=1` instead fetches candles missing between the pages of existing `.jsonl` files in the years of `[START, END)`, from each file's own API. See `data/coinbase/README.md`. |

```bash
# Download January 2024 hourly BTCUSDT klines
make binance-klines SYMBOL=BTCUSDT INTERVAL=1h START=2024-01-01 END=2024-01-31 OUT=./data/binance

# Market info
make binance-pairs QUOTE=USDT
make binance-pairs SEARCH=BTC
make binance-ticker SYMBOL=BTCUSDT
make binance-tickers QUOTE=USDT JSON=1

# Daily and hourly candles for every online Coinbase product
make coinbase-candles PRODUCT=all INTERVAL=1d,1h

# Fill page gaps in this year's Coinbase files
make coinbase-candles PRODUCT=all INTERVAL=1d,1h,5m,1m START=2026-01-01 FILL=1
```

---

## Data quality

`scripts/csv_quality.py` checks one candle file and prints a completeness and continuity report to
the terminal. It reads Binance kline CSVs (as produced by `binance-klines`) and Coinbase `.jsonl`
files (as produced by `coinbase-candles`, raw or `_padded`): a parser per format turns the file into
standard candles in time order, and the checks are the same for every format. It uses only the
standard library and is run through `uv` like the other Python scripts.

| Command | Description |
|---|---|
| `make csv-quality FILE= [INTERVAL=]` | Report completeness and continuity of a kline CSV or Coinbase `.jsonl`. |
| `uv run scripts/csv_quality.py <file> [--interval]` | Same, invoked directly. |
| `make coinbase-pad [PRODUCT=] [INTERVAL=] [DIR=] [JOBS=]` | Pad Coinbase candles to the zero-volume standard (see below). Defaults: every product and interval under `./data/coinbase`, one job per CPU. Prints the padded candles per API, interval and year. |
| `make quality-report DIR= [OUT=] [INTERVAL=] [JOBS=]` | Run the checks over every year-file in a provider folder (`data/binance`, `data/coinbase`) and write the folder-wide markdown report to `OUT`, or stdout. `INTERVAL` limits it to comma-separated intervals; `JOBS` defaults to min(CPUs, 8), about 0.5 GB each on 1m files. |

The report always starts with the **start and end of the analysed period** — the first and last
`open_time` in the file, in UTC — and the span between them. Then:

- **Completeness** — per column and in total, the count and percentage of missing cells. A cell is
  missing if it is absent (short row, or a missing key or `null` in a Coinbase candle), empty,
  non-numeric or `nan`. Rows whose cell count differs from the format's columns (12 for Binance, 6
  for Coinbase) are also counted as malformed.
- **Continuity** — expected candles from first to last `open_time` at the file's interval, how many
  are present, and the gaps (count, largest, top 10). **Continuity score = present / expected.**
  Duplicates, out-of-order rows, and timestamps that don't fall on the interval (e.g. Binance's
  off-grid candles after the February 2018 outage) are reported, but do not count as present.

The interval comes from `INTERVAL` / `--interval` if given, else the filename
(`{SYMBOL}-{INTERVAL}-{YYYY-MM}.csv`, `{ID}-{INTERVAL}-{YYYY}-01_{API}.jsonl`), else the most common
gap between timestamps. Calendar-month intervals (`1M`) skip the continuity check. Microsecond
timestamps (Binance archives from 2025-01) are scaled to ms, and an optional header row is skipped.
Coinbase times in seconds are scaled to ms, and its newest-first rows are reversed. Missing data
before the first or after the last row cannot be detected. The exit code is 0 whenever a report is
printed, whatever the quality.

**Zero-volume standard.** Every interval between a series' first and last candle has a candle;
intervals without trades are zero-volume candles. Binance archives and Coinbase Exchange bodies
already have them (Exchange only between trades within one page), Coinbase Advanced Trade omits them.
`coinbase-pad` brings Coinbase to the standard without touching the raw files: for each year-file
with a gap it writes `{ID}-{INTERVAL}-{YYYY}-01_{API}_padded.jsonl` beside it, in the API's own body
format, holding the raw candles byte for byte plus flat candles at the nearest older close (its open
when the close is empty) with volume 0. A series spans both APIs and all its years; nothing is padded
before its first candle or after its last. Copies are rebuilt from raw on every run and stale ones
removed, so it is idempotent. Readers use the `_padded` file when it exists, else the raw one.

**Folder report.** `quality-report` finds `{SYMBOL}/{SYMBOL}-{INTERVAL}-{YYYY}-01.csv` (Binance) and
`{ID}/{ID}-{INTERVAL}-{YYYY}-01_{API}[_padded].jsonl` (Coinbase, `_padded` preferred) files, checks
each one as above, and writes: scope, aggregate continuity by interval and year and by quote asset,
gap windows missing in ≥5 symbols at once (with the overlapping gaps of the other intervals) and the
gaps not shared, the 20 lowest-continuity files, anomalies (off-grid, duplicate, out-of-order rows,
missing cells, malformed rows), year seams that are not one interval apart, per-symbol coverage and
zero-volume share. Provider-specific notes are added by hand. The exit code is 1 if a file could not
be read.

```bash
# Check one archive
make csv-quality FILE=data/binance/BTCUSDT/BTCUSDT-1h-2024-01.csv

# Check one Coinbase year-file
make csv-quality FILE=data/coinbase/BTC-USD/BTC-USD-1h-2024-01_advtrade.jsonl

# Override the interval for a file whose name doesn't carry it
make csv-quality FILE=path/to/klines.csv INTERVAL=5m
uv run scripts/csv_quality.py path/to/klines.csv --interval 5m

# Pad all Coinbase data, then report on it
make coinbase-pad JOBS=12
make quality-report DIR=data/coinbase OUT=data/coinbase/quality-report.md JOBS=12
```

---

## Visualisation

The engine writes the JSONL export itself (via the `exporter` configured in the config).
`scripts/plot_market_data.py` renders an export of the retired v1 `data_logger` engine — one flat
record per candle, `<symbol>_<timeframe>_data_logger_<start>_<end>.jsonl` — to a standalone
interactive HTML file, written next to the input with an `.html` suffix. It does not read the rows
`data_logger` exports today; `make quick-plot` takes the newest export whatever its format.

### Python environment

| Command | Description |
|---|---|
| `make py-sync` | Materialise `.venv` from `uv.lock` — optional, since `uv run` does it automatically. |
| `make py-lock` | Re-resolve dependencies and update `uv.lock` after editing `pyproject.toml`. |
| `make clean-venv` | Delete `.venv`; it is rebuilt on the next `uv run`. |
| `uv run python -m unittest discover -s scripts/tests` | Run the Python script tests (`scripts/tests/`, standard library `unittest`). |

### Plotting

| Command | Description |
|---|---|
| `make plot FILE= [START=] [END=] [INDICATORS=]` | Render a JSONL export to an interactive HTML chart. |
| `uv run scripts/plot_market_data.py <file> [flags]` | Same, but exposes `--window` and `--rangeslider`, which the make target does not forward. |
| `make quick-plot` | Plot the most recent export in `data/exports/` with no arguments. |

```bash
# Plot a full export
make plot FILE=data/exports/BTCUSDT_1h_data_logger_1704070799999_1707667199999.jsonl

# Restrict the date range and pick specific indicator columns
make plot FILE=data/exports/BTCUSDT_1h_data_logger_1704070799999_1707667199999.jsonl \
  START=2024-01-01 END=2024-01-31 INDICATORS=ema_20,vwap_20

# Direct invocation, with the initial candle window and range slider
uv run scripts/plot_market_data.py data/exports/BTCUSDT_1h_data_logger_1704070799999_1707667199999.jsonl \
  --window 500 --rangeslider
```

---

## UI

The TypeScript SPA in `ui/` (`docs/plans/ui/main.md`), its own pnpm package. It needs Node ≥ 24
and pnpm 11; `ui/package.json` pins pnpm 11.17.0 as its `packageManager`. `make check` covers Go
only; the UI has its own targets.

| Command | Description |
|---|---|
| `make ui-install` | Install `ui/`'s dependencies from `ui/pnpm-lock.yaml`, failing if the lockfile is out of date. Run once, and after the lockfile changes. |
| `make ui-dev` | Serve the UI on `http://localhost:5173` with hot reload, bound to localhost. |
| `make ui-build` | Type-check and build the UI into `ui/dist`. |
| `make ui-preview` | Serve `ui/dist`, as built, on `http://localhost:4173`, with the same `/api` routes as `ui-dev`. |
| `make ui-check` | Type-check (`tsc -b`), then lint and check formatting and import order (`biome ci`). Writes nothing. |
| `make ui-fmt` | Format, sort imports and apply safe lint fixes (`biome check --write`). |
| `make ui-test` | Run the UI's unit tests (Vitest). |
| `pnpm --dir ui add <pkg>` | Add a dependency (`-D` for a dev one). Saved at an exact version (`saveExact` in `ui/pnpm-workspace.yaml`); commit `ui/pnpm-lock.yaml` with it. |
| `cd ui && pnpm exec shadcn add <name>` | Add a shadcn/ui component, copied into `ui/src/components/ui/`, with the locked CLI. Run `make ui-fmt` after: Biome formats those files but does not lint them. |

```bash
# First run
make ui-install
make ui-dev
```

Both servers read the engine's exports from `data/exports/`, or from `UI_EXPORTS_DIR` (absolute, or
relative to the repo root): `UI_EXPORTS_DIR=/tmp/exports make ui-dev`. They answer, read-only and on
localhost only:

- `GET /api/runs`: every `<engine>_<first>_<last>.jsonl` in that directory, newest first, with its
  size, modification time, format (`rows`, or `other` for v1 exports) and its manifest when one sits
  beside it.
- `GET /api/runs/<file>`: one of those files or its `.manifest.json`, streamed.

```bash
# Open a run: write today's export and its manifest, serve the UI, then pick it under Data
make run
make ui-dev
```

A run's summary links each stream to its chart, `/data?run=<file>&stream=<stream ID>`.

---

## Backtest

**There are no engine-side backtest commands yet.** `internal/engine/backtesting.go` contains a
single comment line, so there is nothing to register, configure or run. The methodology this engine
is meant to implement is in [Backtesting.md](Backtesting.md) and `research/Backtesting.md`; the
design gaps blocking it are tracked in [discussions/engine.md](discussions/engine.md).

The Sobol parameter-sensitivity tooling under `scripts/sobol/` does run today, but it is **not wired
to anything**: step 2 below requires a `results.csv` of per-parameter-set performance metrics that no
component currently produces. Until the backtesting engine exists, that file has to be generated by
hand.

| Command | Description |
|---|---|
| `uv run scripts/sobol/generate.py --problem <json> --output <csv> [--dry-run]` | Generate a Saltelli sample matrix from a parameter definition. |
| `uv run scripts/sobol/analyze.py --problem <json> --results <csv> --output <json>` | Compute Sobol indices from backtest results. |
| `uv run scripts/sobol/report.py --problem <json> --analysis <json> --results <csv> --output <dir>` | Render sensitivity plots and a text verdict. |

```bash
# 1. Check sample count before committing to a run (N * (2D + 2) samples)
uv run scripts/sobol/generate.py --problem problem.json --output samples.csv --dry-run

# 2. Generate the sample matrix
uv run scripts/sobol/generate.py --problem problem.json --output samples.csv

# 3. Run a backtest per sample row and write results.csv — NO COMMAND EXISTS FOR THIS YET

# 4. Compute Sobol indices
uv run scripts/sobol/analyze.py --problem problem.json --results results.csv --output analysis.json

# 5. Generate plots and summary
uv run scripts/sobol/report.py --problem problem.json --analysis analysis.json \
  --results results.csv --output report/
```

See [scripts/sobol/README.md](../scripts/sobol/README.md) for the `problem.json` schema and how to
read the diagnostics.

---

## Known broken commands

None currently.
