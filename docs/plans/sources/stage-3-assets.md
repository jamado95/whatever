# Stage 3 — assets and filtered streams (sources, iteration 2)

## Context

[main.md](main.md) stage 3. Today a data entry's `symbol` and `timeframe` are expanded as their
product, globs are rejected, and nothing checks the data exists until a lane opens its provider: a
missing CSV or an unwritable export directory passes `make validate` and fails the run.

This stage has each provider declare its assets, builds an entry's direct streams from the assets its
filters match, globs included, and has the exporter check its own directory. All of it happens while
the composition root builds, so `--validate-only`, `--describe` and every run go through it.

```
data[i] ──factory, inert──▶ provider ──Assets(), I/O──▶ assets
assets ──DataConfig.Directs, pure──▶ direct streams, warnings, errors
no error in any entry ──▶ proto.NewStreams ──▶ stream table ──per direct stream──▶ providers[i]
engine.exporter ──factory, inert──▶ exporter ──Check(), I/O──▶ writable, or an error
```

Closes the main plan's open items on the flag, on what `--describe` checks, and on a symbol declared at
only some of its entry's timeframes.

## Decisions

- **`symbol` takes globs; `timeframe` stays exact**, `[]proto.Timeframe` as today and as in the rules'
  filters. `derive`'s keys are still checked against it in `Load`.
- **`DataProvider` gains `Assets`:**

  ```go
  // Assets returns the assets the provider can serve, each once, in a stable order. It may do I/O,
  // and needs no Open.
  Assets() ([]Asset, error)
  ```

- **An entry's direct streams are the assets a symbol pattern matches at one of its timeframes**, each
  once, so overlapping patterns collapse. Per symbol pattern:
  - matching nothing at every timeframe of the entry is an error:
    `data[0] (binance).symbol[1]: "NOPEUSDT" matches no asset at [1h]`;
  - matching nothing at some of them is a warning, and the run goes on without those streams:
    `data[0] (binance).symbol[0]: "BTCUSDT" matches no asset at [1d], skipped`;
  - a wildcard is satisfied at a timeframe by one symbol: another symbol it matches elsewhere, absent
    there, is not reported.

  A timeframe is never an error of its own: one without any stream is in its patterns' warnings.
- **The filter is `DataConfig.Directs`**, in `internal/config`, pure. It returns the warnings as
  messages, since `config` holds no logger; the composition root logs them.
- **Any error in a data entry holds back the stream table**, and with it the universes, the providers
  and the engine. A table missing an entry's streams would report references to them as unknown.
  Features, the exporter and the other data entries are still checked in the same pass.
  - A table therefore always comes with every provider, so `wire` checks only that there is one.
  - The cost: universe errors surface once the data entries pass. Stage 4 moves the rules' shape
    checks into `Load`.
- **One provider instance per entry is asked for its assets, then dropped**; it is inert, and lanes
  open the instances built per direct stream. An unregistered type or a factory error is reported there,
  once per entry, before any stream exists.
- **`binance_csv`'s template names both placeholders**, checked by its config's `Validate`: without
  I/O, and naming the cause. This replaces "a template without them declares no assets"
  ([sources.md](../../discussions/sources.md) § Solution).
- **`binance_csv`'s assets are the files its template matches.** One glob per timeframe, the symbol as
  `*`; the symbol is read from the path, and kept only if filling the template with it gives that path
  back. So an asset is declared exactly when `Open` would find its file, and a symbol repeated in the
  template must agree with itself. Files at other timeframes (`4h`) are not matched. A template
  matching no file is an error naming it.
- **Only `binance_csv` lists its assets in this stage.** A CSV provider lists them from its files, an
  API provider from its API; the latter comes later. Until then `binance_historical`'s `Assets` is an
  error, `listing assets is not supported yet`, so from step 2 a data entry on it does not build. No
  checked-in config uses it.
- **The exporter checks its own directory.** `output_dir` is the `jsonl` exporter's option, which no
  other component reads. `Exporter` gains `Check`, and the composition root calls it on the exporter it
  built:

  ```go
  // Check returns why the exporter could not write, if it could not. It may do I/O but writes
  // nothing. The composition root calls it on every run and dry run, before Init.
  Check() error
  ```

  - `jsonl` checks that `output_dir`, or its nearest existing parent when it does not exist, is a
    directory it can create files in. It creates nothing; `Init` still creates the directory.
  - A disabled exporter is not built, so not checked.
  - It uses `syscall.Access`: the engine no longer builds for Windows, natively. Linux, WSL and macOS
    are unaffected.
- **`--validate-only` keeps its name, and `--describe` makes the same checks**: both are one `build`,
  and `TestDescribeInvalidConfig` already holds their errors equal.
- **`exclude` patterns stay out**, an open question in sources.md: `*USDT` is meant to match all 50.
- **Consolidated:**
  - `checkGlob` moves from the rules to `internal/config`, as `CheckGlob`, for both. The rules import it
    as a factory helper, checking options, which is all the core may import `config` for
    (`docs/Architecture.md`); stage 4 moves the rules beside it. `globAny` stays with the rules until
    then: a data entry matches one pattern at a time.
  - `binance_csv` fills its template in one function, `fill`, for `Open` and `Assets`.
- **Removed:**
  - `addProviders`, `addData`'s stream lists per entry and its index lookups;
  - `wire`'s loop over missing providers;
  - `datatest.Sample`'s file map: its provider uses a template.

## Before step 1

Set aside, for the comparisons below:

- `make run`'s export, rows and manifest;
- `make describe` for both checked-in configs.

## Step 1 — `binance_csv` declares its assets

Nothing calls `Assets` yet, so runs do not change.

### Changes — `internal/protocol/provider.go`

`DataProvider.Assets`, as above.

### Changes — `internal/domains/provider`

- `binance_csv.go`:
  - `BinanceCSVConfig.Validate`: after the missing `file`, `'file' must name {symbol} and
    {timeframe}`.
  - `fill(template string, a proto.Asset) string`: the template filled from `a`. `Open` uses it.
  - `Assets()`: per timeframe of `proto.ValidTimeframes()`, the paths matching the cleaned template with
    its own glob characters escaped, the timeframe filled and the symbol as `*`. The symbol's length is
    the path's length beyond the template's literal text, over the times `{symbol}` appears. Paths are
    compared cleaned: `filepath.Glob` drops a leading `./`. No match at any timeframe is
    `no file matches <template>`.
- `binance_historical.go`: `Assets()` returns the error above.

### Changes — `internal/engine/data/datatest/datatest.go`

`Sample` holds one directory, its files `<symbol>-<timeframe>.csv`. `Provider(t)` returns a provider on
that template; its asset parameter goes, since `Open` receives it.

### Tests

- `internal/domains/provider/binance_csv_test.go`:
  - `TestAssets`, over a temp directory: a symbol repeated in the template; one holding `-`
    (`BTC-USD`); a directory and file naming different symbols, and a `4h` file, both left out; a
    leading `./`; `[` in the template's path; no file, an error naming the template.
  - Every asset declared opens.
  - `TestOpenFillsTemplate` loses its `no placeholders` case; `TestOpenOnce` uses a template.
- `internal/domains/provider/binance_historical_test.go`, `TestBinanceCSVRequiresFile`: a file missing
  either placeholder is an error.
- `Assets` on the fakes: `stubProvider` (`cmd/wire_test.go`), `fakeProvider`
  (`internal/engine/data/data_test.go`), `barProvider` (`internal/engine/data_logger_test.go`).
- `cmd/main_test.go`: `dataEntry`'s file becomes `./testdata/{symbol}-{timeframe}.csv`.
  `TestBuildDataLoggerAcceptsDerivations` builds on it. `cmd/instantiate_test.go`'s `y.csv` becomes the
  same path without `./`, which still compares as another option.
- The reference tests call `sample.Provider(t)`.

### Acceptance

- `go test ./...` clean, `TestDataPipelineReference` and `TestFeaturesReference` run, not skipped.
- `make run`'s export equals the set-aside one.
- `make check` clean.

## Step 2 — streams from assets

### Changes — `internal/config`

- `CheckGlob(at, glob string) error`, moved from the rules, its message unchanged.
- `DataConfig.check`: `CheckGlob` on each symbol, in place of `globs are not supported yet`. A repeated
  pattern is still an error.
- `DataConfig.Directs(at string, assets []proto.Asset) (directs []proto.Stream, warnings []string,
  errs []error)`, as decided above, each stream with the entry's name as provider.
- `DataConfig`'s comment: its direct streams are the assets its filters match.

### Changes — `internal/domains/universe/rules.go`

`check` calls `config.CheckGlob`; `checkGlob` goes.

### Changes — `cmd/instantiate.go`

- `addData`, per entry in config order:
  - build its provider and ask for its assets, any error prefixed `data[i] (name).provider`;
  - `Directs`, logging its warnings;
  - a provider declared twice, over the resolved streams, as today.

  With no error, it builds the stream table, then one provider per direct stream, walking the table and
  taking each stream's options from the entry its `Provider` names. It sets `c.streams` and
  `c.providers` together.
- `components`' comments: `streams` is nil when a data entry failed; `providers` has no gaps.

### Changes — `cmd/wire.go`

Dependencies are unresolved when there is no stream table.

### Changes — configs and fixtures

- `configs/all_features_1h.json`: `symbol` becomes `["*USDT"]`.
- `cmd/testdata`: empty files, since only their names are read: `BTCUSDT` at `1m`, `5m`, `1h` and `1d`,
  `ETHUSDT` at `5m` and `1h`.
- `cmd/testdata/describe.json`: the `eth` entry's symbol becomes `ETH*`. The golden's diff is that
  line of the embedded config.

### Tests

- `internal/config/config_test.go`:
  - `TestDataErrors`: the `globs` case becomes an invalid glob.
  - `TestDirects`: a literal and a glob; overlapping patterns, each asset once; a pattern matching
    nothing, an error; one matching at some timeframes, its streams and a warning; a wildcard met by one
    symbol at a timeframe, no warning; assets at other timeframes left out; every error of an entry in
    one pass.
- `internal/domains/universe/rules_test.go`: unchanged, its glob errors included.
- `cmd/instantiate_test.go`, `TestInstantiateData`:
  - `built` also covers a glob;
  - `providers failing`: the same errors, and no table;
  - new: a pattern matching nothing in one entry and a template matching no file in another are both
    reported, with an unregistered feature, and no universe error;
  - new: a pattern missing one timeframe logs its warning and builds the rest.
- `cmd/wire_test.go`: `TestWireStreamWithoutProvider` goes; `data.New` still rejects a missing
  provider, covered by `TestNew`.

### Acceptance

- `go test ./...` clean, the reference tests run, not skipped.
- `make describe`: `data_logger.json`'s manifest equals the set-aside one;
  `all_features_1h.json`'s `engine` does, its 50 streams included, only the embedded config differing.
- `make run`'s export equals the set-aside one.
- With a symbol that has no file, `make validate` and `make run` both fail before the engine starts,
  naming the pattern.
- `go test ./cmd -run TestDescribe -update`, the golden's diff as above.
- `make check` clean.

## Step 3 — the exporter's check

### Changes

- `internal/protocol/exporter.go`: `Exporter.Check`, as above.
- `internal/domains/exporter/jsonl_exporter.go`: `Check`. Its errors name `output_dir` and the
  directory at fault: `output_dir data/exports: data is not writable: permission denied`,
  `output_dir x/y: x is not a directory`.
- `cmd/instantiate.go`, `addExporter`: calls `Check` once built; an error is
  `exporter "jsonl": …`, and leaves `c.exporter` nil, as a factory error does.

### Tests

- `internal/domains/exporter/jsonl_exporter_test.go`, `TestJSONLExporterCheck`: an existing directory; a
  missing one under a writable parent, still missing after; a read-only directory, and a missing one
  under it; a file in the path. The read-only cases skip as root.
- `cmd/instantiate_test.go`: an unwritable directory is reported beside a data entry's error; a disabled
  exporter is not checked.
- `Check` on `recordingExporter` (`internal/engine/data_logger_test.go`).

### Acceptance

- `go test ./...` clean; `make validate` clean on both configs, and creates no `output_dir`.
- `make check` clean.

## Step 4 — documentation

- `docs/Architecture.md`:
  - § Design Rules: factories stay inert; the composition root does the I/O of a build, through
    `Assets()` and `Check()`, on every run and dry run. One provider instance per direct stream, from
    the assets its entry's filters match.
  - `internal/protocol`: `Exporter.Check`.
- `docs/Commands.md`:
  - § Config validation: what it reads (files listed, the export directory checked)
    and that it writes nothing; a data entry's error holds back the universes and the engine; warnings.
  - The flags table and the example's "without connecting to a data source".
- `Makefile`: `validate`'s comment. `cmd/main.go`: `run`'s comment on construction.
- `configs/README.md`:
  - § Data: `symbol`'s globs, exact timeframes, streams as the assets matched, the error and the
    warning, both placeholders required, `binance_historical` not usable yet;
  - the strictness bullets: what a data entry's error holds back;
  - § Engine: `output_dir` checked by `make validate`;
  - § Common errors: the glob row goes; an invalid glob, a pattern matching nothing, a template without
    a placeholder or matching no file, and an unwritable directory come in; the missing-CSV section
    goes.
- [sources.md](../../discussions/sources.md):
  - Decisions: exact timeframes; the error and the warning; `Exporter.Check`;
  - Solution: this doc, the template without placeholders, `binance_historical`'s assets to come;
  - Open Questions: the timeframes and validation items close; `exclude` stays;
  - WIP.
- [config.md](../../discussions/config.md): § Dry run; the decisions on how a data entry's direct
  streams are built and that factories do no I/O, no longer what makes a dry run; the locations table
  (`CheckGlob`, `Directs`, `addProviders`).
- [data-layer.md](../../discussions/data-layer.md) § Contract: `Assets()`; `binance_csv`'s assets, and
  `binance_historical`'s still to come.
- [protocol.md](../../discussions/protocol.md): `Assets` and `Check`; Solution.
- [multi-subscription.md](../../discussions/multi-subscription.md) §3: the validation split.
- [engine.md](../../discussions/engine.md): what `instantiate` builds, and in what order.
- [ui.md](../../discussions/ui.md): `--describe` as a dry run; `cmd` now calls the exporter's `Check`.
- [main.md](main.md): stage 3 implemented, with this doc linked; `Exporter.Check` among the protocol
  changes; the exporter's check moved from `cmd` to the exporter; the warning; `binance_historical`'s
  assets and their `httptest` tests set apart; the open items closed.
- [README.md](../../discussions/README.md): the sources row.

## Out of scope

- Rules on feature entries, and `globAny`, `emptyList` and `checkList` brought together (stage 4).
- `binance_historical`'s assets, from its API.
- `exclude` patterns.
- The lifecycle `binance_csv` and `binance_historical` share (`Close`, the opened and closed flags).
- Checking that an asset has data in the configured window.

## Verification

```bash
# before step 1: set the export and both manifests aside
make run
make describe
make describe CONFIG=configs/all_features_1h.json
# step 1
go test ./...
make run
# step 2
go test ./...
go test ./cmd -run TestDescribe -update
make describe
make describe CONFIG=configs/all_features_1h.json
make run
# step 3
go test ./...
make validate
make validate CONFIG=configs/all_features_1h.json
# every step
make check
```
