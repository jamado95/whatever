# Stage 2 — runs (UI, iteration 1)

## Context

[main.md](main.md) stage 2, on [stage 1](stage-1-shell.md) and [stage 0b](stage-0b-run-manifest.md).
The shell exists; nothing reads the repo. This stage serves the engine's exports to the UI, parses
a run's rows and manifest off the main thread into the columnar model, and lets the Data view list
runs, load one and summarise it. Charts are stage 3.

```
data/exports/<engine>_<first>_<last>.jsonl (+ .manifest.json)
  ─▶ server (Vite plugin): GET /api/runs, GET /api/runs/<file>
  ─▶ sources: listRuns() ─▶ Data view: run picker
  ─▶ loadRun(): worker: fetch manifest ─▶ parseManifest; stream rows ─▶ lines ─▶ RowsParser
       ─▶ RunData (Float64Arrays, transferred) ─▶ Data view: run summary
```

What `make run` writes today (`configs/data_logger.json`, 2026-12-14):

- `data_logger_1704067499999_1707067199999.jsonl`: 43,400 rows, 26.1 MB. 10 streams: four with
  10,000 rows (BTCUSDT and ETHUSDT 5m, and their rolling 1h), four with 833 (direct 1h, rolling 1d),
  two with 34 (direct 1d). Rows are in time order per stream.
- Its manifest, 16 KB: 10 streams, one universe (`same_bar`, 7 pairs), 11 composed IDs. Values:
  `float` (8 IDs), `int` (`engulfing_candle`), `struct` (`returns_1`: `simple`, `log`) and a pair
  `float` (`corr_100-returns_1`, keyed by the partner's stream ID).
- Beside them in `data/exports/`: exports of the retired v1 engine (flat records:
  `multi_multi_data_logger_*`, `BTCUSDT_1h_data_logger_*`), `data_logger_v2_*` (rows, no manifest),
  `.html` plots and a stale `.tmp`.

## Decisions

- **Routes.** Only runs this stage; `/api/manifests` and `/api/studies` come with stages 6 and 7.
  - `GET /api/runs`: every `<engine>_<first>_<last>.jsonl` (`first`, `last`: decimal ms) directly
    under the exports root, newest modification first:
    `{name, engine, first, last, size, mtime, format, manifest}`. `manifest` is
    `{name, size, mtime}` of `<base>.manifest.json` when it sits beside the rows, else `null`. Other
    files (`.tmp`, `.html`, other names) are not listed.
  - `format` comes from the file's first line: `rows` when it is an object with a string `stream`
    and an object `features` (`data_logger`'s rows, `data_logger_v2`'s included); `other` otherwise
    (v1 flat records, an empty file). Reads at most 64 KiB per file.
  - `GET /api/runs/<file>`, also `HEAD`: a listed rows file or its manifest, streamed, with
    `Content-Length`, `Content-Type` (`application/x-ndjson`, `application/json`) and
    `Cache-Control: no-store` (a re-run of a config rewrites the same name).
  - Other methods: 405. Other `/api/` paths: 404.
- **Path handling.** `<file>` is decoded once and must be one segment: no `/`, `\` or NUL, and
  neither `.` nor `..`; it must match the rows or manifest pattern. The file's real path (symlinks
  resolved) must sit directly in the root's real path and be a regular file. Anything else: 404, so
  nothing tells a missing file from a refused one.
- **Roots.** The exports root defaults to `data/exports` under the repo root (the directory above
  `ui/`), overridable by `UI_EXPORTS_DIR` (absolute, or relative to the repo root). A missing root
  lists nothing.
- **One plugin, two servers.** `ui/server/artifacts.ts` exports `artifacts()`, a Vite plugin that
  registers its middleware in `configureServer` and `configurePreviewServer`. Vite 8.4.2 installs
  its CORS and host-validation middleware before plugin middleware in both (checked in its source),
  so the routes inherit both: a request with a foreign `Host` (DNS rebinding) gets 403, and no
  cross-origin page can read a response. A `ui-preview` target serves the build the same way.
- **Parsing in a worker that fetches.** The worker fetches the manifest, then streams the rows
  (`fetch` → `TextDecoderStream` → lines), so the 26 MB text never crosses threads. It posts progress
  (bytes read of `Content-Length`) and, at the end, a `RunData` whose arrays' buffers are
  transferred. Loading another run terminates the worker in flight.
- **Pure parsers, tested in Node.** `parsers/lines.ts` (text chunks → lines), `parsers/manifest.ts`
  (`parseManifest`), `parsers/rows.ts` (`RowsParser`: `push(line)`, `finish()`); the worker only
  wires them to `fetch`.
- **Strict parsing.** The engine writes both files; a mismatch is a bug to see, not to smooth over.
  A load fails, naming the line, on:
  - a line that is not JSON, or a row without a string `stream`, `symbol` and `timeframe`, a
    numeric `timestamp` and OHLCV, or an object `features`;
  - a feature value that is not a number or an object of numbers, or a composed ID that is a number
    in one row and an object in another (with or without a manifest);
  - with a manifest: a row's stream or composed ID not in it, or a value of another kind than it
    declares (a number for a `struct` or pair, an object for a `float` or `int`), or a struct field
    or pair partner it does not list.
  - A manifest whose `version` is not 1, or that lacks a field the UI reads, fails the load too. Fields
    the UI does not read are ignored (versioning rule: added fields do not bump the version).
- **The columnar model** (`model/run.ts`):
  - `RunData`: the run's listing entry, its `Manifest` or `null`, its `StreamSeries` (manifest table
    order; first-seen order without one), its `FeatureInfo`s, and the row count and parse time.
  - `FeatureInfo`, per composed ID: its type, pair flag and struct fields, and its
    `FeatureDescription` when a manifest has one. With a manifest, every composed ID it declares;
    without, those the rows hold.
  - `StreamSeries`: `id`, `symbol`, `timeframe`, its `StreamDescription` when a manifest has one,
    `length`, `Float64Array`s `time` (the row's `timestamp`, close time in ms) and `open`, `high`,
    `low`, `close`, `volume`, and its `Series`.
  - `Series`: `feature` (composed ID), `field` or `partner` when it has one, `key`, and `values`, a
    `Float64Array` of the stream's length, `NaN` where the row has no value. `int` values are stored
    as floats.
  - Keys, per main.md: a plain value `rsi_14`; a struct field `returns_1.log`; a pair
    `corr_100-returns_1@ETHUSDT:1h:ethusdt_1h`. `@` appears in neither composed IDs nor stream IDs.
    Code reads `feature`, `field` and `partner`; the key is for lookup only.
  - Rows are sorted by time per stream: a stable sort, only when a stream's rows arrive out of order.
    Duplicate times are kept; stage 3 decides what a chart does with them.
  - A stream of the manifest without rows is kept, with length 0.
- **Semantics.** With a manifest: a composed ID's type, pair flag, value kind and struct fields come
  from it. Without one, per main.md: a number is a plain series; an object is a pair when every key
  across the run's rows is a stream ID of the run, else a struct, one series per key. Classified once
  all rows are read, since a partner's first row can follow its first pair value. Its type is the
  registered type name that is the longest prefix of its outermost variant (the composed ID up to
  its first `-`), followed by `_` or nothing: `engulfing_candle`, `ema_20_s2` → `ema`,
  `zscore_50-rsi_14` → `zscore`. No match: the fallback.
- **The feature-type registry** (`features/registry.ts`): presentation only, per type; stage 3 draws
  from it and may adjust it.

  | Type | Placement | Reference lines | Range |
  |---|---|---|---|
  | `sma`, `ema`, `vwap` | price overlay | | |
  | `engulfing_candle` | price marker | | |
  | `rsi` | pane `rsi` | 30, 70 | 0–100 |
  | `zscore` | pane `zscore` | −2, 0, 2 | |
  | `returns` | pane `returns` | 0 | |
  | `corr` | pane `corr` | 0 | −1–1 |
  | fallback | its own pane | | |

  Features naming the same pane share it (all `rsi` variants in one).
- **The Data view.**
  - A run picker: a table of the `rows` runs (first and last close, engine, size, manifest or not,
    modified), newest first; `other` runs are counted below it, not listed ("N exports in another
    format: see `scripts/plot_market_data.py`").
  - The selected run in the URL, `/data?run=<name>`, so a reload or link reopens it.
  - Loading: progress by bytes; an error names its cause (and the line).
  - The summary: run name, rows, streams, parse time, manifest version or "no manifest: semantics
    from the values"; per stream its ID, symbol, timeframe, kind (and source when derived), first and
    last close, rows and the features found, each with its type and its fields or partners (main.md:
    behaviour 16). Times in UTC to the second, the close timestamp as is; stage 3 decides the time
    convention.
  - shadcn `table`, `badge` and `progress`.
- **No state library.** The listing and the loaded run live in two hooks, `useRuns` and `useRun`,
  the latter keeping the last loaded run in a module cache so leaving and reopening the Data view
  does not parse again.
  - *Alternative:* TanStack Query for the listing and Zustand for the run (ui.md's candidates):
    worth it once several views share loaded artifacts (stage 6).
- **Fixtures** (`ui/src/parsers/__fixtures__/`), cut from today's export:
  `run.jsonl`, its lines 1–40 (cold: `features: {}`, then partly warm) and 5253–5292 (where both ends
  of the 1h pairs carry `corr_100-returns_1`); `run.manifest.json`, its manifest unchanged. Both
  committed (about 70 KB); the manifest embeds `configs/data_logger.json`, which holds no secrets.
  Edge cases use rows written inline in the tests. Tests import the fixtures as `?raw` strings (the
  app project has no Node types), and Biome skips `__fixtures__`, so the manifest stays byte for
  byte the engine's.

## Step 1 — the artifact server

### Changes — `ui/server/` (new)

- `runs.ts`, pure over the file system: `listRuns(root)`; `resolveRunFile(root, name)` → path or
  `null`; the name patterns; the first-line sniff.
- `artifacts.ts`: the plugin; the middleware routing `/api/`; `exportsRoot()` from
  `UI_EXPORTS_DIR` and the repo root (`config.root`'s parent, known at `configResolved`).
- `testdir.ts`: the tests' temp exports directory.

### Changes — `ui/`

- `vite.config.ts`: `artifacts()`; Vitest also runs `server/**/*.test.ts`.
- `tsconfig.node.json`: includes `server`; `allowImportingTsExtensions`. The config's imports
  (`vite.config.ts` → `server/`) carry their `.ts` extension: Vite 8 warns that its native config
  loader, planned as the default, will not resolve extensionless ones.
- `package.json`: nothing new; Node's `fs`, `path` and `stream`.

### Changes — repo root

- `Makefile`: `ui-preview` (`pnpm --dir ui preview`).
- `docs/Commands.md` § UI: `ui-preview`; the exports root and `UI_EXPORTS_DIR`; the routes, in one
  line each.

### Tests — `server/runs.test.ts`, `server/artifacts.test.ts`

Over a temp directory holding a rows export with its manifest, one without, a v1 export, an empty
`.jsonl`, a `.tmp`, an `.html`, a subdirectory, and a symlink to a file outside the root:

- `listRuns`: the four `.jsonl` named as runs, newest first, `first` and `last` parsed; the manifest
  beside the first; `format` `rows` for both row exports, `other` for v1 and the empty file; nothing
  else listed; a missing root lists nothing.
- `resolveRunFile`: listed rows and manifest files resolve; `..`, `.`, `a/b`, `a\b`, `%2F`, `%2e%2e`,
  NUL, an absolute path, an unlisted name, the subdirectory and the symlink do not.
- The middleware, on an `http.Server` on a free port: the listing as JSON; a file streamed with its
  length and type; `HEAD` without a body; 404 for a refused name, 405 for `POST`, 404 for another
  `/api/` path; a non-`/api` path passed on.

### Acceptance

- `make ui-check`, `make ui-test` clean;
- `make ui-dev`, then `curl localhost:5173/api/runs` lists `data/exports`'s runs; the newest rows
  file downloads whole; `curl -H 'Host: evil.test' localhost:5173/api/runs` gets 403;
- `make ui-build && make ui-preview` serves the same listing.

## Step 2 — the model and the parsers

### Changes — `ui/src/`

- `model/manifest.ts`: `Manifest`, `EngineDescription`, `StreamDescription`, `UniverseDescription`,
  `FeatureDescription`, `ValueDescription`, mirroring `internal/protocol/manifest.go` field for field,
  with its JSON names.
- `model/run.ts`: `RunEntry` (the listing's), `RunData`, `StreamSeries`, `Series`, `FeatureInfo`;
  `seriesKey`.
- `parsers/lines.ts`: a splitter over text chunks: lines across chunk boundaries, `\r\n`, a last line
  without `\n`. It returns blank lines; `RowsParser` skips them, counting them for line numbers.
- `parsers/manifest.ts`: `parseManifest(json)`; `ManifestError` names the field.
- `ui/biome.json`: `files.includes` leaves out `**/__fixtures__`.
- `parsers/rows.ts`: `RowsParser`, a column builder per series growing by doubling and back-filled
  with `NaN` when a series first appears; `finish()` classifies (manifest or fallback), sorts where
  needed and trims the arrays.
- `features/registry.ts`: the entries, the fallback, `resolveType(id, manifest)`.
- `parsers/__fixtures__/`: the fixtures.

### Tests

- `lines`: a line split across chunks; `\r\n`; no final newline; blank lines.
- `manifest`: the fixture parses; version 2, a missing `engine.streams`, a feature without `value`
  fail.
- `rows`, over the fixture with its manifest:
  - ten streams in table order, each sorted, lengths per stream as the fixture holds;
  - a stream's first row has `NaN` in every series, and a warm row the exported value;
  - `returns_1.simple` and `returns_1.log`; `corr_100-returns_1` with one series per partner;
  - every composed ID's type, pair flag and fields from the manifest.
- `rows`, the fixture without its manifest: the same series, `returns_1` a struct and
  `corr_100-returns_1` a pair by the fallback, types resolved by name.
- `rows`, inline: an out-of-order stream sorted; a malformed line, a string value, an unknown stream
  and an unknown ID (with a manifest), and an object for a `float`, each failing with its line.
- `registry`: `engulfing_candle`, `ema_20_s2`, `zscore_50-rsi_14`, `corr_100-returns_1`, and an
  unknown `foo_3` falling back.

### Acceptance

`make ui-check`, `make ui-test` clean.

## Step 3 — loading and the Data view

### Changes — `ui/src/`

- `sources/api.ts`: `listRuns()`, `runFileUrl(name)`.
- `parsers/run.worker.ts`: fetch, stream, parse, post progress and the result (buffers transferred)
  or the error. It decodes with `TextDecoder` in streaming mode rather than `TextDecoderStream`, to
  count bytes for the progress.
- `model/run.ts`: `RunData.parseMs` becomes `loadMs`: the worker's time from the first fetch to the
  columns, which is what the summary shows.
- `parsers/loadRun.ts`: starts the worker, reports progress, resolves `RunData`; `abort()`
  terminates it.
- `views/data/useRuns.ts`, `views/data/useRun.ts`: the hooks; the module cache.
- `views/data/RunPicker.tsx`, `views/data/RunSummary.tsx`; `DataPage.tsx` composes them and reads
  `run` from the URL; a name not in the listing says so.
- `views/data/summary.ts`: `streamFeatures`, a stream's series grouped by composed ID;
  `lib/format.ts`: times in UTC, sizes, counts. Both unit-tested.
- `pnpm exec shadcn add table badge progress`.

### Documentation

- `docs/Commands.md` § UI: opening a run (`make run`, then `make ui-dev`, Data).
- `docs/Architecture.md` § UI: the server's routes and roots; parsing in a worker into a columnar
  model.
- [ui.md](../../discussions/ui.md): Solution references this doc; Open Questions 1 (scale), today's
  cost recorded; WIP.
- [main.md](main.md): Structure, stage 2 executed; the stage-2 notes as decided here.
- [README.md](../../discussions/README.md): the UI row.

### Acceptance

`make ui-check`, `make ui-test`, `make ui-build` clean, and by hand in `make ui-dev` with today's
export (`make run`):

- Data lists the runs, newest first, the manifest marked; the v1 exports counted, not listed;
- selecting today's run shows progress, then its summary: 43,400 rows, 10 streams with the counts
  above, 11 composed IDs with their types; `returns_1` with `simple` and `log`; `corr_100-returns_1`
  with its partners on the 5m and 1h streams only;
- the page stays responsive while it loads (the sidebar opens and closes); the load time, recorded
  here;
- `data_logger_v2_*` (no manifest) loads with the same streams and features, "no manifest" shown;
- a reload keeps the run; leaving Data and coming back does not reload it; choosing another run
  while one loads cancels the first.

Load time recorded on 2026-12-14: today's export (43,400 rows, 26 MB) is fetched over the dev server
and parsed in about 150 ms in Node (210 ms on the first of three rounds), the worker's code path
without the worker. The browser figure shows in the summary ("loaded in … ms"); it is recorded here
when the hand checklist runs.

## Out of scope

- Charts, the stream picker and feature toggles (stage 3).
- `/api/manifests` (stage 6), `/api/studies` (stage 7); a live engine source.
- Columnar formats (Parquet, Arrow): today's cost is recorded instead (main.md, open items).
- Reading v1 exports.

## Verification

```bash
# every step
make ui-check
make ui-test
# step 1
make ui-dev
curl -s localhost:5173/api/runs
curl -s -H 'Host: evil.test' -o /dev/null -w '%{http_code}\n' localhost:5173/api/runs
make ui-build && make ui-preview
# step 3, then the checklist in a browser
make run
make ui-dev
```
