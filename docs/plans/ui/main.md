# UI — main plan

## Context

[ui.md](../../discussions/ui.md) sets the UI's scope: a Data view over the engine's exports, a Studies
view for the backtesting framework's results, and a secondary Config view. Nothing exists yet. Today
`scripts/plot_market_data.py` charts only the retired v1 engine's exports; `data_logger`'s rows
(`Exporter`) have no viewer, and nothing records what a run built or the config it ran.

Iteration 0 has the engine describe what it built, in a run manifest written beside each export and
by `--describe`. The UI is then a TypeScript SPA in a top-level `ui/`, reading the engine's files:
iteration 1 builds the shell and a Data view matching the script over the rows; iteration 2 adds
what the rows carry beyond the script's records; iteration 3 the Config view; iteration 4 the
Studies shell.

This is the **main** doc of a tiered plan: it fixes the iterations and their stages. Each stage's
fine-grained plan is its own doc, approved before that stage is implemented. Do not implement from
this doc.

## Decisions carried in

From [ui.md](../../discussions/ui.md):

- **Separate from the engine.** The UI is not Go; it reads what the engine and the backtesting
  framework write. No code is shared across languages; each side holds to the artifact's format.
- **Three areas:** Data and Studies, the main views; Config, secondary.
- **`data_logger`'s rows only**, written through `Exporter`. Exports of the retired v1 engine stay with
  `scripts/plot_market_data.py`.
- **Parity.** The Data view does at least everything `scripts/plot_market_data.py` does
  ([ui.md](../../discussions/ui.md) § Today, behaviours 1–16).
- **Parsers.** Data enters through one parser per artifact format.
- **Stack.** Vite, React, TypeScript, Tailwind and shadcn/ui, `lightweight-charts` for market charts.
- **The run manifest.** `proto.Manifest{Version, Config, Engine}`: the config as loaded, and what the
  engine built.
  - Only the engine holds what it built: `features.Expand` runs in `data_logger`'s factory, and its
    `Graph` is unexported. `DataLogger.Describe()`, on `reg.Runnable`, returns the whole manifest,
    the config injected by `wire` as `_config`, and `Graph.Describe(st)` the features; streams and universes are described inside the
    former from their exported fields.
  - `config.Load` keeps the bytes it read. Providers and the exporter do not describe themselves.
  - `--describe <path>` writes `eng.Describe()` and exits; `Run` hands it to the exporter
    (`Exporter.Manifest`) before `Init`, which writes it beside the rows on `Close`.
- **Semantics from the manifest.** The UI's feature-type registry holds presentation only; exports
  without a manifest fall back to the values' shape.
- **Studies:** shell and generic renderer only.

## Decisions taken by this plan

- **Protocol changes, planned here.** Iteration 0 adds the description types and `Manifest` at the
  root of `internal/protocol`, and `Manifest(m)` to `Exporter` (`docs/Architecture.md`: protocol
  changes only when planned). Nothing else in `internal/protocol` changes.
- **The description's shape.**
  - `EngineDescription`: `type`, `options` (the engine's parsed options), `lookback`, `stride_ms`,
    `streams`, `universes`, `features`.
  - A stream: `id`, `symbol`, `timeframe`, `provider`, `kind`, `source` (the source's stream ID;
    empty for a direct stream), `period`, `window`.
  - A universe: `name`, `streams` (stream IDs), `pairs` (pairs of stream IDs); universes by name.
  - A feature: `id` (composed), `type`, `variant`, `universe`, `pair`, `lookback`, `value` (`kind`
    `float`, `int` or `struct`, with `fields` for a struct), `deps` (type → composed ID), and
    `streams` or `pairs`; features by ID.
  - Stream and feature IDs, never indices: the stream table's order is internal.
- **`ui/` is its own package.** `ui/package.json`, `pnpm-lock.yaml` committed, pnpm as the package
  manager. Nothing outside `ui/` imports from it, and it reads the repo only through its server.
  `make` targets drive it; `docs/Commands.md` lists them.
- **A read-only local server, as a Vite plugin.** The same plugin serves `vite dev` and
  `vite preview`, bound to localhost:
  - `GET /api/runs`, `/api/manifests`, `/api/studies`: listings with name, size and modification
    time; a run with its start and end parsed from the file name, and its manifest when one sits
    beside it;
  - `GET` of one listed file, streamed;
  - roots fixed to `data/exports/`, `data/studies/` and wherever `--describe` writes, overridable by
    environment; paths outside them rejected;
  - nothing writes.
- **Parsing off the main thread.** A run's JSONL is parsed in a web worker into a columnar model and
  transferred: per stream, `Float64Array`s for time and OHLCV, one per plottable series with `NaN`
  where a row has no value, and one per pair partner of each pair ID. The view reads only the model,
  never rows.
- **Series keys.** A plain feature's series is its composed ID (`rsi_14`); a struct field's is
  `<id>.<field>` (`returns_1.log`); a pair's is the composed ID and the partner's stream ID.
- **The feature-type registry holds presentation**, keyed by base type: placement (price overlay,
  price marker, own pane, shared pane), reference lines, value range, colour hints.
  - A composed ID's type, pair flag and struct fields come from the manifest.
  - Without a manifest, a value falls back by shape: a number to its own pane; an object whose keys
    are all stream IDs of the run, a pair; any other object, a struct with one series per key. A type
    is then matched by the outermost part of the composed ID against registered type names, longest
    first (`engulfing_candle`, `ema_20_s2`).
  - A type without an entry gets its own pane.
  - The script's name regexes are not carried over.
- **Panes by registry, not one oscillator panel.** The script drew every oscillator in one panel,
  squashing RSI (0–100) against z-scores (±3). Each feature goes to the pane its entry names; features
  sharing a scale may share one. RSI keeps 30/70; the script's ±150 bounds belong to no current
  feature and are dropped.
- **A bar at its end on the time axis**: its close rounded up to the second, as the engine assigns
  closes to columns (decided in stage 3).
- **Tests.** Go: unit tests per package and a golden manifest (iteration 0). UI: Vitest for the
  server's path handling, the parsers, the registry and series building, over fixtures cut from a
  real export and its manifest. UI behaviour is accepted by a checklist run by hand per stage; browser
  tests (Playwright) are an open item.

## Structure

Tiered. Stage docs live beside this one, produced iteratively:

- `stage-0a-describe.md` — executed.
- `stage-0b-run-manifest.md` — executed.
- `stage-1-shell.md` — executed.
- `stage-2-runs.md` — executed.
- `stage-3-chart.md` — executed.
- `stage-4-row-series.md` — executed.
- `stage-5-multi-stream.md` — *to plan.*
- `stage-6-config.md` — *to plan.*
- `stage-7-studies.md` — *to plan.*

Ordering: 0b on 0a; 1 on nothing; 2 on 1 and 0b; 3, 4 and 5 each on the one before; 6 on 2; 7 on 2.
Iteration 0 and stage 1 can run in parallel.

```
ui/
  server/          read-only artifact routes (Vite plugin)
  src/
    app/           shell, routes, theme
    sources/       listing and fetching artifacts
    parsers/       one per format: rows, manifest, study; the worker
    model/         RunData, StreamSeries, Manifest, Study
    features/      the feature-type registry
    charts/        lightweight-charts wrappers
    views/         data/, studies/, config/
    components/ui/ shadcn components
    hooks/         shadcn hooks
    lib/           shadcn's cn()
```

## Iteration 0 — the run manifest

**Goal.** The engine describes what it built. `--describe` writes the manifest of a config without
running it; every run writes its manifest beside its rows.

```
config.Load ─▶ cfg (+ raw bytes)
build: instantiate ─▶ wire (_config: cfg.Raw) ─▶ data_logger's factory: features.Expand ─▶ Graph
main:  ├─ --describe <path> ─▶ write eng.Describe(), exit
       └─ eng.Run ─▶ exporter.Manifest(eng.Describe()) ─▶ exporter.Init ─▶ … ─▶ exporter.Close:
                       data_logger_<first>_<last>.jsonl + data_logger_<first>_<last>.manifest.json
```

### Stage 0a — the description and `--describe`

- **Goal:** `DataLogger.Describe()` returns what the engine built, and `--describe` writes the
  manifest.
- **Touches:**
  - `internal/protocol` (new `manifest.go`): `Manifest`, `EngineDescription`, `StreamDescription`,
    `UniverseDescription`, `FeatureDescription`, `ValueDescription`; plain data with `json` tags.
  - `internal/engine/features`: `instance` carries its spec's type and universe; `newGraph` keeps a
    description per composed ID (instances are dropped after binding today); `column` reports its
    value type (reflection on `T`: `float64`, `int`, or a struct's `json` field names);
    `(*Graph).Describe(st)`.
  - `internal/engine/data_logger.go`: `DataLogger` keeps its universes; `Describe()` builds the
    streams and universes from their exported fields and adds `Graph.Describe(e.streams)`, the
    options and the lookback.
  - `internal/registry`: `Runnable` declares `Describe() proto.Manifest`.
  - `internal/config/config.go`: `Config.Raw` (`json:"-"`), the bytes `Load` read.
  - `cmd/main.go`: the `--describe` flag, after `build`; `Makefile`: `describe`.
- **Boundary:** nothing is written by a run; `Exporter` is unchanged.
- **Acceptance:**
  - `Graph.Describe` over an expansion with a dependency chain, a pair feature, a struct value and a
    dependency placed beyond its own universe: every composed ID with its type, variant, universe,
    value kind, dependencies and coordinates;
  - `DataLogger.Describe` over a stream table with direct and derived streams, and universes with
    pairs: sources by ID, universes by name, features by ID;
  - `Load` keeps the file's bytes unchanged;
  - `--describe` over a fixture config in `cmd/testdata/` matches a golden manifest; an invalid config
    reports its errors as `--validate-only` does and writes nothing;
  - `make check` clean; `make validate` unchanged.

### Stage 0b — the run's manifest

- **Goal:** every run writes its manifest beside its rows.
- **Touches:**
  - `internal/protocol/exporter.go`: `Exporter.Manifest(m Manifest)`, storing it; no I/O.
  - `internal/domains/exporter/jsonl_exporter.go`: `Close`, after renaming the rows, writes
    `<engine>_<first>_<last>.manifest.json` beside them when a manifest is stored.
  - `cmd/wire.go`: `_config`; `internal/engine/data_logger.go`: the engine keeps it, `Describe`
    returns it, `Run` hands the exporter `Describe()` before `Init`.
  - `internal/engine/data_logger_test.go`: `recordingExporter.Manifest`, the factory's `_config`.
- **Boundary:** the rows are unchanged.
- **Acceptance:**
  - after `Init`, `Export`s and `Close`, the manifest sits beside the rows under their base name and
    decodes to what was stored;
  - no manifest file without `Manifest`, nor without `Init`;
  - `make run` writes both files; the manifest's composed IDs are those the rows carry;
  - `make check` clean.

### Iteration 0 — done when

- Stages 0a and 0b accepted; `make describe` and every run write a manifest.
- `docs/Commands.md`, `configs/README.md` and `docs/Architecture.md` describe the manifest.

## Iteration 1 — shell and Data view parity

**Goal.** `make ui-dev` opens the UI; the Data view lists the exports and charts any stream of
one with every behaviour of `scripts/plot_market_data.py`.

```
data/exports/*.jsonl + .manifest.json ─▶ server ─▶ sources ─▶ worker: rows, manifest ─▶ RunData ─▶ Data view
                                                              feature-type registry ─┘     panes, controls
```

### Stage 1 — shell

- **Goal:** the `ui/` package builds, lints, tests and opens a styled shell.
- **Touches:** new `ui/` — Vite, React, TypeScript (strict), Tailwind, shadcn/ui, the linter and
  formatter, Vitest; the app shell: a sidebar with Data, Studies and Config, routes to three empty
  views, dark and light themes, dark by default; `Makefile` targets `ui-install`, `ui-dev`,
  `ui-build`, `ui-check` (types, lint, format), `ui-fmt` and `ui-test`; `.gitignore` for `ui/node_modules` and
  `ui/dist`; `docs/Commands.md` § UI.
- **Acceptance:** `make ui-check` and `make ui-test` clean; `make ui-build` produces `ui/dist`;
  `make ui-dev` serves the shell; theme switch kept across reloads.

### Stage 2 — runs

- **Goal:** the UI lists the exports and loads one, with its manifest, into the columnar model.
- **Touches:** `ui/server` (the plugin: runs and their manifests); `ui/src/sources`; `ui/src/parsers`
  (rows, manifest, the worker); `ui/src/model` (`RunData`, `StreamSeries`, `Manifest`);
  `ui/src/features` (the registry's entries for the eight current types: `sma`, `ema`, `rsi`, `vwap`,
  `engulfing_candle`, `returns`, `zscore`, `corr`; the fallback); the Data view's run picker and run
  summary; fixtures; tests.
- **Acceptance:**
  - listing returns only files under the roots, rejecting traversal; a run lists its manifest;
  - rows sorted by time per stream; absent features read `NaN`; struct fields and pair partners
    become their own series;
  - with a manifest, every composed ID's type, pair flag and struct fields come from it; without
    one, the fallback classifies a number, a struct and a pair;
  - the summary shows per stream the date range, row count and features found (behaviour 16);
  - the current export (43,400 rows, 24 MB) parses without blocking the page; its time recorded in
    the stage doc.

### Stage 3 — chart

- **Goal:** the Data view charts one stream with the script's behaviours.
- **Touches:** `ui/src/charts` (the `lightweight-charts` wrapper: panes, series, markers, price lines,
  the navigator); `ui/src/views/data` (stream picker, feature toggles, date range, initial window,
  hover legend); the registry's presentation entries; tests of series building.
- **Acceptance:** each of the script's behaviours 1–16, checked by hand against the same stream
  charted by the script where both apply:
  - candles in the script's colours; overlays on the price pane; `engulfing_candle` as triangles
    beyond the low and high; volume coloured by direction;
  - feature panes with their reference lines; shared time axis;
  - pan on drag, zoom on scroll, y fitted to the visible range;
  - the last 200 bars at open, adjustable, `0` for all; date range filter; a navigator in place of
    the range slider, toggled;
  - series hidden from the legend or the feature list; hover values for every visible series;
  - full viewport, responsive.
- Decided the time convention (a bar at its end) and the `lightweight-charts` attribution (the logo
  and the `NOTICE` text under the chart).

### Iteration 1 — done when

- Stages 1–3 accepted; the Data view replaces `scripts/plot_market_data.py` for `data_logger`'s
  exports.
- `docs/Commands.md` documents running the UI; `docs/Architecture.md` names `ui/` and its boundary.

## Iteration 2 — beyond parity

**Goal.** The Data view shows what the rows hold beyond the script's records: pair results, struct
values, rolling streams, and several streams at once.

### Stage 4 — row series

- **Goal:** pairs, structs and rolling streams drawn as such.
- **Touches:** `ui/src/views/data`, `ui/src/charts`, the registry.
- **Acceptance:** stage 3 already draws a line per pair partner and per struct field, labelled by
  series key and hidden one by one from the legend. Stage 4 names a pair or struct once in the
  legend, then its members, a partner by its stream name with a link opening its stream at the same
  time range; a sparse partner steps; a rolling stream draws every update as lines of its window's
  prices by default, its closed bars as candles a switch away; the highlighted line is named at its
  axis; at most 8 partners per pair are drawn at open, the others picked in the features menu.
- Decided the rolling display, closing [ui.md](../../discussions/ui.md)'s *Derived streams*, and
  that streams open where the last one was left.

### Stage 5 — multi-stream

- **Goal:** compare streams.
- **Touches:** `ui/src/views/data`, `ui/src/charts`.
- **Acceptance:** several streams in a grid with time and crosshair synced; another stream overlaid
  on the price pane, rebased to the first visible bar; the layout (streams, panes, hidden series)
  kept per run across reloads.

### Iteration 2 — done when

- Every series of the current export (`configs/data_logger.json`) can be shown, its pair results
  included, and two streams compared side by side.

## Iteration 3 — Config view

### Stage 6 — config

- **Goal:** what a run, or a described config, ran with and built, readable at a glance.
- **Touches:** `ui/server` (manifests written by `--describe`); `ui/src/views/config`:
  - the config as loaded, a collapsible tree, disabled blocks greyed;
  - summary cards: engine, options, counts of streams, universes, features and pairs;
  - stream topology as a graph: providers → direct streams → derived windows;
  - the feature graph: composed IDs, dependency edges, where each runs;
  - universes: their streams, and their pairs as a matrix;
  - config blocks linked to the built sections by name (provider, universe, feature type);
  - React Flow and an ELK layout; tests.
- **Acceptance:** the manifest of `configs/data_logger.json` (`make describe`) and a run's manifest
  render; every composed ID of the run's rows is in the feature graph; `same_bar`'s seven pairs show
  in its matrix.

## Iteration 4 — Studies shell

### Stage 7 — studies

- **Goal:** the Studies view lists and renders study artifacts, ready for typed renderers.
- **Touches:** the study artifact — `data/studies/<study>/study.json` (type, name, created,
  provenance, dimensions, the data files and charts it declares) and its data files (CSV, JSON);
  `ui/server` (studies); `ui/src/parsers` (study); `ui/src/model` (`Study`); the renderer registry by
  study type; the generic renderer (metadata, provenance, sortable tables, declared charts); a fixture
  study; tests; the artifact's format documented for the Python side.
- **Acceptance:** the fixture lists and renders through the generic renderer; a study of an
  unregistered type renders generically; a test renderer registered for a type replaces it.
- Decides the chart format ([ui.md](../../discussions/ui.md) Open Questions 2).

## Targeted discussion-doc updates (as stages land)

- [ui.md](../../discussions/ui.md): Solution references each stage doc; Open Questions closed as
  stages decide them; WIP per stage.
- [README.md](../../discussions/README.md): the UI row's state.
- [engine.md](../../discussions/engine.md): the engine describes itself; `--describe` (stage 0a);
  the manifest beside the export (stage 0b).
- [features.md](../../discussions/features.md): `Graph.Describe` (stage 0a).
- `docs/Architecture.md`:
  - `internal/protocol`: `Manifest` and the description types (0a); `Exporter.Manifest` (0b);
  - `internal/engine`: `DataLogger.Describe`, `Graph.Describe` (0a);
  - § Exporter: the manifest beside the rows (0b);
  - a UI section — `ui/`, its boundary (reads artifacts through its server, nothing imports it),
    the views (stage 1, extended by stages 6 and 7).
- `docs/Commands.md`: `--describe` and `make describe` (0a); the manifest beside the export (0b);
  § UI (stage 1, extended by stages 2, 6 and 7).
- `configs/README.md`: § Engine, the manifest (0a, 0b).

## Out of scope

- Per-run directories; a Parquet exporter.
- Providers and exporters describing themselves; universes' rules in the description (the embedded
  config holds them).
- Exports of the retired v1 engine; changing or retiring `scripts/plot_market_data.py`.
- A live engine connection.
- Concrete study types; the backtesting framework itself.
- Deployment beyond the local server; authentication.

## Open items to resolve within stages

- Credentials in the embedded config: not resolved by a stage ([ui.md](../../discussions/ui.md)
  Open Questions 3).
- ~~The linter and formatter: ESLint with Prettier, or Biome (stage 1).~~ Biome (stage 1).
- ~~Exact versions, pinned in stage 1.~~ Pinned (stage 1, `saveExact`).
- Columnar formats for large exports (Parquet / Arrow): revisited once an export no longer parses
  comfortably. Stage 2 recorded today's cost: 26 MB in about 150 ms
  ([ui.md](../../discussions/ui.md) Open Questions 1).
- Browser tests (Playwright): whether any stage needs them over the hand-run checklist.
