# UI

## Topic

A UI for the whole project, outside the Go engine. Three areas:

1. **Data view** — the engine's exported time series: candles, feature results, and later every other
   signal the engine emits. Today the engine emits candles and features only.
2. **Studies view** — the backtesting framework's results: statistics across the dimensions of an
   analysis (a *study*), one visualisation per statistical model. No study exists yet; the view must
   take new study types without reworking the shell.
3. **Config view** (secondary) — the config a run used, and the engine it describes: providers,
   streams, universes, features and their graph, engine and exporter.

Objective of this discussion: the stack, the contract between producers and the UI — the engine's
rows and the run manifest describing what it built — and the Data view's scope, ahead of a tiered
implementation plan.

## Current Understanding

### Today: `scripts/plot_market_data.py`

Reads one export of the retired v1 `data_logger` (flat records; kept for old exports, the Data view
replacing it per `docs/plans/v1-retirement.md`) and writes a standalone Plotly HTML file next to
it. What the Data view must at least match:

| # | Behaviour |
|---|---|
| 1 | Load JSONL, sort by `timestamp` (close time, ms) |
| 2 | `--start` / `--end` date filter |
| 3 | `--indicators`: plot only the named columns |
| 4 | Classify columns by name: overlays (`sma`, `ema`, `ma`, `bb`, `vwap`), oscillators (`rsi`, `macd`, `stoch`, `cci`, `mfi`, `adx`), candle patterns (`*_candle`) |
| 5 | Price panel: candlesticks, up `#26a69a`, down `#ef5350` |
| 6 | Overlays as lines on the price panel, distinct colours |
| 7 | Candle patterns as markers: `1` triangle-up below the low, `-1` triangle-down above the high |
| 8 | One oscillator panel; RSI's 30/70 lines; dotted ±150 bounds |
| 9 | Volume panel, bars coloured by candle direction |
| 10 | Shared time axis across panels |
| 11 | `--window`: open on the last N candles (default 200, `0` = all) |
| 12 | `--rangeslider`: optional range navigator |
| 13 | Drag pans, scroll zooms, y autoscales to the visible range |
| 14 | Dark theme, full viewport, responsive |
| 15 | Legend click hides a series; hover shows values |
| 16 | Title from the symbol; summary of date range, candle count and indicators found |

### What the rows change

`data_logger` writes one row per stream update through `Exporter`
(`docs/plans/features-layer-v2/stage-11-pair-export.md`, as `data_logger_v2` and `ExporterV2`, renamed
by `docs/plans/v1-retirement.md`):

```json
{"stream": "BTCUSDT:1h:btcusdt_1h", "symbol": "BTCUSDT", "timeframe": "1h", "timestamp": 1704430799999,
 "open": 43465.21, "high": 43629.99, "low": 43187.89, "close": 43589.88, "volume": 1790.05634,
 "features": {"returns_1": {"simple": 0.0029, "log": 0.0029}, "rsi_14": 48.39,
              "corr_100-returns_1": {"ETHUSDT:1h:ethusdt_1h": 0.885, "BTCUSDT:1h:derived_BTCUSDT:5m:btcusdt_5m": 1}}}
```

- **Many streams per file**, rows mixed. The script charts the first row's symbol and breaks.
- **Features nested** under `features`, absent until warm (`{}` at the start).
- **Struct values**: `returns_1` is `{simple, log}`, two plottable series.
- **Pair values** keyed by the other stream's ID. Their shape does not tell them from a struct value;
  the stage 11 decision is that consumers know which types are pair features.
- **Composed IDs** carry parameters and dependencies: `ema_20_s2`, `zscore_50-rsi_14`. Type names
  contain `_` (`engulfing_candle`), so the type is not reliably parsed out of an ID.
- **Derived (rolling) streams** emit a row per source bar: the rolling 1h of a 5m stream has a row
  every 5m, each covering the trailing hour.
- **No link to the config.** The file is `data_logger_<start>_<end>.jsonl`; the config that
  produced it is not recorded, and `configs/data_logger.json` changes between runs. Resolved
  universes, pairs and composed IDs exist only inside the engine. The run manifest (Decisions)
  closes this.

Size: the current config's export (BTCUSDT and ETHUSDT, 10 streams, 10,000 frames) is 43,400 rows,
24 MB of JSONL; the largest stream has 10,000 rows. Parsing that in a browser worker is fine. A year
of many symbols is gigabytes, which JSONL does not serve.

### What the engine knows

What a run built is resolved in two places on the way through `build` (`cmd/main.go`):

| What | Built in | Held by |
|---|---|---|
| Raw config | `config.Load` | `cmd` only; never injected |
| Stream table | `instantiate` (`proto.NewStreams`) | `cmd`, and the engine (`_streams`, kept) |
| Resolved universes: streams, pairs | `instantiate` (`addUniverse`) | `cmd`, and the engine (`_universes`, received, not kept) |
| Feature variants (variant IDs) | `instantiate` (`addFeature`) | `cmd`, and the engine (`_features`) |
| Composed IDs, placement (dependencies pulled onto their dependents' streams), dependency edges, value types | `features.Expand`, in `data_logger`'s factory, called from `wire` | the engine only: its `*features.Graph` is unexported |

`cmd` reaches the core only through protocol and the registry, so it cannot run `Expand` or read
the graph. `Expand` sits in the factory so that `--validate-only` covers expansion and binding
(`docs/plans/features-layer-v2`, stage 5). Only the engine holds everything that was built; only
`cmd` holds the config as written.

### Stack options

| Option | For | Against |
|---|---|---|
| **A. Python generating static HTML** (extend the script) | No new toolchain; Plotly parity is free | Not an application: no navigation, shared state or config graphs; one heavy HTML per chart (5 MB today) |
| **B. Python app framework** (Dash, Panel, Streamlit) | Close to the Python research code | Low ceiling on UX and styling; a server process; slow on large series |
| **C. TypeScript SPA** | Best UX; the npm ecosystem for charts, graphs and components; static build | A second toolchain (Node is installed: v24, pnpm) |

With C, producers and the UI meet at **files**: the engine writes run artifacts, the Python
backtesting framework writes study artifacts, and the UI reads both through parsers. No code is
shared across languages, and each side tests against the artifact schema.

Libraries considered for C:

| Concern | Candidate | Note |
|---|---|---|
| Build | Vite + TypeScript, pnpm | |
| UI | React, Tailwind CSS, shadcn/ui (Radix) | Dark and light themes from tokens |
| Market charts | TradingView `lightweight-charts` v5 | Canvas, fast; candles, histograms, lines, markers, price lines, native panes, shared time scale. No range slider (built as a navigator pane). Apache-2.0 with an attribution notice (the default logo link) |
| Study charts | ECharts, Plotly.js, or Vega-Lite | Histograms, heatmaps, box plots, scatter matrices. Vega-Lite lets a Python study emit its own chart specs (Altair) |
| Graphs | React Flow (`@xyflow/react`) + ELK layout | Stream topology, feature graph |
| State | Zustand; TanStack Query for loading | |
| Tests | Vitest (parsers, models); Playwright later | |
| Large data | Apache Arrow / Parquet via DuckDB-WASM | Only when JSONL stops scaling |

### Sketch under option C

```
Go engine ─── run ─────────▶ data/exports/data_logger_<start>_<end>.jsonl ──────────┐
          │                  data/exports/data_logger_<start>_<end>.manifest.json ──┤
          └── --describe ──▶ data/manifests/<config>.manifest.json ─────────────────┼─▶ ui/ local server
Python backtesting ────────▶ data/studies/<study>/… ────────────────────────────────┘    (read-only)
                                                                                              │
                                                                                              ▼
                           sources ─▶ parsers (web worker) ─▶ columnar store ─▶ Data | Studies | Config
```

- **Sources** list runs, manifests and studies and fetch files. A small read-only server (a Vite
  plugin) lists `data/exports/`, `data/studies/` and wherever `--describe` writes (Open Questions).
  A live engine endpoint can be added as another source later.
- **Parsers** turn an artifact into a typed model: per stream, a columnar series (time, OHLCV, and
  one `Float64Array` per plottable series, `NaN` where absent); pair series per pair ID and partner;
  the manifest.
- **Feature presentation registry** (UI side), keyed by feature type: placement (price overlay,
  marker, own pane, shared pane), reference lines (RSI 30/70, z-score ±2, corr ±1), value range.
  Semantics (type, pair or not, struct fields) come from the manifest. It replaces the script's name
  regexes; unknown types default to their own pane.
- **Data view**: stream picker grouped by symbol and timeframe; price pane with overlays and markers;
  feature panes; volume; hover legend; navigator; date range and initial window; feature toggles;
  pair features drawn one line per partner; layout kept per run.
- **Studies view**: a study is a directory with `study.json` (type, name, provenance, dimensions) and
  its data files. A renderer is registered per study type; a generic renderer shows metadata, tables
  and any declared charts.
- **Config view**, from a manifest: the config as loaded, collapsible, disabled blocks greyed, beside
  what was built — summary cards; stream topology (providers → direct streams → derived windows);
  the feature graph (composed IDs, dependency edges, where each runs); universes with their resolved
  streams and pairs. Config blocks and built sections are linked by name (provider, universe,
  feature type).

## Decisions

Taken in the request of 2026-12-05:

- The UI is not written in Go; it is a separate piece that reads what the engine and the backtesting
  framework produce.
- Two main views, Data and Studies, plus a secondary Config view.
- The UI reads `data_logger`'s rows (`Exporter`), the engine's one export. Exports of the retired v1
  engine stay with `scripts/plot_market_data.py`.
- The Data view matches at least every behaviour of `scripts/plot_market_data.py` (table above),
  over the rows.
- Data enters the UI through parsers, one per artifact format.

Taken on 2026-12-05, from the options above:

- **Stack: option C.** A TypeScript SPA — Vite, React, Tailwind and shadcn/ui, `lightweight-charts`
  for market charts — in a top-level `ui/` with its own `package.json`, run through `make` targets.
- **Studies: shell and generic renderer only.** A study artifact schema, a renderer registry by
  study type and a generic renderer. No concrete study type until backtesting produces one.

Taken on 2026-12-07, replacing *No engine change* (2026-12-05: the UI inferring feature semantics
from rows, the Config view showing only a config file the user picks, unresolved):

- **The engine describes what it built, in a run manifest.**
  - `proto.Manifest{Version, Config, Engine}`: the config as loaded, and the engine's description.
    The description types are plain data at the root of `internal/protocol` (`feature` imports the
    root, so the root cannot hold a `feature` type).
  - Two `Describe` methods. `DataLogger.Describe()`, declared on `reg.Runnable`, returns the
    whole manifest, pure: `Version`, the config, and the engine section — its options (`limit`, `pacer`),
    the lookback, the stride, the streams, the universes and the features.
    `Graph.Describe(st)` returns the features: per composed ID, its type, variant, universe, pair or
    not, lookback, value kind (`float`, `int`, or a struct with its `json` field names), its
    dependencies' composed IDs by type, and the streams or pairs it runs on, as stream IDs.
  - Streams and universes are described inside `DataLogger.Describe()` from their exported fields
    (`Streams.All`, `Stride`; `Universe.Index`, `Pairs`, the name as the map key). The engine keeps
    the `_universes` it already receives. `Streams` and `Universe` get no methods.
  - Providers and the exporter do not describe themselves: the config holds their options.
  - The engine's instance ID is left out: it changes per build.
- **The config is embedded as loaded.** `config.Load` keeps the bytes it read; no second read.
  `wire` injects them into the engine as `_config`, which the engine keeps for `Describe`.
- **The engine hands out its manifest** (2026-12-07, stage 0b, replacing `main` adding the config and
  handing the manifest to the exporter):
  - `--describe <path>` writes `eng.Describe()` to a file and exits: a dry run, as `--validate-only`.
    An invalid config writes nothing. `make describe` writes
    `data/manifests/<config stem>.manifest.json`.
  - `Run` hands its exporter `Describe()` before `Init`: `Exporter.Manifest(m)` stores it, with no
    I/O; `JSONLExporter.Close`, which names the rows, writes `<engine>_<first>_<last>.manifest.json`
    beside them. A run that reaches `Close` leaves both files; one killed hard leaves neither, as the
    rows today. `cmd` does not touch the exporter.
- **Alternatives rejected:**
  - Describing at the end of `instantiate`: the feature graph does not exist yet.
  - Describing in `wire`: it does not see `instantiate`'s errors, so it can describe a config `build`
    rejects.
  - Referencing the config by file name (`<config>_<start>_<end>`): the UI would show today's file,
    not the run's.
  - Injecting the config into the exporter: the engine already holds it and its exporter.
  - `main` joining the config and the description, handing the exporter the manifest: `build` would
    return the exporter, and `Describe` would return a manifest missing its config.
  - `Describe` handing the exporter the manifest: a query with a side effect, and a run's manifest
    depending on `main` calling it before `Run`.
- **The manifest embeds the config, not its path.**
- **Versioning.** `Version` starts at 1 and is bumped when a reader of the previous version would
  misread a manifest: a field removed, renamed or changing meaning. Added fields do not bump it.
- **The UI reads semantics from the manifest.** Feature types, pair or not and struct fields come
  from it; the UI's registry holds presentation only. Exports without a manifest fall back to the
  values' shape.
- **Tiered plan, five iterations**, under `docs/plans/ui/`: the engine manifest (iteration 0); shell
  and Data view parity; beyond parity; Config view; Studies shell.

Taken on 2026-12-14, in stage 3 (closing *Bar time*):

- **A bar is drawn at its end**: its close rounded up to the second (`…:04:59.999` → `…:05:00`),
  the boundary the engine assigns a close to (`Streams.Column`). A value sits where it became known,
  so streams of different timeframes on one axis (stage 5) show nothing early. Daily bars are
  labelled with the next day. The run picker and summary show closes the same way. Rejected: open
  time, the charting convention, which draws a higher timeframe's value before it was known.
- **Attribution.** `lightweight-charts`' TradingView logo stays on the chart (the link), and a line
  under it carries the `NOTICE` text, which the npm package does not ship.
- **Panes by the registry**, in its order, then a pane per composed ID of a type without an entry;
  volume last. Struct fields and pair partners are lines of their own.
- **Colours.** Candles and volume in the script's `#26a69a` and `#ef5350`. Lines from a palette
  checked for colour-blind separation in both themes (the script's fails it); price overlays leave
  out the hues near the candles'. A series keeps its colour when others are toggled.

Taken on 2026-12-16 to 2026-12-18, in stage 4 (closing *Derived streams*):

- **A rolling stream has two displays**, a `Closed bars` switch apart. Every update, the default:
  every row, its price as lines (the close; the open in long dashes, in the close's colour; the
  window's high and low thin and muted). Closed bars: the rows ending on the stream's timeframe, in
  UTC, as candles. Overlapping candles are dropped. Rejected as the default: closed bars, which leave
  out 11 rows of 12 and most signals.
- **Streams open where the last one was left**, replacing *a new stream opens on its window*: the
  visible time range is kept when the new stream has 20 to 2,000 bars in it, else the bars-at-open
  count ending there.
- **The highlighted line is named at its pane's axis**, with its value, in its colour: the line
  pointed at in the chart or in the legend. The crosshair's price label is hidden meanwhile.
  Rejected: every line of a pane named (a feature pane fits 4 labels).
- **At most 8 partners per pair at open**, the line palette's length, in stream-table order; the
  others are picked in the features menu, listed by their value at the legend's bar. Past a
  palette's end, lines change stroke: solid, dashed, dotted. A pair or struct is named once in the
  legend; a partner links to its stream. Rejected: the 8 strongest, as the UI cannot say what strong
  means for a pair type it does not know.

## Solution

Main plan: `docs/plans/ui/main.md`. Executed stages: `docs/plans/ui/stage-0a-describe.md` (the
description types and `Manifest` in `internal/protocol`, `Graph.Describe`, `DataLogger.Describe` on
`reg.Runnable`, `Config.Raw`, `--describe <path>` and `make describe`),
`docs/plans/ui/stage-0b-run-manifest.md` (`Manifest.Encode`, the one encoding; `Exporter.Manifest`,
the JSONL exporter writing the manifest beside the rows; the config injected into the engine as
`_config`, `Describe` returning the whole manifest, `Run` handing it to the exporter). Iteration 0
is done. `docs/plans/ui/stage-1-shell.md` (the `ui/` package: TypeScript 7, Biome, Vitest, exact
pins; shadcn/ui's Nova preset on Radix; the shell, its three empty views and the theme; the `ui-*`
make targets). `docs/plans/ui/stage-2-runs.md` (the artifact server, `/api/runs`; strict parsers in
a worker into per-stream columns; the feature-type registry; the Data view's run picker and
summary). `docs/plans/ui/stage-3-chart.md` (one stream charted with `lightweight-charts`: panes by
the registry, a hover legend, feature toggles, date range, bars at open, a navigator; the time
convention). `docs/plans/ui/stage-4-row-series.md` (rolling streams as lines of every update or as
closed bars; the range kept across streams; pairs and structs named once, partners linked, sparse
ones stepped; the highlighted line named at its axis; at most 8 partners at open, picked in the
features menu).

## Open Questions

1. **Scale.** JSONL in a worker for now. When to move to a columnar format (Parquet / Arrow), and who
   converts: an engine-side Parquet exporter, a Python script, or DuckDB-WASM in the browser.
   Today's cost (stage 2): `configs/data_logger.json`'s export, 43,400 rows and 26 MB, is fetched and
   parsed in about 150 ms (Node, over the dev server); the columns take about 1.5 MB per 10,000-row
   stream.
2. **Studies' chart format.** What the generic renderer draws from: declared Vega-Lite specs (a
   Python study can emit them with Altair) or the UI's own chart descriptors.
3. **Credentials.** The manifest copies the config verbatim into `data/exports/`. No config holds
   secrets today; one with a provider's API keys would put them in every export.
4. **Live engine.** Out of scope now; the source abstraction leaves room for a live endpoint.

## WIP

- 2026-12-05: discussion opened; stack, engine boundary, Studies scope and plan structure decided;
  main plan drafted.
- 2026-12-07: rebased on the v1 retirement (`data_logger`, `Exporter`); the run manifest decided,
  replacing *No engine change*; iteration 0 added to the main plan.
- 2026-12-07: stage 0a planned and executed: `Describe` on `reg.Runnable` returning the manifest,
  `--describe <path>`, the config embedded without its path, the versioning rule.
- 2026-12-07: stage 0b executed: every run writes its manifest beside its rows; one encoding,
  `Manifest.Encode`, for both writers. Iteration 0 done; next, stage 1 (the `ui/` shell).
- 2026-12-14: stage 1 planned and executed: Biome over ESLint (`typescript-eslint` stops at
  TypeScript 6.0), TypeScript 7; shadcn's Nova preset, Geist bundled; React Router. Next, stage 2
  (runs).
- 2026-12-14: stage 2 planned and executed: `/api/runs` behind Vite's host check; strict parsing
  (a row disagreeing with its manifest fails the load, naming the line); v1 exports counted, not
  listed. Next, stage 3 (the chart).
- 2026-12-14: stage 3 planned and executed: bars at their end; panes by the registry; a validated
  palette; the navigator built as a second chart. Iteration 1 is done once the stage's hand
  checklist passes in a browser (not yet run). Next, stage 4 (row series).
- 2026-12-16 to 2026-12-18: stage 4 planned and executed: rolling streams as lines by default, closed
  bars a switch away; the range kept across streams; the axis label; many partners, from
  `configs/all_features_1h.json`'s 49. Next, stage 5 (multi-stream).

## Resources

- `scripts/plot_market_data.py`, `docs/plans/simple-python-viz-script.md` — the script.
- `docs/plans/features-layer-v2/stage-11-pair-export.md` — the row; `docs/plans/v1-retirement.md` — the
  renames.
- `configs/README.md` — the config schema, stream IDs, composed IDs, universes.
- `cmd/main.go`, `cmd/instantiate.go`, `cmd/wire.go` — `build`; `internal/engine/data_logger.go` —
  the factory calling `features.Expand`; `internal/engine/features/expand.go`, `graph.go` — what the
  graph holds.
- `docs/Backtesting.md`, `scripts/sobol/` — what studies will hold.
- [[features]], [[data-layer-v2]], [[config]], [[engine]].
