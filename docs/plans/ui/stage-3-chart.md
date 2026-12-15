# Stage 3 — chart (UI, iteration 1)

## Context

[main.md](main.md) stage 3, on [stage 2](stage-2-runs.md). The Data view lists runs, loads one into
the columnar model (`RunData`: per stream, `Float64Array`s for time, OHLCV and each series) and
summarises it. Nothing is drawn. This stage charts one stream of a loaded run with every behaviour
of `scripts/plot_market_data.py` ([ui.md](../../discussions/ui.md) § Today, behaviours 1–16), and
settles the time convention and the `lightweight-charts` attribution (ui.md Open Questions 3).

```
RunData ─▶ streamLayout(stream, features, enabled)       views/data/layout.ts (registry → panes)
        ─▶ ChartSpec: panes ─▶ series (candles, lines, histogram), markers, reference lines
        ─▶ <Chart>  lightweight-charts: one pane per PaneSpec, shared time scale   charts/
        ─▶ <Legend> values at the crosshair, click to hide       <Navigator> the whole range, a window
```

Today's export (`make run`, `configs/data_logger.json`): 10 streams, each strictly ascending in
time with no repeated timestamp; close times end in `999` ms. Per stream, up to 11 composed IDs:
overlays `ema_20_s2`, `ema_50_s2`, `vwap_20`, `vwap_50` (prices, about 2,200 to 48,000);
`engulfing_candle` (`-1`, `0`, `1`); `rsi_14`, `rsi_21` (3 to 98); `zscore_50-rsi_14`,
`zscore_50-rsi_21` (about ±4.5); `returns_1` (`simple`, `log`, about ±0.12); `corr_100-returns_1`
(0.12 to 1, one series per partner).

`lightweight-charts` 5.4.0 (2026-12-09, Apache-2.0, one dependency, `fancy-canvas`), read from its
typings:

- `createChart(el, { autoSize })`; `addSeries(CandlestickSeries | LineSeries | HistogramSeries,
  options, paneIndex)`; panes share the time scale, with `setStretchFactor` and, since 5.4,
  `setVisible`.
- Time is `UTCTimestamp`, in **seconds**. `setData` takes data ordered by time; a
  `WhitespaceData` (`{ time }`) leaves a gap.
- Markers come from the `createSeriesMarkers(series, markers)` plugin. Shapes are `circle`,
  `square`, `arrowUp` and `arrowDown` (no triangles); positions are `aboveBar` and `belowBar`.
- `createPriceLine({ price, color, lineStyle, axisLabelVisible })`, per series.
- `subscribeCrosshairMove` gives `time`, `logical` and `seriesData`. The time scale has
  `setVisibleLogicalRange`, `getVisibleRange`, `subscribeVisibleLogicalRangeChange` and
  `coordinateToLogical`.
- Defaults: drag pans, the wheel zooms, and the price scale's `autoScale` fits the visible range.
  `layout.attributionLogo` is on by default.
- No range slider or navigator, in the package or its plugins.

## Decisions

- **Time: the bar's end.** A row is drawn at `ceil(timestamp / 1000)` seconds: its close rounded up
  to the second, the boundary that closes the bar (`…:04:59.999` → `…:05:00`). This is the column
  the engine assigns a close to (`Streams.Column`, a ceiling division). A value sits where it became
  known, so stage 5's streams of different timeframes on one axis show nothing early.
  - One convention everywhere: the summary's and the picker's first and last close switch to it
    (`formatClose`), and the date filter reads it.
  - Cost: a daily bar closing at `Jan 1 23:59:59.999` is drawn and labelled at `Jan 2 00:00`.
  - *Alternative:* open time (`close + 1 ms − timeframe`), the charting convention: daily bars
    labelled by their date, but a higher timeframe's value drawn a bar before it was known, and the
    timeframe's length parsed from its name.
- **Attribution.** The main chart keeps `lightweight-charts`' default logo, which links to
  TradingView; the library's docs name it as meeting the licence's linking requirement. The
  navigator, a second chart on the same page, turns its own off.
  - The README also asks for the `NOTICE` file's attribution notice on the page. The npm package
    does not ship `NOTICE`; the repository's, at tag `v5.4.0`, reads "TradingView Lightweight
    Charts™ / Copyright (c) 2025 TradingView, Inc." with the link. A muted line under the chart
    carries it (recorded on install, in place of stopping).
- **One stream per chart; the chart takes the view.**
  - `/data?run=<name>&stream=<id>` shows the chart. A toolbar on top holds: the way back to the run,
    the title, which is also the stream select, grouped by symbol, the date range, the
    bars at open, the features menu and the navigator switch. The chart fills the rest of the view
    and resizes with it (`autoSize`).
  - `/data?run=<name>` keeps stage 2's picker and summary. Each stream ID in the summary opens its
    chart.
  - A reload or a link reopens the same stream. The date range, bars at open, features, hidden
    series and the navigator are view state, reset when the stream changes.
  - **Stream names** (2026-12-15, after review): symbol and timeframe, then tags only where they say
    something. A rolling stream has `rolling <source timeframe>` (`BTCUSDT 1h` `rolling 5m`), its
    source ID on hover; a direct stream has none. The provider is a tag only when two streams would
    read the same without it. Without a manifest, the source is read from the stream ID
    (`derived_<source ID>`). The title, the select and the summary's Kind column share it
    (`model/streamName.ts`, `views/data/StreamTags.tsx`).
  - **The summary's features** (2026-12-15, after review) are one chip per type with its variants
    (`ema 20_s2 50_s2`, `rsi 14 21`), flowing along the row, so that rows come out close in height:
    streams differ less in types than in composed IDs. A variant shows its fields, or how many
    pairs; its composed ID and partners' names are on hover (`groupByType`, `nameText`).
  - **The run picker's manifest column** (2026-12-15, after review) is gone: every new run has a
    manifest, so a run without one carries a `no manifest` tag beside its name instead.
- **Panes by the registry** (stage 2's table), top to bottom:
  - price: candles, overlays and markers;
  - one pane per registry `pane`, in the registry's order (`rsi`, `zscore`, `returns`, `corr`; all
    `rsi` variants share `rsi`). Feature order is no guide, since the manifest lists composed IDs
    alphabetically;
  - then a pane per composed ID whose type has no entry, in feature order;
  - volume.
  - Stretch factors: price 3, every other pane 1.
  - *Alternative:* one shared oscillator pane, as the script. main.md already rejected it.
- **Every series is drawn.** Struct fields (`returns_1.simple`, `returns_1.log`) and pair partners
  (`corr_100-returns_1@<partner>`) are lines in their type's pane, each labelled by its series key.
  - Stage 4 keeps: partner labels by symbol and timeframe, opening a partner's stream, and the
    rolling-stream display. Until then a rolling stream draws a candle per row, overlapping.
  - *Alternative:* leave struct and pair features out until stage 4. The chart would then hide data
    the summary lists.
- **Colours** (checked with the palette validator, both themes):
  - candles `#26a69a` up and `#ef5350` down, as the script; volume bars the same at 0.7 opacity,
    by `close ≥ open`;
  - lines from an 8-hue categorical palette with light and dark steps, assigned in a fixed order
    per pane;
    - price overlays use blue, orange, violet, yellow, magenta, leaving out the hues near the
      candles' (aqua, green, red);
    - a series keeps its colour by its position among all of the stream's series in that pane, so
      toggling never repaints the others.
    - The script's palette fails the colour-blind check (its green and orange are ΔE 0.7 apart
      for protanopes) and is not carried over.
  - Reference lines are 1 px, dashed, in the muted text colour, axis labels off. The script drew
    RSI's lines red and green.
  - Chart chrome (background, text, grid, crosshair, pane separators) comes from a chart theme per
    app theme, as hex values: `lightweight-charts` is not given CSS variables (the app's are
    `oklch()`). The background is transparent over the app's.
- **Markers.** `engulfing_candle` `1` draws `arrowUp` below the bar in the up colour; `-1` draws
  `arrowDown` above it in the down colour; `0` and gaps draw nothing. The library has no triangles,
  and the script's lime marker matched nothing else on the chart.
- **Reference lines and ranges** from the registry. Lines hang on every series of a type that
  declares them; with every such series hidden they go too. A type with a `range` (`rsi` 0–100,
  `corr` −1–1) keeps its pane at that range (`autoscaleInfoProvider`). Every other pane fits the
  visible range.
- **Values.**
  - Axis labels and legend values use a significant-digits formatter (`formatValue`), readable from
    returns near `1e-3` to prices near `5e4`: price panes as prices, feature panes to 4 significant
    digits.
  - A gap shows `—`.
  - The crosshair's time label is the bar's end in UTC, to the second.
- **Legend** inside each pane, at its top left (2026-12-15, after review; it was above the chart, one
  row per pane): each series with a short stroke of its colour, its label and its value. Text stays
  in text colours; the pointer passes through to the chart, except on a series' name. Feature and
  volume panes keep their top 28% clear for it.
  - A pair's partner is labelled by its stream name (`corr_100-returns_1 ETHUSDT 1h rolling 5m`),
    its series key on hover. This part of stage 4 is done here.
  - The price pane shows the bar's time, O, H, L, C and the marker (`bullish`, `bearish` or `—`). The volume pane
    shows the volume.
  - Values are at the crosshair's bar, or the last bar in view when the pointer is off the chart.
  - Clicking a series hides it: the line hides, the markers clear. Clicking again shows it.
  - A pane whose series are all hidden collapses, volume included, and the others share its height
    (`IPaneApi.setVisible`; 2026-12-15, after review). Its series move to a `Hidden` row above the
    chart, to bring it back at the size it had. The price pane always shows.
- **Features menu** (behaviour 3): the stream's composed IDs grouped by pane, each with a checkbox,
  plus volume. An unchecked feature is not built; a pane left without series goes. The legend hides
  single series of the features built.
- **Range** (behaviours 2, 11, 12):
  - From and To in UTC, `YYYY-MM-DD` or `YYYY-MM-DD HH:MM[:SS]`, inclusive, on the bar's end, as the
    script's `--start` and `--end`. A bad date is shown at its input and not applied.
  - Bars at open: default 200, `0` for all. It applies when the chart is built and when changed.
  - The navigator: a second, short chart below, closes over the filtered range, scroll and zoom off,
    under a window showing the main chart's visible range. Dragging the window pans; dragging its
    edges resizes it; a click elsewhere centres it there. Off by default, as the script's
    `--rangeslider`.
    - *Alternative:* a two-thumb slider without the close line. Simpler, but it does not show where
      to go.
- **Rebuilds.** Changing the features or the date range rebuilds the chart. The visible time range
  is kept if it still meets the data; otherwise the bars-at-open window applies. A new stream mounts
  a new chart, opening on its window (a 5m stream's range would show a daily stream one bar wide).
  The theme and hidden series apply in place, without a rebuild.
- **Strict.** A stream whose times are not strictly increasing after stage 2's sort shows an error
  naming the first repeated time, not a chart: an engine bug to see. Today's export has none. A
  stream without rows says so.
- **Pure building, tested in Node.**
  - `charts/data.ts` turns columns into the library's data.
  - `views/data/layout.ts` turns a stream, its features and the registry into a `ChartSpec`.
  - The components (`charts/Chart.tsx`, `charts/Navigator.tsx`, `views/data/*`) only apply a spec
    and report the crosshair and visible range. They are accepted by hand.
- **Still no state library.**

## Step 1 — series building and the time convention

### Changes — `ui/`

- `pnpm --dir ui add lightweight-charts@5.4.0` (exact, `saveExact`); read its `NOTICE`.
- `src/charts/time.ts`: `barTime(closeMs)`, the bar's end in seconds as `UTCTimestamp`.
- `src/charts/spec.ts`: the types.
  - `ChartSpec { panes }`.
  - `PaneSpec { id, title, stretch, range?, lines, series }`.
  - `SeriesSpec`: `candles`, `line` or `histogram`, each with `key`, `label`, `color` and its data;
    and `markers`, attached to the candles, with `key`, `label` and its markers.
- `src/charts/data.ts`:
  - `timeSlice(time, from?, to?)`: `[i0, i1)` by binary search on the bar's end.
  - `checkAscending(time)`: the first repeated or decreasing time, or none.
  - `candleData`, `volumeData(up, down)` and `lineData` (`NaN` → whitespace) over a slice.
  - `markerData(time, values, colors)`: `±1` → arrows.
  - `initialRange(n, bars)`: the logical range of the last `bars` bars; all bars when `bars` is 0
    or more than `n`.
- `src/charts/theme.ts`: the chart theme per app theme (chrome, candle and volume colours) and the
  two palettes, line and price overlay, each in light and dark steps.
- `src/views/data/layout.ts`: `streamLayout(stream, features, { off, volume, from, to })` →
  `ChartSpec`, per the decisions: panes by the registry, colours by position among all of the pane's
  series, reference lines and ranges. `off` names the composed IDs left out, so that all are on by
  default. `featureGroups(stream, features)`: the composed IDs by pane, for the features menu.
  `LayoutError`: no rows, or two rows on one bar.
- `src/lib/format.ts`:
  - `formatClose(closeMs)`: the bar's end, UTC, to the second;
  - `formatValue(v, digits)`; `formatPrice(v)`: cents, or 4 significant digits below 1;
  - `parseUtc(text)`: `YYYY-MM-DD[ HH:MM[:SS]]` → ms, or `null`.
- `src/views/data/RunPicker.tsx` and `RunSummary.tsx`: first and last close through `formatClose`.

### Tests

- `time`: `…999` → the next second; an exact second stays; today's first close
  (`1704067499999`) → `1704067500`.
- `data`:
  - a slice at, inside and beyond both ends, empty;
  - a repeated and a decreasing time are found;
  - a gap becomes whitespace;
  - volume is coloured by `close ≥ open` (equal is up);
  - markers: `1` up below, `-1` down above, `0` and `NaN` none;
  - `initialRange` for 200 of 10,000, for 0, and for more bars than rows.
- `layout`, over stage 2's fixture with its manifest:
  - BTCUSDT 5m: panes price, `rsi`, `zscore`, `returns`, `corr`, volume;
  - its overlays in the overlay palette's order;
  - `engulfing_candle` as markers;
  - `rsi` with lines 30 and 70 and range 0–100;
  - `returns` with `simple` and `log`;
  - `corr` with one line per partner;
  - unchecking `rsi_14` keeps `rsi_21`'s colour, and unchecking both drops the `rsi` pane;
  - a type without an entry (inline stream) in its own pane;
  - without the manifest, the same panes.
- `format`: `formatClose`; `formatValue` at `1e-3`, `1` and `5e4`, and `NaN`; `parseUtc` for a
  date, a date and time, with and without seconds, and bad input.

### Acceptance

`make ui-check` and `make ui-test` clean.

## Step 2 — the chart and its legend

### Changes — `ui/src/`

- `pnpm exec shadcn add select dropdown-menu`.
- `charts/Chart.tsx`: owns one `IChartApi`.
  - Builds panes, series, price lines and markers from a `ChartSpec`; rebuilds when it changes,
    keeping the visible time range per the decisions.
  - Applies the chart theme and the hidden series in place.
  - Reports the crosshair's bar index and the visible logical range.
  - Removes the chart on unmount (StrictMode safe).
- `views/data/StreamView.tsx`: the toolbar (back, title, stream select, features menu), the legend
  and the chart; the bars-at-open window, fixed at 200 in this step.
- `views/data/Legend.tsx`: per the decisions.
- `views/data/FeatureMenu.tsx`: shadcn `dropdown-menu` checkbox items.
- `views/data/DataPage.tsx`: `stream` in the URL opens `StreamView`, loaded lazily: the chart view
  and `lightweight-charts` (245 kB) ship as their own chunk, keeping the main chunk under Vite's
  500 kB warning.
- `views/data/RunSummary.tsx`: stream IDs open their chart.

### Acceptance

`make ui-check`, `make ui-test` and `make ui-build` clean. By hand in `make ui-dev`, on today's
export:

- BTCUSDT 5m opens on its last 200 bars;
- candles, four overlays, engulfing arrows, panes `rsi`, `zscore`, `returns` and `corr`, and volume
  last, on one time axis;
- drag pans, the wheel zooms, y fits the visible bars; `rsi` and `corr` stay at their ranges;
- the legend follows the crosshair; a click hides and shows a series;
- the features menu drops a feature and an emptied pane;
- switching to a 1d stream and to a rolling stream works;
- light and dark themes both read;
- the TradingView logo shows.

## Step 3 — range, navigator and documentation

### Changes — `ui/src/`

- `pnpm exec shadcn add switch`.
- `views/data/StreamView.tsx`: From and To inputs, the bars-at-open input and the navigator switch.
- `charts/Navigator.tsx`: per the decisions; bound to the main chart's time scale through
  `Chart`'s visible range.
- `charts/window.ts`: the window's drag maths (`dragWindow`, `centreWindow`), pure and
  unit-tested: a move keeps the width within the bars; an edge stops two bars short of the other.
- `StreamView`'s fields apply on Enter or on leaving them; a range without bars says so in place of
  the chart.

### Documentation

- `docs/Architecture.md` § UI: `ui/src/charts` (the wrapper, specs built by the views), and the
  time convention.
- `docs/Commands.md` § UI: opening a stream's chart.
- [ui.md](../../discussions/ui.md):
  - Decisions: the time convention, attribution, panes by the registry, the palette;
  - Open Questions 3 removed;
  - Solution references this doc; WIP.
- [main.md](main.md):
  - the stage 3 Structure entry marked executed;
  - "Close time on the time axis until stage 3 decides" replaced by the convention;
  - stage 4's acceptance trimmed to what it keeps (partner labels, opening a partner's stream,
    rolling display);
  - iteration 1 done when the checklist passes.
- [README.md](../../discussions/README.md): the UI row.

### Acceptance

`make ui-check`, `make ui-test` and `make ui-build` clean. By hand in `make ui-dev` on today's
export, beside the script's plot of a v1 export (`data/exports/BTCUSDT_1h_data_logger_*.html`).
The script cannot read the rows, so it is compared for look and behaviour:

| # | Behaviour | Checked |
|---|---|---|
| 1 | sorted by time | stage 2; the strict check |
| 2 | date filter | From and To trim the chart; a bad date is refused |
| 3 | chosen indicators | the features menu |
| 4 | classification | panes and placement by the registry |
| 5 | candles | the script's colours |
| 6 | overlays | distinct colours on the price pane |
| 7 | pattern markers | arrows beyond the low and the high |
| 8 | oscillator panes | one per type; RSI 30/70 (±150 dropped, main.md) |
| 9 | volume | bars coloured by direction |
| 10 | shared time axis | panes pan and zoom together |
| 11 | window | 200 at open, adjustable, `0` all |
| 12 | range navigator | toggled; the window pans, resizes, centres |
| 13 | pan, zoom, y fit | drag, wheel, visible-range fit |
| 14 | theme, viewport | dark and light; fills the view; resizes |
| 15 | legend, hover | click hides; every visible series has its value |
| 16 | title, summary | symbol in the toolbar; the run summary |

## Out of scope

- Several streams on one chart; layout kept per run (stage 5).
- Opening a partner's stream, rolling-stream display
  (stage 4).
- Drawing tools; browser tests (Playwright, main.md open item).

## Verification

```bash
# every step
make ui-check
make ui-test
# steps 2 and 3, then the checklist in a browser
make ui-build
make run
make ui-dev
```
