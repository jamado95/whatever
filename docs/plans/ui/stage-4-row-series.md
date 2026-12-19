# Stage 4 — row series (UI, iteration 2)

*Approved 2026-12-16. Amended the same day after step 1's review: the open is drawn too (step 1), the
axis label is a new step 3, and many partners became step 4. Amended 2026-12-18 in step 4's review:
a pane's title in the features menu turns all its features off or on. Amended 2026-12-18 after
stage 4's commit: a scrollable legend, step 5.*

## Context

[main.md](main.md) stage 4, on [stage 3](stage-3-chart.md). The Data view charts one stream with every
series its rows hold. Three things are drawn without regard for what they are: a rolling stream as
overlapping candles, a pair's partners as unrelated lines, and a struct's fields as unrelated lines.
This stage draws them as such and closes ui.md Open Questions 2 (derived streams).

Already done in stage 3, after its review: partners labelled by stream name
(`corr_100-returns_1 ETHUSDT 1h rolling 5m`), a line per struct field and per partner.

```
StreamSeries ─▶ closedBars() when asked           model/rolling.ts
             ─▶ streamLayout(…, { price, off })    off: composed IDs, and now series keys
             ─▶ <Chart start={view}>               opens where the last stream was left
             ─▶ <PaneLegend> a feature's name once, then its fields or partners, each partner a link
             ◀─▶ the line highlighted, in the chart or the legend, named at its axis
<FeatureMenu> ─▶ partners of a pair feature: which are drawn
```

### Measured

`configs/data_logger.json`'s export (2026-12-14: 43,400 rows, four rolling streams):

- **At UTC window boundaries a rolling stream is the direct one.** The rolling 1h's 833 boundary rows
  and the direct 1h's 833 rows share their times; OHLCV agrees to 2e-16 (relative), every stream
  feature to 2e-11. The same holds for the rolling 1d (34 rows) and for ETHUSDT.
- **The rest holds most of the signals.** BTCUSDT's rolling 1h has 653 `engulfing_candle` signals over
  its 10,000 rows, 68 of them at boundaries.
- **A candle per row is unreadable**: each spans 12 bars' worth of prices one bar apart, so bodies and
  wicks merge into blocks (mocked from the last 200 rows).
- **Mixed pairs are sparse.** On a rolling 1h, `corr_100-returns_1` against a direct 1h has a value on
  733 of 10,000 rows, the hours; against the other rolling 1h, on 8,800. No other series in either
  export has a gap after its first value.

`configs/all_features_1h.json`'s export (50 direct 1h streams, 330,372 rows, 244 MB):

- It parses in 1.4 s in Node, into 61 MB of columns. Loading is not the problem. In the browser
  (`make ui-dev`, headless Edge), BTCUSDT 1h is drawn 1.9 s after navigating to it, 2.2 s the first
  time (step 4).
- BTCUSDT's `corr` pane gets 49 lines from 8 colours, and as many legend entries. Every other stream
  has one partner.
- The price pane gets 8 overlays from 5 colours, so three pairs of lines look the same.

`lightweight-charts` 5.4.0, from its source:

- A line series drops whitespace points and joins the values on either side. Stage 3's "a
  `WhitespaceData` leaves a gap" holds only before the first value and after the last.
- `LineType.WithSteps` holds each value until the next. `LineStyle` has solid, dashed and dotted.
- Markers at `atPriceTop` and `atPriceBottom` sit beyond a given `price`, on a series of any kind.
- `minBarSpacing` is 0.5 px: at most 2,000 bars fit a 1,000 px chart.

## Decisions

### Rolling streams

- **Two displays: every update (default) and closed bars.** A `Closed bars` switch in the toolbar,
  only on rolling streams.
  - **Every update**: every row, the price as a line of its close, with the window's high and low as
    thin muted lines and its open as a dashed one. Features and volume at every row. The legend still
    reads O, H, L and C.
  - **Closed bars**: the rows whose bar end is a multiple of the stream's timeframe, in UTC, as
    candles, with the features and volume of those rows. It reads as the direct stream would.
  - Every update is the default because it hides nothing: closed bars leave out 11 rows of 12 and nine
    signals of ten, and repeat the direct stream where the run has one.
  - *Alternative:* closed bars by default: the familiar chart first, the stream's own rows a switch
    away.
  - Overlapping candles go, though main.md kept every mode "a toggle away": the lines show the same
    prices. The open is in effect the close one window earlier, so its line repeats the close's, shifted:
    over BTCUSDT's rolling 1h the two differ by at most 0.04%.
- **The window is the stream's timeframe** (`1m`, `5m`, `15m`, `1h`, `1d`, as
  `internal/protocol/subscription.go`), so closed bars work without a manifest. It equals the
  manifest's `period × window × stride_ms`. With a timeframe the UI does not know, the switch is not
  shown.
- **Closed bars are what was exported.** A run starting inside a window has a first closed bar
  covering less than its window; a window whose last source bar is missing has none. Neither is
  patched. A run too short for one says so in place of the chart, the switch still in reach.
- **`closedBars(stream)` returns a thinner `StreamSeries`**, so the layout, legend, navigator and date
  range need no second path.
- **Colours.** The close line is the theme's near-text neutral (`#e5e5e5` dark, `#262626` light), as no
  overlay hue may be taken for it; high and low are 1 px in the chart's muted text colour.
- **Markers** sit beyond the window's high and low, through `atPriceTop` and `atPriceBottom`.

### Pairs and structs

- **The legend names a feature once**, then its members: `corr_100-returns_1` `ETHUSDT 1h` 0.89
  `BTCUSDT 1h rolling 5m` 1; `returns_1` `simple` 0.0012 `log` 0.0012. Each member still hides on a
  click, with its series key on hover. Structs need nothing else.
- **A partner opens from the legend**: an arrow beside its name links to
  `/data?run=<name>&stream=<partner>`. Browser Back returns.
- **Streams open where the last one was left**, replacing stage 3's "a new stream opens on its window".
  Following a pair to its partner is of little use if the partner opens elsewhere in time. It covers the
  arrow, Back, the stream select and the `Closed bars` switch alike.
  - The visible time range is kept when the new stream has 20 to 2,000 bars in it. Otherwise it opens
    on the bars-at-open count, ending where the range ended: a 5m stream's 16 hours would be one daily
    bar, and 200 daily bars would be 57,600 of 5m.
  - A range reaching the last bar stays at the end, whatever the new stream's last bar is.
  - A stream with no bar up to the range's end opens on its last bars.
  - A chart replaces the kept range only once it is panned, zoomed or given a new bar count. So going
    from 5m to a daily stream and Back returns to the same hours, not to the days the daily chart
    opened on.
  - From, To, features and hidden series still reset, as in stage 3 (kept per run in stage 5).
- **A sparse pair is drawn in steps.** A partner with gaps after its first value holds each value until
  the next, rather than a straight line towards a value not yet known, and the legend reads the value
  held. It applies to pairs only: any other gap keeps its `—`.

### The axis label

- **Only the highlighted line is named at its pane's axis**: its name and value, in its colour, at the
  bar the legend reads. The line is drawn 2 px thicker while it is. Nothing highlighted, no label.
- **A line is highlighted by pointing at it in the chart, or at its legend entry.** The legend reaches
  what the chart cannot: `returns_1`'s `simple` lies under `log`.
- **The legend stays**, with step 2's changes: the label is drawn on a canvas, so it cannot hide a
  series or open a partner, and the legend shows every pane's values at a bar.
- Candles and volume get no label: the legend reads O, H, L and C, and volume is alone in its pane. A
  price drawn as lines is named `O`, `H`, `L` or `C`.

Prototyped on BTCUSDT's rolling 1h, in a 1,400 px window. Not chosen: every line of the pane under the
pointer (8 labels over the price pane's newest bars, and a feature pane fits only 4 whole); values for
all and a name for one (hides the axis' own prices); always on at the last bar (covers the newest bars
all the time); names inside the axis (80 to 150 px wide, moving the chart as the pointer enters a pane).

### Many partners

Beyond main.md's acceptance, which predates `all_features_1h.json`; step 4 can be dropped without
touching the others, its documentation then moving to step 3.

- **At most 8 partners are drawn at open** per pair feature, the line palette's length, in stream-table
  order. This narrows stage 3's "every series is drawn"; the legend says `8 of 49`.
  - *Alternative:* the 8 strongest by last value. The UI cannot say what strong means for a pair type it
    does not know, and the choice would change from one export to the next.
- **Partners are picked in the features menu**: under a pair feature with more than one partner, a
  submenu `partners 8/49` with a checkbox per partner, its value at the bar the legend reads, highest
  first, and `All` and `None`. Typing jumps to a name (Radix's typeahead), so there is no filter field.
  - `off`, the composed IDs left out, also takes series keys. A partner's colour stays its position
    among all partners, as stage 3 fixed.
- **Past the palette's end, lines change style**: solid, then dashed, then dotted, the legend's stroke
  alike. 24 lines are distinct on a feature pane, 15 on the price pane, which separates
  `all_features_1h.json`'s eight overlays. Step 3's label names one line at a time; this tells
  them apart without pointing.
- **A pane's title in the features menu toggles its features**: a stop sign when none is drawn, a
  dash when some are, nothing when all are (a faint stop sign under the pointer). A click leaves them
  all out when any is drawn, else draws them all. `price` covers
  every overlay and the markers; volume keeps its own item. A pair's partners keep their picks.

## Step 1 — rolling streams and the kept range

### Changes — `ui/src/`

- `model/rolling.ts` (new):
  - `timeframeMs(timeframe)`: the engine's five, else `null`;
  - `closedBars(stream, window)`: the rows where `barEnd(time) % window === 0`, every column picked.
- `charts/spec.ts`: `CandlesSpec.draw`: `"candles"` or `"line"`. Its data is unchanged, so the legend
  and the navigator read it as before.
- `charts/data.ts`:
  - `openRange(time, view, bars)` → `LogicalRange`, per the decisions; `view` is `{ from, to }` in bar
    ends (ms), `to` infinite at the end, or `null` for `initialRange`;
  - `viewOf(time, range)`: a visible logical range as a view;
  - `markerData` takes an optional high and low per row, placing the arrows at those prices.
- `charts/theme.ts`: `ChartTheme.price`, the close line.
- `charts/Chart.tsx`:
  - draws `line` as four line series, high, low, open (long dashes, the close's colour) and close,
    with the markers on the close;
  - re-colours them with the theme;
  - a `start` prop, the view to open on, read when the chart is first built.
- `views/data/layout.ts`: `LayoutOptions.price`, `"candles"` by default.
- `views/data/StreamView.tsx`:
  - the kept range in a ref above the keyed `StreamChart`, written as the visible range changes after a
    drag or wheel on the chart, a move of the navigator, or a new bar count;
  - the `Closed bars` switch for a stream whose `StreamName.source` is set and whose timeframe is
    known; switching mounts a new chart on the kept view and clears the hovered bar;
  - a run with no closed bar yet says so under the whole toolbar.
- Stage 3 defects found checking this step in a browser, fixed here as its acceptance needs them:
  - `Chart.tsx` kept the range of a chart not yet drawn, the library's default. StrictMode builds each
    chart twice, so under `make ui-dev` a chart opened on about 180 bars, whatever Bars said, and lost
    the kept range.
  - `Navigator.tsx` fitted only the last 2,000 or so bars (the library's 0.5 px minimum), and its window
    fell to the left edge on a fractional range, which the library places at 0.

### Tests

- `rolling`: the five timeframes, and an unknown one; over the fixture, the rolling 1h's one closed bar
  equals the direct 1h's row to rounding (time, OHLCV, every feature but the pairs, whose partners
  differ); the rolling 1d has none; a first window cut short keeps its bar.
- `data`, `openRange`: no view; a view with 20, 19, 2,000 and 2,001 bars; one at the end onto a stream
  ending later; one before the stream's first bar; `bars` 0.
- `data`, `viewOf`: a range's nearest bars; open-ended at the last bar; within the bars.
- `data`, `markerData`: with highs and lows, `1` at the low and `-1` at the high.
- `layout`: `price: "line"` keeps the panes, keys and slots, changing only `draw` and the markers.

### Acceptance

`make ui-check`, `make ui-test` and `make ui-build` clean. By hand in `make ui-dev`, on
`configs/data_logger.json`'s export:

- `BTCUSDT 1h rolling 5m` opens as a line between its window's high and low, the open dashed, arrows
  beyond them;
- `Closed bars` shows candles, the last 200 of 833, matching `BTCUSDT 1h` bar for bar; switching back
  stays at the same end;
- the navigator, From, To and Bars work in both; direct streams have no switch;
- pan `BTCUSDT 5m` to mid January, pick `ETHUSDT 5m`: the same hours; pick `ETHUSDT 1d`: daily bars up
  to that day; Back returns to the same hours;
- both themes read.

## Step 2 — pairs and structs

### Changes — `ui/src/`

- `charts/spec.ts`:
  - `group`, the composed ID, on a series that is one of its fields or partners, whose `label` becomes
    the member's name;
  - `LineSpec.stream`, the partner's stream ID; `LineSpec.steps`.
- `charts/data.ts`: `hasGaps(values)`, after the first value; `heldValue(values, i)`, the last value at
  or before `i`.
- `charts/Chart.tsx`: `steps` as `LineType.WithSteps`.
- `views/data/layout.ts`: fills them; `steps` for a partner with gaps in the rows shown.
- `views/data/Legend.tsx`: members under their group's name; the partner's link, taking the pointer as
  the names do; the held value for `steps`. The `Hidden` row reads the same way.

### Tests

- `data`: `hasGaps` with leading gaps only, an inner gap, and no values; `heldValue` on a value, in a
  gap, and before the first.
- `layout`, over the fixture: `returns_1` groups `simple` and `log`; `corr_100-returns_1` on BTCUSDT 1h
  groups three partners, each with its stream ID; `rsi_14` has no group. Inline: a partner with an inner
  gap steps, a plain feature with one does not. Stage 3's label test follows the new labels.

### Acceptance

`make ui-check`, `make ui-test` and `make ui-build` clean. By hand, on the same export:

- BTCUSDT 1h's `corr` pane names `corr_100-returns_1` once, then its three partners; `returns` likewise;
- the arrow beside `ETHUSDT 1h` opens it at the same time range; Back returns;
- hiding a partner, and a whole pane, works as before;
- on `BTCUSDT 1h rolling 5m`, the direct partners step from hour to hour and read a value between them.

## Step 3 — the axis label

After step 2, whose member names (`ETHUSDT 1h`, `simple`) and held values the label reads.

### Changes — `ui/src/`

- `charts/data.ts`: `labelAt(spec, line, index)` → `{ text, value }`, or `null` without a value there. A
  line is its series key, or the key and a field (`open`, …) for a price drawn as lines. `lineValue`,
  its value at a bar, is the legend's too.
- `charts/Chart.tsx`:
  - `onHover` also gives the line under the pointer, from the library's `hoveredInfo`;
  - `highlighted`, a line, and `index`, the legend's bar, as props: the line is thickened and gets the
    label, a price line with a `title` and no stroke. Both follow the theme and a new spec, and go with
    the series when it is hidden;
  - the crosshair's price label is hidden while a line is highlighted: it would cover the value;
  - reference lines are hovered on their stroke only (`hitTestTolerance` 0, the library's least): it
    prefers them to a series, and by default they would cover 17 px of an 84 px pane each. A line on
    top of one is pointed at just beside it, or in the legend;
  - the axis is at least 96 px wide, so naming a value as long as `-0.0003374` does not widen it.
- `views/data/Legend.tsx`: an entry highlights its line under the pointer or the keyboard focus.
- `views/data/StreamView.tsx`: holds the highlighted line.

### Tests

- `data`, `labelAt`: a line; a field of a price drawn as lines; a stepped partner's held value; before
  the first value; an unknown line; candles and volume.

### Acceptance

`make ui-check`, `make ui-test` and `make ui-build` clean. By hand, on `configs/data_logger.json`'s
export:

- pointing at `vwap_20` names it at the axis with the legend's value and thickens it; moving off undoes
  both, and no other line is named;
- on the rolling 1h, the four price lines read `O`, `H`, `L` and `C`;
- the legend's `simple` entry names and thickens the line under `log`;
- hiding the highlighted line, switching theme and toggling a feature leave no stray label;
- the axis keeps its width throughout.

## Step 4 — many partners, and documentation

### Changes — `ui/src/`

- `charts/theme.ts`: `lineDash(palette, slot)`; `Chart.tsx` and the legend's stroke use it.
- `charts/spec.ts`: `ChartSpec.first`, the stream's row of the chart's first bar; `LineSpec.partners`,
  how many partners a partner's pair has, drawn or not, for the legend's count.
- `views/data/partners.ts` (new):
  - `partnersOff(stream)`: the series keys past the first 8 of each pair feature, `off`'s first value;
  - `partnersAt(stream, feature, row)`: its partners with their held values, highest first, those
    without one last.
- `views/data/layout.ts`: `off` matches a composed ID or a series key; a slot still counts every
  series. `FeatureGroup` lists a pair's partners by series key; `partnerName` is shared with the
  menu.
- `views/data/FeatureMenu.tsx`: the submenu (`DropdownMenuSub`, already vendored); each pane's title
  a menu item, its sign from `groupDrawn(group, off)` in `layout.ts`: all, some or none drawn.
- `views/data/Legend.tsx`: `8 of 49` after a pair's name when some are left out.

### Tests

- `theme`: `lineDash` at slots 0, 7, 8 and 16 of `line`, and 4 and 5 of `overlay`.
- `partners`, inline with ten partners: two off; a feature with eight, none; the order by value, gaps
  last.
- `layout`: a partner left out keeps the others' slots; all of them left out drops the pane, and the
  menu still lists the feature. `groupDrawn` with all, some and none of a pane's features drawn.

### Documentation

- `docs/Architecture.md` § UI: a rolling stream's two displays, in one sentence.
- [ui.md](../../discussions/ui.md): Decisions (rolling display, the kept range, the axis label,
  partners at open); Open
  Questions 2 removed, the later ones renumbered; Solution references this doc; WIP.
- [main.md](main.md): the Structure entry executed; stage 4's acceptance as decided here; its references
  to ui.md's Open Questions renumbered.
- [README.md](../../discussions/README.md): the UI row.

### Acceptance

`make ui-check`, `make ui-test` and `make ui-build` clean. By hand, on an export of
`configs/all_features_1h.json`:

- the load time in the browser, recorded under Measured;
- BTCUSDT 1h opens with 8 of 49 partners in distinct colours; the submenu lists 49 by value; typing
  `SOL` reaches SOLUSDT; `None` drops the pane and `All` brings back 49 lines;
- the eight overlays differ in colour or stroke, in both themes;
- a stream with one partner has no submenu;
- `rsi`'s title leaves out `rsi_14` and `rsi_21` and drops the pane, showing a stop sign, and draws
  both again; with one left out it shows a dash; `price`'s leaves the candles alone.

## Step 5 — a scrollable legend

Found checking step 4: BTCUSDT's 49 partners make a nine-row legend over the volume pane, and at 8 a
second row covers the corr lines near +1, the pane's room being one row (`LABEL_MARGINS`, 28%).

### Changes — `ui/src/`

- `views/data/Legend.tsx`: a pane's legend is at most two rows; the rest scroll. Only a legend that
  overflows takes the pointer (the wheel scrolls it), the others still let it through to the chart.
- `charts/data.ts`: `labelMargin(legend, pane)`, a pane's top margin in px of its legend's height:
  the legend and a gap, at least 28%, at most 60%.
- `charts/Chart.tsx`: each pane below the first keeps that margin as its legend or its height changes
  (`ResizeObserver`); a pane with a one-row legend keeps its 28%.

### Tests

- `data`, `labelMargin`: one row, two rows, a short pane (capped), a pane not yet drawn.

### Acceptance

`make ui-check`, `make ui-test` and `make ui-build` clean. By hand, on `configs/all_features_1h.json`'s
export: BTCUSDT 1h's corr legend is two rows over its lines at 8 partners, and at 49 scrolls without
covering volume; the chart pans and zooms under one-row legends as before; both themes.

## Out of scope

- Two streams at once: side by side, or a partner overlaid on the price pane (stage 5).
- Keeping the display, partners and range across reloads (stage 5, the layout per run).
- A pair feature as a matrix over a universe (stage 6 shows its pairs).
- Other presentations of a struct; new registry entries: no new feature type.
- Columnar formats: 244 MB still loads (ui.md Open Questions 1).

## Verification

```bash
# every step
make ui-check
make ui-test
make ui-build
# steps 1 to 3, then the checklist in a browser
make run
make ui-dev
# step 4: a 244 MB export
make run CONFIG=configs/all_features_1h.json
make ui-dev
```
