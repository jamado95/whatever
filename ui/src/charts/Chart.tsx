import {
  CandlestickSeries,
  ColorType,
  createChart,
  createSeriesMarkers,
  HistogramSeries,
  type IChartApi,
  type IPaneApi,
  type IPriceLine,
  type ISeriesApi,
  type ISeriesMarkersPluginApi,
  LineSeries,
  LineStyle,
  LineType,
  type LineWidth,
  type LogicalRange,
  type PriceFormat,
  type SeriesType,
  type Time,
  type UTCTimestamp,
} from "lightweight-charts";
import { type ReactNode, type Ref, useEffect, useImperativeHandle, useRef, useState } from "react";
import { createPortal } from "react-dom";
import type { Theme } from "@/app/theme";
import { formatPrice, formatTime, formatValue } from "@/lib/format";
import {
  initialRange,
  labelAt,
  labelMargin,
  openRange,
  paneShown,
  priceLineId,
  type View,
} from "./data";
import type { CandlesSpec, ChartSpec, MarkersSpec, PaneSpec } from "./spec";
import { CHART_THEMES, DOWN, type LineDash, lineColor, lineDash, UP } from "./theme";

/** ChartHandle lets a sibling (the navigator) move the chart's visible range. */
export interface ChartHandle {
  setRange(range: LogicalRange): void;
}

export interface ChartProps {
  spec: ChartSpec;
  bars: number; // bars in view when built; 0 all
  start?: View | null; // the view to open on, when first built (openRange)
  hidden: ReadonlySet<string>; // series keys
  theme: Theme;
  highlighted?: string | null; // a line (labelAt), drawn thicker and named at its axis
  index?: number; // bar the highlighted line's value is read at
  paneLabel?: (pane: PaneSpec) => ReactNode; // drawn over the pane, at its top left
  onHover?: (index: number | null, line: string | null) => void; // bar index in spec.time, and line
  onRange?: (range: LogicalRange | null) => void;
  ref?: Ref<ChartHandle>;
}

/** PaneLabel is the element over a pane that its label is rendered into. */
interface PaneLabel {
  pane: PaneSpec;
  el: HTMLElement;
}

interface BuiltSeries {
  key: string;
  color: ((theme: Theme) => string) | null; // null: the same in every theme
  line: { id: string; width: LineWidth } | null; // null: not a line
  api: ISeriesApi<SeriesType, Time>;
}

interface Built {
  chart: IChartApi;
  panes: { spec: PaneSpec; api: IPaneApi<Time> }[];
  series: BuiltSeries[];
  highlight: { series: BuiltSeries; label: IPriceLine } | null;
  priceLines: IPriceLine[];
  markers: { specs: MarkersSpec[]; api: ISeriesMarkersPluginApi<Time> } | null;
}

// Room for a one-line label at the top of a feature or volume pane.
const LABEL_MARGINS = { top: labelMargin(0, 0), bottom: 0.08 };

// Fits a highlighted value as long as -0.0001234, so naming one does not widen the axis.
const AXIS_WIDTH = 96;

function priceFormat(pane: PaneSpec): PriceFormat {
  return pane.format === "price"
    ? { type: "custom", formatter: formatPrice, minMove: 0.01 }
    : { type: "custom", formatter: (v: number) => formatValue(v), minMove: 1e-8 };
}

const LINE_WIDTH = 2;

const LINE_STYLES: Record<LineDash, LineStyle> = {
  solid: LineStyle.Solid,
  dashed: LineStyle.Dashed,
  dotted: LineStyle.Dotted,
};

const muted = (t: Theme) => CHART_THEMES[t].text;

const priceColor = (t: Theme) => CHART_THEMES[t].price;

/**
 * PRICE_LINES are the lines of a price drawn as lines, the close last, over the others. The open is
 * in the close's colour, to tell it from the high and low it runs between, and in long dashes, to tell
 * it from the close (a 1px dotted line reads as solid).
 */
const PRICE_LINES = [
  { field: "high", width: 1, style: LineStyle.Solid, color: muted },
  { field: "low", width: 1, style: LineStyle.Solid, color: muted },
  { field: "open", width: 1, style: LineStyle.LargeDashed, color: priceColor },
  { field: "close", width: 2, style: LineStyle.Solid, color: priceColor },
] as const;

/**
 * Chart draws a ChartSpec with lightweight-charts: one pane per PaneSpec on a shared time scale.
 * It opens on `start`. A new spec builds a new chart, keeping the visible time range when it still
 * meets the data; the theme and hidden series apply in place.
 */
export function Chart({
  spec,
  bars,
  start = null,
  hidden,
  theme,
  highlighted = null,
  index = 0,
  paneLabel,
  onHover,
  onRange,
  ref,
}: ChartProps) {
  const el = useRef<HTMLDivElement>(null);
  const built = useRef<Built | null>(null);
  const [labels, setLabels] = useState<PaneLabel[]>([]);
  const kept = useRef<{ from: number; to: number } | null>(null);
  const shownBars = useRef(bars);
  // Read by the build effect without making it rebuild.
  const latest = useRef({ bars, start, hidden, theme, onHover, onRange });
  latest.current = { bars, start, hidden, theme, onHover, onRange };

  useImperativeHandle(ref, () => ({
    setRange: (range) => built.current?.chart.timeScale().setVisibleLogicalRange(range),
  }));

  useEffect(() => {
    const container = el.current;
    if (!container) return;
    const { theme } = latest.current;
    const colors = CHART_THEMES[theme];
    const chart = createChart(container, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: colors.text,
        fontFamily: getComputedStyle(container).fontFamily,
        attributionLogo: true,
        panes: { separatorColor: colors.separator, separatorHoverColor: colors.separator },
      },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      crosshair: { vertLine: { color: colors.crosshair }, horzLine: { color: colors.crosshair } },
      rightPriceScale: { borderColor: colors.separator, minimumWidth: AXIS_WIDTH },
      timeScale: { borderColor: colors.separator, timeVisible: true, secondsVisible: false },
      localization: { timeFormatter: (t: Time) => formatTime((t as UTCTimestamp) * 1000) },
    });

    const b: Built = {
      chart,
      panes: [],
      series: [],
      highlight: null,
      priceLines: [],
      markers: null,
    };
    spec.panes.forEach((pane, index) => {
      const format = priceFormat(pane);
      const autoscaleInfoProvider = pane.range
        ? () => ({ priceRange: { minValue: pane.range?.[0] ?? 0, maxValue: pane.range?.[1] ?? 0 } })
        : undefined;
      const common = { priceFormat: format, lastValueVisible: false, priceLineVisible: false };
      let price: ISeriesApi<SeriesType, Time> | null = null; // what the markers sit on
      const markerSpecs: MarkersSpec[] = [];
      for (const s of pane.series) {
        if (s.kind === "candles" && s.draw === "line") {
          for (const { field, width, style, color } of PRICE_LINES) {
            price = chart.addSeries(
              LineSeries,
              { ...common, color: color(theme), lineWidth: width, lineStyle: style },
              index,
            );
            price.setData(priceLine(s, field));
            const line = { id: priceLineId(s.key, field), width };
            b.series.push({ key: s.key, color, line, api: price });
          }
        } else if (s.kind === "candles") {
          price = chart.addSeries(
            CandlestickSeries,
            {
              ...common,
              upColor: UP,
              downColor: DOWN,
              borderUpColor: UP,
              borderDownColor: DOWN,
              wickUpColor: UP,
              wickDownColor: DOWN,
            },
            index,
          );
          price.setData(s.data);
        } else if (s.kind === "line") {
          const color = (t: Theme) => lineColor(t, s.palette, s.slot);
          const api = chart.addSeries(
            LineSeries,
            {
              ...common,
              color: color(theme),
              lineWidth: LINE_WIDTH,
              lineStyle: LINE_STYLES[lineDash(s.palette, s.slot)],
              lineType: s.steps ? LineType.WithSteps : LineType.Simple,
              ...(autoscaleInfoProvider && { autoscaleInfoProvider }),
            },
            index,
          );
          api.setData(s.data);
          for (const price of pane.lines) {
            b.priceLines.push(
              api.createPriceLine({
                price,
                color: colors.reference,
                lineWidth: 1,
                lineStyle: LineStyle.Dashed,
                axisLabelVisible: false,
                // The library prefers it to a line under the pointer: keep its reach to its stroke.
                hitTestTolerance: 0,
              }),
            );
          }
          b.series.push({ key: s.key, color, line: { id: s.key, width: LINE_WIDTH }, api });
        } else if (s.kind === "histogram") {
          const api = chart.addSeries(HistogramSeries, common, index);
          api.setData(s.data);
          b.series.push({ key: s.key, color: null, line: null, api });
        } else {
          markerSpecs.push(s);
        }
      }
      if (price && markerSpecs.length > 0) {
        b.markers = { specs: markerSpecs, api: createSeriesMarkers(price, []) };
      }
      const api = chart.panes()[index];
      if (api) {
        api.setStretchFactor(pane.stretch);
        // The label covers the top of a low pane: keep its lines below.
        if (index > 0) api.priceScale("right").applyOptions({ scaleMargins: LABEL_MARGINS });
        b.panes.push({ spec: pane, api });
      }
    });
    built.current = b;
    applyHidden(b, latest.current.hidden);

    const n = spec.time.length;
    const range = kept.current;
    const first = n > 0 ? Math.ceil((spec.time[0] as number) / 1000) : 0;
    const last = n > 0 ? Math.ceil((spec.time[n - 1] as number) / 1000) : 0;
    if (range && range.to >= first && range.from <= last) {
      chart.timeScale().setVisibleRange({
        from: range.from as UTCTimestamp,
        to: range.to as UTCTimestamp,
      });
    } else if (n > 0) {
      const { start, bars } = latest.current;
      chart.timeScale().setVisibleLogicalRange(openRange(spec.time, range ? null : start, bars));
    }

    chart.subscribeCrosshairMove((p) => {
      const i = p.logical;
      const over = p.hoveredInfo?.objectKind === "series" ? p.hoveredInfo.series : undefined;
      latest.current.onHover?.(
        i !== undefined && i >= 0 && i < n ? Math.round(i) : null,
        b.series.find((s) => s.api === over)?.line?.id ?? null,
      );
    });
    const onLogical = (r: LogicalRange | null) => latest.current.onRange?.(r);
    chart.timeScale().subscribeVisibleLogicalRangeChange(onLogical);
    onLogical(chart.timeScale().getVisibleLogicalRange());

    // The library creates the panes' elements, and applies the range set above, when it first draws, in
    // a frame of its own. Until then the chart's range is the library's default, not one to keep.
    let frame = 0;
    let drawn = false;
    let fit: ResizeObserver | null = null;
    const mountLabels = () => {
      const next = labelElements(b);
      drawn = next !== null;
      if (next) {
        setLabels(next);
        // A pane's lines stay below its legend, however many rows it takes.
        fit = new ResizeObserver(() => fitMargins(b, next));
        fit.observe(container);
        for (const { el } of next) fit.observe(el);
      } else frame = requestAnimationFrame(mountLabels);
    };
    mountLabels();

    return () => {
      cancelAnimationFrame(frame);
      fit?.disconnect();
      const r = drawn ? chart.timeScale().getVisibleRange() : null;
      if (r) kept.current = { from: r.from as number, to: r.to as number };
      built.current = null;
      chart.remove();
    };
  }, [spec]);

  useEffect(() => {
    const b = built.current;
    if (b) applyHidden(b, hidden);
  }, [hidden]);

  useEffect(() => {
    if (shownBars.current === bars) return;
    shownBars.current = bars;
    const n = spec.time.length;
    if (n > 0) built.current?.chart.timeScale().setVisibleLogicalRange(initialRange(n, bars));
  }, [bars, spec]);

  useEffect(() => {
    const b = built.current;
    if (!b) return;
    const colors = CHART_THEMES[theme];
    b.chart.applyOptions({
      layout: {
        textColor: colors.text,
        panes: { separatorColor: colors.separator, separatorHoverColor: colors.separator },
      },
      grid: { vertLines: { color: colors.grid }, horzLines: { color: colors.grid } },
      crosshair: { vertLine: { color: colors.crosshair }, horzLine: { color: colors.crosshair } },
      rightPriceScale: { borderColor: colors.separator },
      timeScale: { borderColor: colors.separator },
    });
    for (const { color, api } of b.series) {
      if (color) api.applyOptions({ color: color(theme) });
    }
    for (const line of b.priceLines) line.applyOptions({ color: colors.reference });
  }, [theme]);

  useEffect(() => {
    const b = built.current;
    if (b) applyHighlight(b, spec, highlighted, index, theme);
  }, [spec, highlighted, index, theme]);

  return (
    <>
      <div ref={el} className="size-full min-h-0" />
      {paneLabel && labels.map(({ pane, el }) => createPortal(paneLabel(pane), el, pane.id))}
    </>
  );
}

/** priceLine is one field of a stream's bars as a line. */
function priceLine(s: CandlesSpec, field: (typeof PRICE_LINES)[number]["field"]) {
  return s.data.map((c) => ({ time: c.time, value: c[field] }));
}

/** labelElements adds an element over each pane for its label; null until every pane is drawn. */
function labelElements(b: Built): PaneLabel[] | null {
  // A pane's row holds the left axis, the pane and the right axis.
  const cells = b.panes.map(({ api }) => api.getHTMLElement()?.children[1]);
  if (!cells.every((c) => c !== undefined)) return null;
  return cells.map((cell, i) => {
    const el = document.createElement("div");
    // Above the pane's canvases, letting the pointer through to them.
    el.className = "pointer-events-none absolute inset-x-2 top-1 z-3";
    cell.append(el);
    return { pane: (b.panes[i] as Built["panes"][number]).spec, el };
  });
}

/** fitMargins gives each pane below the first the top margin its legend needs. */
function fitMargins(b: Built, labels: PaneLabel[]): void {
  labels.forEach(({ el }, i) => {
    const api = b.panes[i]?.api;
    if (i === 0 || !api) return;
    const scale = api.priceScale("right");
    const top = labelMargin(el.offsetHeight, api.getHeight());
    if (Math.abs(scale.options().scaleMargins.top - top) < 0.005) return;
    scale.applyOptions({ scaleMargins: { ...LABEL_MARGINS, top } });
  });
}

/**
 * applyHidden hides the series and clears the markers named in hidden; it shows the rest. A pane
 * left without a shown series collapses, the others taking its height, until one is shown again.
 */
function applyHidden(b: Built, hidden: ReadonlySet<string>): void {
  for (const { key, api } of b.series) api.applyOptions({ visible: !hidden.has(key) });
  if (b.markers) {
    const shown = b.markers.specs.filter((m) => !hidden.has(m.key)).flatMap((m) => m.markers);
    shown.sort((x, y) => x.time - y.time);
    b.markers.api.setMarkers(shown);
  }
  for (const { spec, api } of b.panes) {
    const shown = paneShown(spec, hidden);
    if (api.visible() !== shown) api.setVisible(shown);
  }
}

/**
 * applyHighlight thickens a line and names it at its pane's axis with its value at bar i, undoing the
 * line highlighted before it. The label is a price line without its stroke, hidden with its series.
 * The crosshair's price label, which would cover it, is hidden meanwhile.
 */
function applyHighlight(
  b: Built,
  spec: ChartSpec,
  id: string | null,
  i: number,
  theme: Theme,
): void {
  const series = id === null ? undefined : b.series.find((s) => s.line?.id === id);
  if (b.highlight && b.highlight.series !== series) {
    const { series: was, label } = b.highlight;
    was.api.applyOptions({ lineWidth: was.line?.width });
    was.api.removePriceLine(label);
    b.highlight = null;
    if (!series) setCrosshairLabel(b, true);
  }
  if (id === null || !series?.line) return;
  const at = labelAt(spec, id, i);
  const options = {
    price: at?.value ?? 0,
    title: at?.text ?? "",
    color: series.color?.(theme) ?? "",
    axisLabelVisible: at !== null,
    lineVisible: false,
  };
  if (b.highlight) {
    b.highlight.label.applyOptions(options);
  } else {
    series.api.applyOptions({ lineWidth: (series.line.width + 2) as LineWidth });
    b.highlight = { series, label: series.api.createPriceLine(options) };
    setCrosshairLabel(b, false);
  }
}

/** setCrosshairLabel shows or hides the crosshair's price label. */
function setCrosshairLabel(b: Built, visible: boolean): void {
  b.chart.applyOptions({ crosshair: { horzLine: { labelVisible: visible } } });
}
