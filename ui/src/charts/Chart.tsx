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
  type LogicalRange,
  type PriceFormat,
  type SeriesType,
  type Time,
  type UTCTimestamp,
} from "lightweight-charts";
import { type Ref, useEffect, useImperativeHandle, useRef } from "react";
import type { Theme } from "@/app/theme";
import { formatPrice, formatTime, formatValue } from "@/lib/format";
import { initialRange, paneShown } from "./data";
import type { ChartSpec, LineSpec, MarkersSpec, PaneSpec } from "./spec";
import { CHART_THEMES, DOWN, lineColor, UP } from "./theme";

/** ChartHandle lets a sibling (the navigator) move the chart's visible range. */
export interface ChartHandle {
  setRange(range: LogicalRange): void;
}

export interface ChartProps {
  spec: ChartSpec;
  bars: number; // bars in view when built; 0 all
  hidden: ReadonlySet<string>; // series keys
  theme: Theme;
  onHover?: (index: number | null) => void; // bar index in spec.time
  onRange?: (range: LogicalRange | null) => void;
  ref?: Ref<ChartHandle>;
}

interface Built {
  chart: IChartApi;
  panes: { spec: PaneSpec; api: IPaneApi<Time> }[];
  series: { key: string; line: LineSpec | null; api: ISeriesApi<SeriesType, Time> }[];
  priceLines: IPriceLine[];
  markers: { specs: MarkersSpec[]; api: ISeriesMarkersPluginApi<Time> } | null;
}

function priceFormat(pane: PaneSpec): PriceFormat {
  return pane.format === "price"
    ? { type: "custom", formatter: formatPrice, minMove: 0.01 }
    : { type: "custom", formatter: (v: number) => formatValue(v), minMove: 1e-8 };
}

/**
 * Chart draws a ChartSpec with lightweight-charts: one pane per PaneSpec on a shared time scale.
 * A new spec builds a new chart, keeping the visible time range when it still meets the data; the
 * theme and hidden series apply in place.
 */
export function Chart({ spec, bars, hidden, theme, onHover, onRange, ref }: ChartProps) {
  const el = useRef<HTMLDivElement>(null);
  const built = useRef<Built | null>(null);
  const kept = useRef<{ from: number; to: number } | null>(null);
  const shownBars = useRef(bars);
  // Read by the build effect without making it rebuild.
  const latest = useRef({ bars, hidden, theme, onHover, onRange });
  latest.current = { bars, hidden, theme, onHover, onRange };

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
      rightPriceScale: { borderColor: colors.separator },
      timeScale: { borderColor: colors.separator, timeVisible: true, secondsVisible: false },
      localization: { timeFormatter: (t: Time) => formatTime((t as UTCTimestamp) * 1000) },
    });

    const b: Built = { chart, panes: [], series: [], priceLines: [], markers: null };
    spec.panes.forEach((pane, index) => {
      const format = priceFormat(pane);
      const autoscaleInfoProvider = pane.range
        ? () => ({ priceRange: { minValue: pane.range?.[0] ?? 0, maxValue: pane.range?.[1] ?? 0 } })
        : undefined;
      const common = { priceFormat: format, lastValueVisible: false, priceLineVisible: false };
      let candles: ISeriesApi<"Candlestick", Time> | null = null;
      const markerSpecs: MarkersSpec[] = [];
      for (const s of pane.series) {
        if (s.kind === "candles") {
          candles = chart.addSeries(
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
          candles.setData(s.data);
        } else if (s.kind === "line") {
          const api = chart.addSeries(
            LineSeries,
            {
              ...common,
              color: lineColor(theme, s.palette, s.slot),
              lineWidth: 2,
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
              }),
            );
          }
          b.series.push({ key: s.key, line: s, api });
        } else if (s.kind === "histogram") {
          const api = chart.addSeries(HistogramSeries, common, index);
          api.setData(s.data);
          b.series.push({ key: s.key, line: null, api });
        } else {
          markerSpecs.push(s);
        }
      }
      if (candles && markerSpecs.length > 0) {
        b.markers = { specs: markerSpecs, api: createSeriesMarkers(candles, []) };
      }
      const api = chart.panes()[index];
      if (api) {
        api.setStretchFactor(pane.stretch);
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
      chart.timeScale().setVisibleLogicalRange(initialRange(n, latest.current.bars));
    }

    chart.subscribeCrosshairMove((p) => {
      const i = p.logical;
      latest.current.onHover?.(i !== undefined && i >= 0 && i < n ? Math.round(i) : null);
    });
    const onLogical = (r: LogicalRange | null) => latest.current.onRange?.(r);
    chart.timeScale().subscribeVisibleLogicalRangeChange(onLogical);
    onLogical(chart.timeScale().getVisibleLogicalRange());

    return () => {
      const r = chart.timeScale().getVisibleRange();
      kept.current = r ? { from: r.from as number, to: r.to as number } : null;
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
    for (const { line, api } of b.series) {
      if (line) api.applyOptions({ color: lineColor(theme, line.palette, line.slot) });
    }
    for (const line of b.priceLines) line.applyOptions({ color: colors.reference });
  }, [theme]);

  return <div ref={el} className="size-full min-h-0" />;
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
