import type {
  CandlestickData,
  HistogramData,
  LineData,
  LogicalRange,
  SeriesMarker,
  UTCTimestamp,
  WhitespaceData,
} from "lightweight-charts";
import type { StreamSeries } from "@/model/run";
import type { ChartSpec, LineSpec, PaneSpec } from "./spec";
import { barEnd, barTime } from "./time";

/** lowerBound returns the first index in [0, n) for which pred holds, pred being monotone. */
function lowerBound(n: number, pred: (i: number) => boolean): number {
  let lo = 0;
  let hi = n;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (pred(mid)) hi = mid;
    else lo = mid + 1;
  }
  return lo;
}

/** timeSlice returns [i0, i1): the rows whose bar end is within [from, to], both ms and optional. */
export function timeSlice(
  time: Float64Array,
  from?: number | null,
  to?: number | null,
): [number, number] {
  const at = (i: number) => barEnd(time[i] as number);
  const i0 = from == null ? 0 : lowerBound(time.length, (i) => at(i) >= from);
  const i1 = to == null ? time.length : lowerBound(time.length, (i) => at(i) > to);
  return [i0, Math.max(i0, i1)];
}

/** checkAscending returns the index of the first row not after the one before it in chart time. */
export function checkAscending(time: Float64Array): number | null {
  for (let i = 1; i < time.length; i++) {
    if (barTime(time[i] as number) <= barTime(time[i - 1] as number)) return i;
  }
  return null;
}

export function candleData(
  s: StreamSeries,
  i0: number,
  i1: number,
): CandlestickData<UTCTimestamp>[] {
  const out: CandlestickData<UTCTimestamp>[] = [];
  for (let i = i0; i < i1; i++) {
    out.push({
      time: barTime(s.time[i] as number),
      open: s.open[i] as number,
      high: s.high[i] as number,
      low: s.low[i] as number,
      close: s.close[i] as number,
    });
  }
  return out;
}

/** volumeData colours each bar up when it closes at or above its open, down otherwise. */
export function volumeData(
  s: StreamSeries,
  i0: number,
  i1: number,
  up: string,
  down: string,
): HistogramData<UTCTimestamp>[] {
  const out: HistogramData<UTCTimestamp>[] = [];
  for (let i = i0; i < i1; i++) {
    const rising = (s.close[i] as number) >= (s.open[i] as number);
    out.push({
      time: barTime(s.time[i] as number),
      value: s.volume[i] as number,
      color: rising ? up : down,
    });
  }
  return out;
}

/** lineData is one point per row, whitespace where the value is NaN. */
export function lineData(
  time: Float64Array,
  values: Float64Array,
  i0: number,
  i1: number,
): (LineData<UTCTimestamp> | WhitespaceData<UTCTimestamp>)[] {
  const out: (LineData<UTCTimestamp> | WhitespaceData<UTCTimestamp>)[] = [];
  for (let i = i0; i < i1; i++) {
    const t = barTime(time[i] as number);
    const v = values[i] as number;
    out.push(Number.isNaN(v) ? { time: t } : { time: t, value: v });
  }
  return out;
}

/** hasGaps reports whether a row after the first value has none. */
export function hasGaps(values: Float64Array): boolean {
  const first = values.findIndex((v) => !Number.isNaN(v));
  return first >= 0 && values.subarray(first).some((v) => Number.isNaN(v));
}

/** heldValue is the last value at or before row i; NaN before the first. */
export function heldValue(values: Float64Array, i: number): number {
  for (let j = Math.min(i, values.length - 1); j >= 0; j--) {
    const v = values[j] as number;
    if (!Number.isNaN(v)) return v;
  }
  return Number.NaN;
}

/** lineValue is what a line shows at row i: the value held when it steps, else the row's own. */
export function lineValue(s: Pick<LineSpec, "values" | "steps">, i: number): number {
  return s.steps ? heldValue(s.values, i) : (s.values[i] ?? Number.NaN);
}

const PRICE_NAMES = { open: "O", high: "H", low: "L", close: "C" } as const;

export type PriceField = keyof typeof PRICE_NAMES;

/** priceLineId identifies one line of a price drawn as lines; any other line's ID is its series key. */
export function priceLineId(key: string, field: PriceField): string {
  return `${key}.${field}`;
}

/** labelAt is a line's name and value at row i; null without a value, or when no such line is drawn. */
export function labelAt(
  spec: ChartSpec,
  line: string,
  i: number,
): { text: string; value: number } | null {
  const named = (text: string, value: number) => (Number.isNaN(value) ? null : { text, value });
  for (const s of spec.panes.flatMap((p) => p.series)) {
    if (s.kind === "line" && s.key === line) return named(s.label, lineValue(s, i));
    if (s.kind !== "candles" || s.draw !== "line") continue;
    for (const field of Object.keys(PRICE_NAMES) as PriceField[]) {
      if (priceLineId(s.key, field) === line) {
        return named(PRICE_NAMES[field], s[field][i] ?? Number.NaN);
      }
    }
  }
  return null;
}

/**
 * markerData draws a pattern's 1 as an up arrow below the bar and its -1 as a down arrow above. The
 * bar's own extent places them on candles; on a line, `at` gives each row's high and low.
 */
export function markerData(
  time: Float64Array,
  values: Float64Array,
  i0: number,
  i1: number,
  up: string,
  down: string,
  at?: Pick<StreamSeries, "high" | "low">,
): SeriesMarker<UTCTimestamp>[] {
  const out: SeriesMarker<UTCTimestamp>[] = [];
  for (let i = i0; i < i1; i++) {
    const v = values[i];
    if (v !== 1 && v !== -1) continue;
    const t = barTime(time[i] as number);
    const mark =
      v === 1
        ? ({ time: t, shape: "arrowUp", color: up } as const)
        : ({ time: t, shape: "arrowDown", color: down } as const);
    if (!at) out.push({ ...mark, position: v === 1 ? "belowBar" : "aboveBar" });
    else if (v === 1) out.push({ ...mark, position: "atPriceBottom", price: at.low[i] as number });
    else out.push({ ...mark, position: "atPriceTop", price: at.high[i] as number });
  }
  return out;
}

/** initialRange is the logical range of the last `bars` of n bars; all of them for 0 or n or more. */
export function initialRange(n: number, bars: number): LogicalRange {
  const from = bars > 0 && bars < n ? n - bars : 0;
  return { from, to: Math.max(n - 1, 0) } as LogicalRange;
}

/** View is a stretch of time on a chart, in bar ends (ms); an infinite `to` is the last bar's. */
export interface View {
  from: number;
  to: number;
}

/** viewOf returns what a visible logical range covers; null over no bars. */
export function viewOf(time: Float64Array, range: LogicalRange): View | null {
  const last = time.length - 1;
  if (last < 0) return null;
  const at = (i: number) => Math.min(Math.max(Math.round(i), 0), last);
  const end = (i: number) => barEnd(time[i] as number);
  const to = at(range.to);
  return { from: end(at(range.from)), to: to === last ? Number.POSITIVE_INFINITY : end(to) };
}

// How many bars of another stream a view may hold and still be worth opening on: fewer say little,
// and more do not fit 1,000 px at the library's narrowest bars (0.5 px).
const OPEN_MIN = 20;
const OPEN_MAX = 2000;

/**
 * openRange is the logical range a chart opens on, given the view kept from the chart before it: the
 * same view when it holds OPEN_MIN to OPEN_MAX bars, else the `bars` bars (0 all) up to its end. With
 * no view, or no bar up to its end, the last `bars` bars.
 */
export function openRange(time: Float64Array, view: View | null, bars: number): LogicalRange {
  if (!view) return initialRange(time.length, bars);
  const [i0, i1] = timeSlice(time, view.from, view.to);
  const held = i1 - i0;
  if (held >= OPEN_MIN && held <= OPEN_MAX) return { from: i0, to: i1 - 1 } as LogicalRange;
  return initialRange(i1 > 0 ? i1 : time.length, bars);
}

/** paneShown reports whether a pane has a series left to show; one without gives up its space. */
export function paneShown(pane: Pick<PaneSpec, "series">, hidden: ReadonlySet<string>): boolean {
  return pane.series.some((s) => !hidden.has(s.key));
}

/** labelMargin is a pane's top margin, a fraction of its height, clearing its legend's px height. */
export function labelMargin(legend: number, pane: number): number {
  if (pane <= 0) return 0.28;
  return Math.min(0.6, Math.max(0.28, (legend + 6) / pane));
}
