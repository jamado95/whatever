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
import type { PaneSpec } from "./spec";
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

/** markerData draws a pattern's 1 as an up arrow below the bar and its -1 as a down arrow above. */
export function markerData(
  time: Float64Array,
  values: Float64Array,
  i0: number,
  i1: number,
  up: string,
  down: string,
): SeriesMarker<UTCTimestamp>[] {
  const out: SeriesMarker<UTCTimestamp>[] = [];
  for (let i = i0; i < i1; i++) {
    const v = values[i];
    const t = barTime(time[i] as number);
    if (v === 1) out.push({ time: t, position: "belowBar", shape: "arrowUp", color: up });
    else if (v === -1) out.push({ time: t, position: "aboveBar", shape: "arrowDown", color: down });
  }
  return out;
}

/** initialRange is the logical range of the last `bars` of n bars; all of them for 0 or n or more. */
export function initialRange(n: number, bars: number): LogicalRange {
  const from = bars > 0 && bars < n ? n - bars : 0;
  return { from, to: Math.max(n - 1, 0) } as LogicalRange;
}

/** paneShown reports whether a pane has a series left to show; one without gives up its space. */
export function paneShown(pane: Pick<PaneSpec, "series">, hidden: ReadonlySet<string>): boolean {
  return pane.series.some((s) => !hidden.has(s.key));
}
