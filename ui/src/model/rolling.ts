import { barEnd } from "@/charts/time";
import type { StreamSeries } from "./run";

const MINUTE = 60_000;

// The engine's timeframes (internal/protocol/subscription.go).
const TIMEFRAMES: ReadonlyMap<string, number> = new Map([
  ["1m", MINUTE],
  ["5m", 5 * MINUTE],
  ["15m", 15 * MINUTE],
  ["1h", 60 * MINUTE],
  ["1d", 24 * 60 * MINUTE],
]);

/** timeframeMs returns a timeframe's length, or null when the engine has no such timeframe. */
export function timeframeMs(timeframe: string): number | null {
  return TIMEFRAMES.get(timeframe) ?? null;
}

/**
 * closedBars keeps a rolling stream's rows that end on a multiple of its window (ms), in UTC: the
 * bars a direct stream of that timeframe would have. They are the rows as exported, so the first
 * covers less than its window when the run starts inside one.
 */
export function closedBars(s: StreamSeries, window: number): StreamSeries {
  const rows: number[] = [];
  for (let i = 0; i < s.length; i++) {
    if (barEnd(s.time[i] as number) % window === 0) rows.push(i);
  }
  const pick = (a: Float64Array) => Float64Array.from(rows, (i) => a[i] as number);
  return {
    ...s,
    length: rows.length,
    time: pick(s.time),
    open: pick(s.open),
    high: pick(s.high),
    low: pick(s.low),
    close: pick(s.close),
    volume: pick(s.volume),
    series: s.series.map((x) => ({ ...x, values: pick(x.values) })),
  };
}
