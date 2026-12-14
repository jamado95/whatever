import type { UTCTimestamp } from "lightweight-charts";

/**
 * barEnd is where a row sits in time: its close rounded up to the second, the boundary that ends
 * the bar (`…:04:59.999` → `…:05:00`), as the engine assigns a close to a column (`Streams.Column`).
 */
export function barEnd(closeMs: number): number {
  return Math.ceil(closeMs / 1000) * 1000;
}

/** barTime is barEnd in seconds, the chart's time. */
export function barTime(closeMs: number): UTCTimestamp {
  return Math.ceil(closeMs / 1000) as UTCTimestamp;
}
