import type { LogicalRange } from "lightweight-charts";
import { describe, expect, it } from "vitest";
import type { StreamSeries } from "@/model/run";
import {
  candleData,
  checkAscending,
  hasGaps,
  heldValue,
  initialRange,
  labelAt,
  labelMargin,
  lineData,
  markerData,
  openRange,
  paneShown,
  timeSlice,
  viewOf,
  volumeData,
} from "./data";
import type { CandlesSpec, ChartSpec, LineSpec, SeriesSpec } from "./spec";

const MIN = 60_000;
const T0 = 1704067200000; // 2024-01-01 00:00 UTC
// closes of five 1m bars: …00:00:59.999 to …00:04:59.999, bar ends 00:01 to 00:05
const time = Float64Array.from([0, 1, 2, 3, 4], (i) => T0 + (i + 1) * MIN - 1);
const s = (i: number) => T0 / 1000 + (i + 1) * 60;

describe("timeSlice", () => {
  it.each([
    ["no bounds", null, null, [0, 5]],
    ["from a bar end, inclusive", T0 + 2 * MIN, null, [1, 5]],
    ["from inside a bar", T0 + 2 * MIN - 1, null, [1, 5]],
    ["to a bar end, inclusive", null, T0 + 3 * MIN, [0, 3]],
    ["to inside a bar", null, T0 + 3 * MIN + 1, [0, 3]],
    ["before the first", null, T0, [0, 0]],
    ["after the last", T0 + 6 * MIN, null, [5, 5]],
    ["from after to", T0 + 4 * MIN, T0 + 2 * MIN, [3, 3]],
  ] as const)("%s", (_, from, to, want) => {
    expect(timeSlice(time, from, to)).toEqual(want);
  });
});

describe("checkAscending", () => {
  it("passes increasing times", () => {
    expect(checkAscending(time)).toBeNull();
  });

  it("finds a repeated time, and closes sharing a second", () => {
    expect(checkAscending(Float64Array.from([1000, 2000, 2000]))).toBe(2);
    expect(checkAscending(Float64Array.from([1999, 2000]))).toBe(1);
  });

  it("finds a decreasing time", () => {
    expect(checkAscending(Float64Array.from([3000, 2000]))).toBe(1);
  });
});

const stream = {
  time: time.subarray(0, 3),
  open: Float64Array.from([10, 12, 11]),
  high: Float64Array.from([13, 13, 12]),
  low: Float64Array.from([9, 10, 10]),
  close: Float64Array.from([12, 11, 11]),
  volume: Float64Array.from([5, 6, 7]),
} as StreamSeries;

describe("series data", () => {
  it("draws candles at bar ends", () => {
    expect(candleData(stream, 1, 3)).toEqual([
      { time: s(1), open: 12, high: 13, low: 10, close: 11 },
      { time: s(2), open: 11, high: 12, low: 10, close: 11 },
    ]);
  });

  it("colours volume up when a bar closes at or above its open", () => {
    expect(volumeData(stream, 0, 3, "up", "down").map((v) => v.color)).toEqual([
      "up",
      "down",
      "up",
    ]);
  });

  it("leaves a gap where a value is NaN", () => {
    expect(lineData(time, Float64Array.from([1, Number.NaN, 3, 4, 5]), 0, 3)).toEqual([
      { time: s(0), value: 1 },
      { time: s(1) },
      { time: s(2), value: 3 },
    ]);
  });

  it("draws 1 as an up arrow below and -1 as a down arrow above; 0 and NaN not", () => {
    expect(markerData(time, Float64Array.from([1, 0, -1, Number.NaN, 1]), 0, 4, "u", "d")).toEqual([
      { time: s(0), position: "belowBar", shape: "arrowUp", color: "u" },
      { time: s(2), position: "aboveBar", shape: "arrowDown", color: "d" },
    ]);
  });
});

describe("gaps in a series", () => {
  const nan = Number.NaN;

  it.each([
    ["none", [1, 2, 3], false],
    ["before the first value only", [nan, nan, 1, 2], false],
    ["between two values", [nan, 1, nan, 2], true],
    ["after the last value", [1, 2, nan], true],
    ["no values", [nan, nan], false],
    ["no rows", [], false],
  ])("hasGaps: %s", (_, values, want) => {
    expect(hasGaps(Float64Array.from(values))).toBe(want);
  });

  it.each([
    ["on a value", 1, 5],
    ["in a gap", 3, 5],
    ["on the next value", 4, 7],
    ["past the last row", 9, 7],
    ["before the first value", 0, nan],
  ])("heldValue: %s", (_, i, want) => {
    expect(heldValue(Float64Array.from([nan, 5, nan, nan, 7]), i)).toBe(want);
  });
});

describe("labelAt", () => {
  const nan = Number.NaN;
  const line = (key: string, label: string, values: number[], steps = false): LineSpec => ({
    kind: "line",
    key,
    label,
    palette: "line",
    slot: 0,
    steps,
    data: [],
    values: Float64Array.from(values),
  });
  const price = (draw: CandlesSpec["draw"]): CandlesSpec => ({
    kind: "candles",
    key: "candles",
    label: "BTCUSDT 1h",
    draw,
    data: [],
    open: Float64Array.of(1, 5),
    high: Float64Array.of(2, 6),
    low: Float64Array.of(3, 7),
    close: Float64Array.of(4, 8),
  });
  const volume: SeriesSpec = {
    kind: "histogram",
    key: "volume",
    label: "volume",
    data: [],
    values: Float64Array.of(9, 9),
  };
  const spec = (draw: CandlesSpec["draw"]): ChartSpec => ({
    time: Float64Array.of(0, 1),
    first: 0,
    panes: [
      [price(draw), line("ema_20", "ema_20", [nan, 10])],
      [line("corr_1@X", "X 1h", [0.5, nan], true), line("rsi_14", "rsi_14", [30, nan])],
      [volume],
    ].map((series, i) => ({ id: String(i), stretch: 1, format: "value", lines: [], series })),
  });

  it.each([
    ["a line", "ema_20", 1, { text: "ema_20", value: 10 }],
    ["a line before its first value", "ema_20", 0, null],
    ["a gap in a line", "rsi_14", 1, null],
    ["past the last row", "rsi_14", 5, null],
    ["a stepped partner's held value", "corr_1@X", 1, { text: "X 1h", value: 0.5 }],
    ["an open", "candles.open", 1, { text: "O", value: 5 }],
    ["a high", "candles.high", 1, { text: "H", value: 6 }],
    ["a low", "candles.low", 1, { text: "L", value: 7 }],
    ["a close", "candles.close", 1, { text: "C", value: 8 }],
    ["the price as a whole", "candles", 1, null],
    ["volume", "volume", 1, null],
    ["an unknown line", "nope", 1, null],
  ])("%s", (_, id, i, want) => {
    expect(labelAt(spec("line"), id, i)).toEqual(want);
  });

  it("names no field of a price drawn as candles", () => {
    expect(labelAt(spec("candles"), "candles.close", 1)).toBeNull();
  });
});

describe("markerData on a line", () => {
  it("puts an up arrow at the row's low and a down arrow at its high", () => {
    const values = Float64Array.from([1, 0, -1]);
    expect(markerData(stream.time, values, 0, 3, "u", "d", stream)).toEqual([
      { time: s(0), position: "atPriceBottom", price: 9, shape: "arrowUp", color: "u" },
      { time: s(2), position: "atPriceTop", price: 12, shape: "arrowDown", color: "d" },
    ]);
  });
});

describe("initialRange", () => {
  it.each([
    ["the last 200 of 10,000", 10_000, 200, { from: 9_800, to: 9_999 }],
    ["all for 0", 10_000, 0, { from: 0, to: 9_999 }],
    ["all for more bars than rows", 34, 200, { from: 0, to: 33 }],
  ] as const)("%s", (_, n, bars, want) => {
    expect(initialRange(n, bars)).toEqual(want);
  });
});

// n closes `every` minutes apart, the first bar ending at `start` minutes
const closes = (n: number, every: number, start = every) =>
  Float64Array.from({ length: n }, (_, i) => T0 + (start + i * every) * MIN - 1);
const end = (minutes: number) => T0 + minutes * MIN;
const END = Number.POSITIVE_INFINITY;

describe("viewOf", () => {
  const time = closes(100, 5);
  const range = (from: number, to: number) => ({ from, to }) as LogicalRange;

  it("gives the bar ends nearest a logical range's ends", () => {
    expect(viewOf(time, range(9.8, 29.2))).toEqual({ from: end(55), to: end(150) });
  });

  it("is open-ended once the range reaches the last bar", () => {
    expect(viewOf(time, range(79, 98.9999))).toEqual({ from: end(400), to: END });
    expect(viewOf(time, range(79, 120))).toEqual({ from: end(400), to: END });
  });

  it("stays within the bars", () => {
    expect(viewOf(time, range(-30, 9))).toEqual({ from: end(5), to: end(50) });
    expect(viewOf(new Float64Array(), range(0, 9))).toBeNull();
  });
});

describe("openRange", () => {
  const minutes = closes(10_000, 1);

  it.each([
    ["no view: the last bars", minutes, null, 200, { from: 9_800, to: 9_999 }],
    ["20 bars: the view", minutes, { from: end(101), to: end(120) }, 200, { from: 100, to: 119 }],
    [
      "19 bars: the bars up to its end",
      minutes,
      { from: end(1_002), to: end(1_020) },
      200,
      { from: 820, to: 1_019 },
    ],
    [
      "2,000 bars: the view",
      minutes,
      { from: end(1), to: end(2_000) },
      200,
      { from: 0, to: 1_999 },
    ],
    [
      "2,001 bars: the bars up to its end",
      minutes,
      { from: end(1), to: end(2_001) },
      200,
      { from: 1_801, to: 2_000 },
    ],
    [
      "up to the end: the last bar, wherever the stream ends",
      closes(100, 60),
      { from: end(50 * 60), to: END },
      200,
      { from: 49, to: 99 },
    ],
    [
      "before the first bar: the last bars",
      closes(500, 1, 1_000),
      { from: end(1), to: end(100) },
      200,
      { from: 300, to: 499 },
    ],
    [
      "bars 0: every bar up to its end",
      minutes,
      { from: end(1_020), to: end(1_020) },
      0,
      { from: 0, to: 1_019 },
    ],
  ] as const)("%s", (_, time, view, bars, want) => {
    expect(openRange(time, view, bars)).toEqual(want);
  });
});

describe("paneShown", () => {
  const pane = { series: [{ key: "rsi_14" }, { key: "rsi_21" }] as SeriesSpec[] };

  it("shows a pane while any of its series is shown", () => {
    expect(paneShown(pane, new Set())).toBe(true);
    expect(paneShown(pane, new Set(["rsi_14", "volume"]))).toBe(true);
  });

  it("collapses a pane once all of them are hidden", () => {
    expect(paneShown(pane, new Set(["rsi_14", "rsi_21"]))).toBe(false);
  });
});

describe("labelMargin", () => {
  it("keeps a one-row legend's 28%", () => {
    expect(labelMargin(16, 84)).toBe(0.28);
  });

  it("clears a two-row legend", () => {
    expect(labelMargin(34, 84)).toBeCloseTo(40 / 84);
  });

  it("stops at 60% of a short pane, and at 28% of one not yet drawn", () => {
    expect(labelMargin(34, 40)).toBe(0.6);
    expect(labelMargin(34, 0)).toBe(0.28);
  });
});
