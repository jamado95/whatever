import { describe, expect, it } from "vitest";
import type { StreamSeries } from "@/model/run";
import {
  candleData,
  checkAscending,
  initialRange,
  lineData,
  markerData,
  paneShown,
  timeSlice,
  volumeData,
} from "./data";
import type { SeriesSpec } from "./spec";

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

describe("initialRange", () => {
  it.each([
    ["the last 200 of 10,000", 10_000, 200, { from: 9_800, to: 9_999 }],
    ["all for 0", 10_000, 0, { from: 0, to: 9_999 }],
    ["all for more bars than rows", 34, 200, { from: 0, to: 33 }],
  ] as const)("%s", (_, n, bars, want) => {
    expect(initialRange(n, bars)).toEqual(want);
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
