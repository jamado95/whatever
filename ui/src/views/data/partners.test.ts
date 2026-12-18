import { describe, expect, it } from "vitest";
import type { Series, StreamSeries } from "@/model/run";
import { partnersAt, partnersOff } from "./partners";

const nan = Number.NaN;

function pair(feature: string, partner: string, values: number[]): Series {
  return { key: `${feature}@${partner}`, feature, partner, values: Float64Array.from(values) };
}

function stream(series: Series[]): StreamSeries {
  const col = () => new Float64Array(3);
  return {
    id: "A:1h:a",
    symbol: "A",
    timeframe: "1h",
    description: null,
    length: 3,
    time: Float64Array.of(1, 2, 3),
    open: col(),
    high: col(),
    low: col(),
    close: col(),
    volume: col(),
    series,
  };
}

const ten = Array.from({ length: 10 }, (_, i) => pair("corr_1", `P${i}`, [i, i, i]));
const eight = Array.from({ length: 8 }, (_, i) => pair("corr_2", `P${i}`, [i, i, i]));
const plain: Series = { key: "rsi_14", feature: "rsi_14", values: Float64Array.of(1, 2, 3) };

describe("partnersOff", () => {
  it("leaves out the partners of a pair past its first eight, in table order", () => {
    expect([...partnersOff(stream([plain, ...ten, ...eight]))]).toEqual(["corr_1@P8", "corr_1@P9"]);
  });

  it("leaves none out of a pair with eight", () => {
    expect(partnersOff(stream([plain, ...eight])).size).toBe(0);
  });
});

describe("partnersAt", () => {
  const s = stream([
    plain,
    pair("corr_1", "low", [0.1, 0.2, -0.5]),
    pair("corr_1", "none", [nan, nan, nan]),
    pair("corr_1", "held", [0.9, nan, nan]),
    pair("corr_1", "high", [nan, 0.3, 0.8]),
    pair("corr_1", "late", [nan, nan, nan]),
    pair("corr_2", "other", [1, 1, 1]),
  ]);
  const at = (row: number) => partnersAt(s, "corr_1", row).map((p) => [p.stream, p.value]);

  it("lists a pair's partners by their values at a row, highest first, the held ones too", () => {
    expect(at(2)).toEqual([
      ["held", 0.9],
      ["high", 0.8],
      ["low", -0.5],
      ["none", nan],
      ["late", nan],
    ]);
  });

  it("puts those without a value yet last, in table order", () => {
    expect(at(0)).toEqual([
      ["held", 0.9],
      ["low", 0.1],
      ["none", nan],
      ["high", nan],
      ["late", nan],
    ]);
  });

  it("gives each partner's series key", () => {
    expect(partnersAt(s, "corr_2", 0)).toEqual([
      { key: "corr_2@other", stream: "other", value: 1 },
    ]);
  });
});
