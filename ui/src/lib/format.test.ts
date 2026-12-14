import { describe, expect, it } from "vitest";
import {
  formatBytes,
  formatClose,
  formatCount,
  formatPrice,
  formatTime,
  formatValue,
  parseUtc,
} from "./format";

describe("formatTime", () => {
  it("shows a close time in UTC, to the second", () => {
    expect(formatTime(1704067499999)).toBe("2024-01-01 00:04:59");
  });
});

describe("formatBytes", () => {
  it.each([
    [999, "999 B"],
    [1000, "1.0 KB"],
    [15970, "16 KB"],
    [26067445, "26 MB"],
    [2_500_000_000, "2.5 GB"],
    [5e12, "5000 GB"],
  ])("%d is %s", (n, s) => {
    expect(formatBytes(n)).toBe(s);
  });
});

describe("formatCount", () => {
  it("groups thousands", () => {
    expect(formatCount(43400)).toBe("43,400");
  });
});

describe("formatClose", () => {
  it("shows a close as its bar's end", () => {
    expect(formatClose(1704067499999)).toBe("2024-01-01 00:05:00");
  });
});

describe("formatValue", () => {
  it.each([
    [0.0009874622406834792, "0.0009875"],
    [-0.0968, "-0.0968"],
    [1, "1"],
    [77.98918176354415, "77.99"],
    [47950.12, "47950"],
    [0, "0"],
    [Number.NaN, "—"],
  ])("%d is %s", (v, s) => {
    expect(formatValue(v)).toBe(s);
  });
});

describe("formatPrice", () => {
  it.each([
    [47950.1, "47950.10"],
    [2.5, "2.50"],
    [0.08123456, "0.08123"],
    [Number.NaN, "—"],
  ])("%d is %s", (v, s) => {
    expect(formatPrice(v)).toBe(s);
  });
});

describe("parseUtc", () => {
  it.each([
    ["2024-01-02", Date.UTC(2024, 0, 2)],
    ["2024-01-02 03:04", Date.UTC(2024, 0, 2, 3, 4)],
    ["2024-01-02T03:04:05", Date.UTC(2024, 0, 2, 3, 4, 5)],
    [" 2024-01-02 ", Date.UTC(2024, 0, 2)],
  ])("reads %s", (text, ms) => {
    expect(parseUtc(text)).toBe(ms);
  });

  it.each(["", "2024-1-2", "2024-02-30", "2024-01-02 24:00", "2024-01-02 03", "yesterday"])(
    "refuses %j",
    (text) => {
      expect(parseUtc(text)).toBeNull();
    },
  );
});
