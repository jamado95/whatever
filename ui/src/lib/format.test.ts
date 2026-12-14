import { describe, expect, it } from "vitest";
import { formatBytes, formatCount, formatTime } from "./format";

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
