import { describe, expect, it } from "vitest";
import type { Manifest } from "@/model/manifest";
import { FEATURE_TYPES, featureType, matchType, resolveType } from "./registry";

describe("matchType", () => {
  it.each([
    ["engulfing_candle", "engulfing_candle"],
    ["ema_20_s2", "ema"],
    ["zscore_50-rsi_14", "zscore"],
    ["corr_100-returns_1", "corr"],
    ["returns_1", "returns"],
    ["sma_20", "sma"],
    ["foo_3", null],
    ["emax_3", null],
  ])("%s is %s", (id, type) => {
    expect(matchType(id)).toBe(type);
  });
});

describe("resolveType", () => {
  it("takes the manifest's type over the name", () => {
    const manifest = { engine: { features: { foo_3: { type: "rsi" } } } } as unknown as Manifest;
    expect(resolveType("foo_3", manifest)).toBe("rsi");
  });

  it("matches by name without a manifest", () => {
    expect(resolveType("rsi_14", null)).toBe("rsi");
  });
});

describe("FEATURE_TYPES", () => {
  it("has an entry per engine feature type", () => {
    expect(FEATURE_TYPES.map((t) => t.type).sort()).toEqual(
      ["corr", "ema", "engulfing_candle", "returns", "rsi", "sma", "vwap", "zscore"].sort(),
    );
    expect(featureType("rsi")?.lines).toEqual([30, 70]);
    expect(featureType(null)).toBeUndefined();
  });
});
