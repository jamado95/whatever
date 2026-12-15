import { describe, expect, it } from "vitest";
import type { FeatureInfo, StreamSeries } from "@/model/run";
import { groupByType, type StreamFeature, streamFeatures } from "./summary";

const none = new Float64Array(0);

describe("streamFeatures", () => {
  it("groups a stream's series by composed ID, with fields and partners", () => {
    const stream = {
      series: [
        { key: "rsi_14", feature: "rsi_14", values: none },
        { key: "returns_1.simple", feature: "returns_1", field: "simple", values: none },
        { key: "returns_1.log", feature: "returns_1", field: "log", values: none },
        { key: "c@B", feature: "c", partner: "B", values: none },
        { key: "c@C", feature: "c", partner: "C", values: none },
      ],
    } as unknown as StreamSeries;
    const features: FeatureInfo[] = [
      { id: "rsi_14", type: "rsi", pair: false, fields: [], description: null },
      {
        id: "returns_1",
        type: "returns",
        pair: false,
        fields: ["simple", "log"],
        description: null,
      },
    ];
    expect(streamFeatures(stream, features)).toEqual([
      { id: "rsi_14", type: "rsi", fields: [], partners: [] },
      { id: "returns_1", type: "returns", fields: ["simple", "log"], partners: [] },
      { id: "c", type: null, fields: [], partners: ["B", "C"] },
    ]);
  });
});

describe("groupByType", () => {
  const f = (id: string, type: string | null): StreamFeature => ({
    id,
    type,
    fields: [],
    partners: [],
  });
  const groups = (features: StreamFeature[]) =>
    groupByType(features).map((g) => [g.name, g.variants.map((v) => v.params)]);

  it("lists each type once, with what its IDs add to it", () => {
    expect(
      groups([
        f("ema_20_s2", "ema"),
        f("engulfing_candle", "engulfing_candle"),
        f("ema_50_s2", "ema"),
        f("zscore_50-rsi_14", "zscore"),
      ]),
    ).toEqual([
      ["ema", ["20_s2", "50_s2"]],
      ["engulfing_candle", [""]],
      ["zscore", ["50-rsi_14"]],
    ]);
  });

  it("keeps the whole ID when the type is unknown or does not start it", () => {
    expect(groups([f("foo_3", null), f("bar_1", "rsi")])).toEqual([
      ["foo_3", [""]],
      ["rsi", ["bar_1"]],
    ]);
  });
});
