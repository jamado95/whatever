import { describe, expect, it } from "vitest";
import type { LineSpec, PaneSpec } from "@/charts/spec";
import type { Manifest } from "@/model/manifest";
import type { FeatureInfo, ParsedRows, StreamSeries } from "@/model/run";
import { streamNames } from "@/model/streamName";
import rowsText from "@/parsers/__fixtures__/run.jsonl?raw";
import manifestText from "@/parsers/__fixtures__/run.manifest.json?raw";
import { LineSplitter } from "@/parsers/lines";
import { parseManifest } from "@/parsers/manifest";
import { RowsParser } from "@/parsers/rows";
import { featureGroups, groupDrawn, LayoutError, streamLayout } from "./layout";

const BTC_5M = "BTCUSDT:5m:btcusdt_5m";
const ETH_5M = "ETHUSDT:5m:ethusdt_5m";

function parse(manifest: Manifest | null): ParsedRows {
  const p = new RowsParser(manifest);
  const s = new LineSplitter();
  for (const line of [...s.push(rowsText), ...s.end()]) p.push(line);
  return p.finish();
}

function stream(run: ParsedRows, id: string): StreamSeries {
  const s = run.streams.find((s) => s.id === id);
  if (!s) throw new Error(`no stream ${id}`);
  return s;
}

function pane(panes: PaneSpec[], id: string): PaneSpec {
  const p = panes.find((p) => p.id === id);
  if (!p) throw new Error(`no pane ${id}`);
  return p;
}

const lines = (p: PaneSpec) =>
  p.series.filter((s): s is LineSpec => s.kind === "line").map((s) => [s.key, s.slot]);

const withManifest = parse(parseManifest(JSON.parse(manifestText)));
const btc = stream(withManifest, BTC_5M);

describe("streamLayout, BTCUSDT 5m with its manifest", () => {
  const { time, panes } = streamLayout(btc, withManifest.features);

  it("draws price, the registry's panes in its order, then volume", () => {
    expect(panes.map((p) => p.id)).toEqual(["price", "rsi", "zscore", "returns", "corr", "volume"]);
    expect(panes.map((p) => p.stretch)).toEqual([3, 1, 1, 1, 1, 1]);
    expect(time).toHaveLength(19);
  });

  it("puts candles, overlays and markers on the price pane", () => {
    const price = pane(panes, "price");
    expect(price.series.map((s) => s.kind)).toEqual([
      "candles",
      "line",
      "line",
      "markers",
      "line",
      "line",
    ]);
    expect(lines(price)).toEqual([
      ["ema_20_s2", 0],
      ["ema_50_s2", 1],
      ["vwap_20", 2],
      ["vwap_50", 3],
    ]);
    expect(price.series.every((s) => s.kind !== "line" || s.palette === "overlay")).toBe(true);
  });

  it("groups a struct's fields and a pair's partners under their feature, not a plain feature", () => {
    const names = streamNames(withManifest.streams);
    const btc1h = stream(withManifest, "BTCUSDT:1h:btcusdt_1h");
    const { panes } = streamLayout(btc1h, withManifest.features, { names });
    const named = (id: string) =>
      pane(panes, id).series.map((s) => [s.group, s.label, s.kind === "line" ? s.stream : null]);
    expect(named("returns")).toEqual([
      ["returns_1", "simple", undefined],
      ["returns_1", "log", undefined],
    ]);
    const corr = "corr_100-returns_1";
    expect(named("corr")).toEqual([
      [corr, "ETHUSDT 1h", "ETHUSDT:1h:ethusdt_1h"],
      [corr, "BTCUSDT 1h rolling 5m", "BTCUSDT:1h:derived_BTCUSDT:5m:btcusdt_5m"],
      [corr, "ETHUSDT 1h rolling 5m", "ETHUSDT:1h:derived_ETHUSDT:5m:ethusdt_5m"],
    ]);
    expect(named("rsi")[0]).toEqual([undefined, "rsi_14", undefined]);
  });

  it("names a partner by its stream ID when the run does not name it", () => {
    expect(pane(panes, "corr").series[0]).toMatchObject({
      key: `corr_100-returns_1@${ETH_5M}`,
      label: ETH_5M,
    });
  });

  it("steps a partner with gaps in the rows shown, and nothing else", () => {
    // A value on every third row, none in between.
    const values = Float64Array.from(btc.time, (_, i) => (i % 3 === 0 ? 0.5 : Number.NaN));
    const sparse: StreamSeries = {
      ...btc,
      series: btc.series.map((s) =>
        s.partner !== undefined || s.key === "rsi_14" ? { ...s, values } : s,
      ),
    };
    const stepped = (opts?: { from: number; to: number }) =>
      streamLayout(sparse, withManifest.features, opts)
        .panes.flatMap((p) => p.series)
        .filter((s) => s.kind === "line" && s.steps)
        .map((s) => s.key);
    expect(stepped()).toEqual([`corr_100-returns_1@${ETH_5M}`]);
    const end = Math.ceil((btc.time[3] as number) / 1000) * 1000;
    expect(stepped({ from: end, to: end })).toEqual([]);
  });

  it("marks each engulfing 1 and -1", () => {
    const m = pane(panes, "price").series.find((s) => s.kind === "markers");
    if (m?.kind !== "markers") throw new Error("no markers");
    const signals = [...m.values].filter((v) => v === 1 || v === -1).length;
    expect(m.markers).toHaveLength(signals);
  });

  it("gives rsi its lines and range", () => {
    const rsi = pane(panes, "rsi");
    expect(rsi.lines).toEqual([30, 70]);
    expect(rsi.range).toEqual([0, 100]);
    expect(lines(rsi)).toEqual([
      ["rsi_14", 0],
      ["rsi_21", 1],
    ]);
  });

  it("draws a struct's fields and a pair's partners as lines", () => {
    expect(lines(pane(panes, "returns"))).toEqual([
      ["returns_1.simple", 0],
      ["returns_1.log", 1],
    ]);
    expect(lines(pane(panes, "corr"))).toEqual([[`corr_100-returns_1@${ETH_5M}`, 0]]);
    expect(pane(panes, "corr").range).toEqual([-1, 1]);
    expect(pane(panes, "zscore").range).toBeUndefined();
  });
});

describe("streamLayout options", () => {
  it("keeps a series' colour when another is left out, and drops an emptied pane", () => {
    const one = streamLayout(btc, withManifest.features, { off: new Set(["rsi_14"]) });
    expect(lines(pane(one.panes, "rsi"))).toEqual([["rsi_21", 1]]);
    const none = streamLayout(btc, withManifest.features, { off: new Set(["rsi_14", "rsi_21"]) });
    expect(none.panes.map((p) => p.id)).not.toContain("rsi");
  });

  describe("partners left out", () => {
    const btc1h = stream(withManifest, "BTCUSDT:1h:btcusdt_1h");
    const corr = "corr_100-returns_1";
    const keys = btc1h.series.filter((s) => s.feature === corr).map((s) => s.key);

    it("keep the others' slots, each knowing its pair's partners", () => {
      const { panes } = streamLayout(btc1h, withManifest.features, { off: new Set([keys[0]]) });
      const corrPane = pane(panes, "corr");
      expect(lines(corrPane)).toEqual([
        [keys[1], 1],
        [keys[2], 2],
      ]);
      expect(corrPane.series.map((s) => s.kind === "line" && s.partners)).toEqual([3, 3]);
    });

    it("drop the pane when all are, the menu still listing the feature", () => {
      const { panes } = streamLayout(btc1h, withManifest.features, { off: new Set(keys) });
      expect(panes.map((p) => p.id)).not.toContain("corr");
      const group = featureGroups(btc1h, withManifest.features).find((g) => g.pane === "corr");
      expect(group?.features).toEqual([{ id: corr, type: "corr", partners: keys }]);
    });
  });

  it("leaves volume out", () => {
    const { panes } = streamLayout(btc, withManifest.features, { volume: false });
    expect(panes.map((p) => p.id)).not.toContain("volume");
  });

  it("draws the price as a line, changing only that and where the markers sit", () => {
    // The fixture's stream has no engulfing signal.
    const values = Float64Array.from(btc.time, (_, i) => [0, 1, -1][i % 3] as number);
    const signals: StreamSeries = {
      ...btc,
      series: btc.series.map((s) => (s.key === "engulfing_candle" ? { ...s, values } : s)),
    };
    const candles = streamLayout(signals, withManifest.features);
    const line = streamLayout(signals, withManifest.features, { price: "line" });
    const shape = (panes: PaneSpec[]) =>
      panes.map((p) => [p.id, p.series.map((s) => [s.key, s.kind]), lines(p)]);
    expect(shape(line.panes)).toEqual(shape(candles.panes));

    const [was, is] = [candles, line].map((c) => pane(c.panes, "price").series[0]);
    expect(was).toMatchObject({ kind: "candles", draw: "candles" });
    expect(is).toEqual({ ...was, draw: "line" });

    const marks = (panes: PaneSpec[]) => {
      const m = pane(panes, "price").series.find((s) => s.kind === "markers");
      return m?.kind === "markers" ? m.markers : [];
    };
    expect(marks(line.panes)).toHaveLength(12);
    expect(marks(line.panes).map((m) => m.time)).toEqual(marks(candles.panes).map((m) => m.time));
    expect(marks(line.panes).every((m) => m.position.startsWith("atPrice"))).toBe(true);
  });

  it("slices by bar end, both ends inclusive", () => {
    const end = (i: number) => Math.ceil((btc.time[i] as number) / 1000) * 1000;
    const { time, first, panes } = streamLayout(btc, withManifest.features, {
      from: end(2),
      to: end(5),
    });
    expect([...time]).toEqual([...btc.time.subarray(2, 6)]);
    expect(first).toBe(2);
    expect(pane(panes, "volume").series[0]).toMatchObject({ data: { length: 4 } });
  });

  it("refuses a stream without rows, or with two rows on one bar", () => {
    const empty = stream(withManifest, "BTCUSDT:1d:btcusdt_1d");
    expect(() => streamLayout(empty, withManifest.features)).toThrow(LayoutError);
    const twice = {
      ...btc,
      time: Float64Array.from(btc.time, (t, i) => (i === 3 ? btc.time[2] : t) as number),
    };
    expect(() => streamLayout(twice, withManifest.features)).toThrow(
      /rows 3 and 4 share the bar ending/,
    );
  });
});

describe("streamLayout, other sources of semantics", () => {
  it("draws the same panes without the manifest", () => {
    const run = parse(null);
    const { panes } = streamLayout(stream(run, BTC_5M), run.features);
    expect(panes.map((p) => p.id)).toEqual(["price", "rsi", "zscore", "returns", "corr", "volume"]);
  });

  it("gives a type without an entry a pane of its own, after the registry's", () => {
    const foo: FeatureInfo = {
      id: "foo_3",
      type: null,
      pair: false,
      fields: [],
      description: null,
    };
    const s: StreamSeries = {
      ...btc,
      series: [
        { key: "foo_3", feature: "foo_3", values: new Float64Array(btc.length) },
        ...btc.series,
      ],
    };
    const { panes } = streamLayout(s, [foo, ...withManifest.features]);
    expect(panes.map((p) => p.id)).toEqual([
      "price",
      "rsi",
      "zscore",
      "returns",
      "corr",
      "foo_3",
      "volume",
    ]);
    expect(pane(panes, "foo_3").lines).toEqual([]);
  });
});

describe("featureGroups", () => {
  it("tells whether all of a pane's features are drawn, some, or none", () => {
    const rsi = featureGroups(btc, withManifest.features).find((g) => g.pane === "rsi");
    if (!rsi) throw new Error("no rsi");
    expect(groupDrawn(rsi, new Set())).toBe("all");
    expect(groupDrawn(rsi, new Set(["rsi_14"]))).toBe("some");
    expect(groupDrawn(rsi, new Set(["rsi_14", "rsi_21"]))).toBe("none");
  });

  it("lists composed IDs by pane", () => {
    expect(
      featureGroups(btc, withManifest.features).map((g) => [g.pane, g.features.map((f) => f.id)]),
    ).toEqual([
      ["price", ["ema_20_s2", "ema_50_s2", "engulfing_candle", "vwap_20", "vwap_50"]],
      ["rsi", ["rsi_14", "rsi_21"]],
      ["zscore", ["zscore_50-rsi_14", "zscore_50-rsi_21"]],
      ["returns", ["returns_1"]],
      ["corr", ["corr_100-returns_1"]],
    ]);
  });
});
