import { describe, expect, it } from "vitest";
import type { Manifest } from "@/model/manifest";
import type { ParsedRows, StreamSeries } from "@/model/run";
import rowsText from "./__fixtures__/run.jsonl?raw";
import manifestText from "./__fixtures__/run.manifest.json?raw";
import { LineSplitter } from "./lines";
import { parseManifest } from "./manifest";
import { RowsError, RowsParser } from "./rows";

const BTC_5M = "BTCUSDT:5m:btcusdt_5m";
const ETH_5M = "ETHUSDT:5m:ethusdt_5m";
const BTC_1H = "BTCUSDT:1h:btcusdt_1h";
const ETH_1H = "ETHUSDT:1h:ethusdt_1h";
const BTC_1H_R = "BTCUSDT:1h:derived_BTCUSDT:5m:btcusdt_5m";
const ETH_1H_R = "ETHUSDT:1h:derived_ETHUSDT:5m:ethusdt_5m";

function parse(text: string, manifest: Manifest | null): ParsedRows {
  const p = new RowsParser(manifest);
  const s = new LineSplitter();
  for (const line of [...s.push(text), ...s.end()]) p.push(line);
  return p.finish();
}

function stream(run: ParsedRows, id: string): StreamSeries {
  const s = run.streams.find((s) => s.id === id);
  if (!s) throw new Error(`no stream ${id}`);
  return s;
}

function values(s: StreamSeries, key: string): Float64Array {
  const v = s.series.find((x) => x.key === key)?.values;
  if (!v) throw new Error(`no series ${key} on ${s.id}`);
  return v;
}

const fixtureManifest = parseManifest(JSON.parse(manifestText));

describe("RowsParser, the fixture with its manifest", () => {
  const run = parse(rowsText, fixtureManifest);

  it("keeps the manifest's streams in table order, with or without rows", () => {
    expect(run.rows).toBe(80);
    expect(run.streams.map((s) => [s.id, s.length])).toEqual([
      ["BTCUSDT:1d:btcusdt_1d", 0],
      [BTC_1H, 1],
      [BTC_5M, 19],
      ["ETHUSDT:1d:ethusdt_1d", 0],
      [ETH_1H, 1],
      [ETH_5M, 19],
      ["BTCUSDT:1d:derived_BTCUSDT:1h:btcusdt_1h", 1],
      [BTC_1H_R, 19],
      ["ETHUSDT:1d:derived_ETHUSDT:1h:ethusdt_1h", 1],
      [ETH_1H_R, 19],
    ]);
    expect(stream(run, BTC_1H_R).description?.kind).toBe("derived");
    expect(stream(run, "BTCUSDT:1d:btcusdt_1d").timeframe).toBe("1d");
  });

  it("sorts each stream by time", () => {
    for (const s of run.streams) {
      for (let i = 1; i < s.length; i++) {
        expect(s.time[i]).toBeGreaterThanOrEqual(s.time[i - 1] as number);
      }
    }
  });

  it("reads NaN where a row has no value, and the value where it has one", () => {
    const s = stream(run, BTC_5M);
    expect(s.time[0]).toBe(1704067499999);
    expect(s.open[0]).toBe(42283.58);
    for (const x of s.series) expect(x.values[0]).toBeNaN();
    const last = s.length - 1;
    expect(s.time[last]).toBe(1704433199999);
    expect(values(s, "rsi_14")[last]).toBe(77.98918176354415);
    expect(values(s, "returns_1.log")[last]).toBe(0.0009874622406834792);
    expect(values(s, `corr_100-returns_1@${ETH_5M}`)[last]).toBe(0.9210836109211952);
  });

  it("makes a series per struct field and per pair partner, partners in table order", () => {
    const s = stream(run, BTC_1H);
    const keys = s.series.map((x) => x.key);
    expect(keys).toContain("returns_1.simple");
    expect(keys).toContain("returns_1.log");
    expect(
      s.series.filter((x) => x.feature === "corr_100-returns_1").map((x) => x.partner),
    ).toEqual([ETH_1H, BTC_1H_R, ETH_1H_R]);
    expect(values(s, `corr_100-returns_1@${BTC_1H_R}`)[0]).toBe(1);
    expect(
      stream(run, BTC_5M)
        .series.filter((x) => x.partner)
        .map((x) => x.partner),
    ).toEqual([ETH_5M]);
  });

  it("takes every composed ID's semantics from the manifest", () => {
    expect(run.features.map((f) => f.id)).toHaveLength(11);
    const byId = new Map(run.features.map((f) => [f.id, f]));
    expect(byId.get("corr_100-returns_1")).toMatchObject({ type: "corr", pair: true, fields: [] });
    expect(byId.get("returns_1")).toMatchObject({ type: "returns", fields: ["simple", "log"] });
    expect(byId.get("ema_20_s2")?.type).toBe("ema");
    expect(byId.get("engulfing_candle")?.description?.value.kind).toBe("int");
  });
});

describe("RowsParser, the fixture without its manifest", () => {
  const withManifest = parse(rowsText, fixtureManifest);
  const run = parse(rowsText, null);

  it("keeps the streams that have rows, in first-seen order", () => {
    expect(run.streams.map((s) => s.id)).toEqual([
      BTC_5M,
      ETH_5M,
      BTC_1H_R,
      ETH_1H_R,
      BTC_1H,
      ETH_1H,
      "BTCUSDT:1d:derived_BTCUSDT:1h:btcusdt_1h",
      "ETHUSDT:1d:derived_ETHUSDT:1h:ethusdt_1h",
    ]);
    expect(run.streams.every((s) => s.description === null)).toBe(true);
  });

  it("builds the same series as with the manifest", () => {
    for (const s of run.streams) {
      const m = stream(withManifest, s.id);
      expect(s.series.map((x) => x.key).sort()).toEqual(m.series.map((x) => x.key).sort());
      expect(s.close).toEqual(m.close);
    }
  });

  it("classifies a struct and a pair from their values, and types by name", () => {
    const byId = new Map(run.features.map((f) => [f.id, f]));
    expect(byId.get("returns_1")).toMatchObject({ type: "returns", pair: false });
    expect(byId.get("returns_1")?.fields).toEqual(["simple", "log"]);
    expect(byId.get("corr_100-returns_1")).toMatchObject({ type: "corr", pair: true, fields: [] });
    expect(byId.get("zscore_50-rsi_21")?.type).toBe("zscore");
    expect(byId.get("rsi_14")).toMatchObject({ type: "rsi", pair: false, description: null });
  });
});

function row(stream: string, t: number, features: Record<string, unknown> = {}): string {
  return JSON.stringify({
    stream,
    symbol: "S",
    timeframe: "5m",
    timestamp: t,
    open: 1,
    high: 2,
    low: 0,
    close: t,
    volume: 1,
    features,
  });
}

function rowsError(lines: string[], manifest: Manifest | null = null): RowsError {
  try {
    parse(lines.join("\n"), manifest);
  } catch (e) {
    if (e instanceof RowsError) return e;
    throw e;
  }
  throw new Error("parsed without error");
}

const tiny: Manifest = {
  version: 1,
  config: null,
  engine: {
    type: "data_logger",
    options: null,
    lookback: 2,
    stride_ms: 300000,
    streams: ["A", "B", "C"].map((id) => ({
      id,
      symbol: "S",
      timeframe: "5m",
      provider: "p",
      kind: "direct" as const,
      source: "",
      period: 1,
      window: 1,
    })),
    universes: {},
    features: {
      x: {
        id: "x",
        type: "x",
        variant: "x",
        universe: "",
        pair: false,
        lookback: 1,
        value: { kind: "float" },
      },
      r: {
        id: "r",
        type: "r",
        variant: "r",
        universe: "",
        pair: false,
        lookback: 1,
        value: { kind: "struct", fields: ["simple", "log"] },
      },
      c: {
        id: "c",
        type: "c",
        variant: "c",
        universe: "",
        pair: true,
        lookback: 1,
        value: { kind: "float" },
        pairs: [["A", "B"]],
      },
    },
  },
};

describe("RowsParser, inline rows", () => {
  it("sorts a stream that arrives out of order, keeping duplicate times", () => {
    const run = parse(
      [row("A", 3, { x: 30 }), row("A", 1, { x: 10 }), row("A", 1), row("A", 2, { x: 20 })].join(
        "\n",
      ),
      null,
    );
    const a = stream(run, "A");
    expect([...a.time]).toEqual([1, 1, 2, 3]);
    expect([...values(a, "x")]).toEqual([10, Number.NaN, 20, 30]);
    expect([...a.close]).toEqual([1, 1, 2, 3]);
  });

  it("calls an object a struct when a key is not a stream of the run", () => {
    const run = parse(
      [row("A", 1, { o: { B: 1 } }), row("B", 1, { o: { A: 1, z: 2 } })].join("\n"),
      null,
    );
    expect(run.features[0]).toMatchObject({ id: "o", pair: false, fields: ["B", "A", "z"] });
  });

  it.each<[string, string[], Manifest | null, number, string]>([
    ["a line that is not JSON", [row("A", 1), "{oops"], null, 2, "not JSON"],
    ["a blank line, counted", ["", "[]"], null, 2, "not an object"],
    [
      "a row without a timestamp",
      ['{"stream":"A","symbol":"S","timeframe":"5m"}'],
      null,
      1,
      "timestamp is not a number",
    ],
    [
      "a string value",
      [row("A", 1, { x: "a" })],
      null,
      1,
      "feature x: not a number or an object of numbers",
    ],
    [
      "an object of strings",
      [row("A", 1, { o: { k: "v" } })],
      null,
      1,
      "feature o: k is not a number",
    ],
    [
      "a number, then an object",
      [row("A", 1, { x: 1 }), row("A", 2, { x: { k: 1 } })],
      null,
      2,
      "feature x: an object, but a number on line 1",
    ],
    ["a stream not in the manifest", [row("Z", 1)], tiny, 1, "stream Z is not in the manifest"],
    [
      "an ID not in the manifest",
      [row("A", 1, { y: 1 })],
      tiny,
      1,
      "feature y is not in the manifest",
    ],
    [
      "an object for a float",
      [row("A", 1, { x: { k: 1 } })],
      tiny,
      1,
      "feature x: an object, but the manifest declares a float",
    ],
    [
      "a number for a pair",
      [row("A", 1, { c: 1 })],
      tiny,
      1,
      "feature c: a number, but the manifest declares a pair",
    ],
    [
      "a field not in the manifest",
      [row("A", 1, { r: { simple: 1, cum: 2 } })],
      tiny,
      1,
      "feature r: field cum is not in the manifest",
    ],
    [
      "a partner not paired",
      [row("A", 1, { c: { C: 1 } })],
      tiny,
      1,
      "feature c: A has no pair with C in the manifest",
    ],
  ])("fails on %s", (_, lines, manifest, line, message) => {
    const e = rowsError(lines, manifest);
    expect(e.line).toBe(line);
    expect(e.message).toBe(`line ${line}: ${message}`);
  });

  it("accepts a pair partner from either end of the manifest's pair", () => {
    const run = parse(
      [row("A", 1, { c: { B: 0.5 } }), row("B", 1, { c: { A: 0.5 } })].join("\n"),
      tiny,
    );
    expect(values(stream(run, "B"), "c@A")[0]).toBe(0.5);
    expect(stream(run, "C").length).toBe(0);
  });
});
