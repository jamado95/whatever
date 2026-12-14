import { describe, expect, it } from "vitest";
import fixture from "./__fixtures__/run.manifest.json?raw";
import { parseManifest } from "./manifest";

/** Decoded is the fixture decoded, typed only as far as the tests edit it. */
interface Decoded {
  version: unknown;
  engine: {
    streams?: { kind: unknown }[];
    universes: Record<string, { pairs: unknown }>;
    features: Record<string, { value?: unknown }> | null;
    extra?: unknown;
  };
}

function decoded(): Decoded {
  return JSON.parse(fixture);
}

describe("parseManifest", () => {
  it("reads the fixture", () => {
    const m = parseManifest(decoded());
    expect(m.version).toBe(1);
    expect(m.engine.type).toBe("data_logger");
    expect(m.engine.streams).toHaveLength(10);
    expect(m.engine.streams[6]).toEqual({
      id: "BTCUSDT:1d:derived_BTCUSDT:1h:btcusdt_1h",
      symbol: "BTCUSDT",
      timeframe: "1d",
      provider: "btcusdt_1h",
      kind: "derived",
      source: "BTCUSDT:1h:btcusdt_1h",
      period: 12,
      window: 24,
    });
    expect(m.engine.universes.same_bar?.pairs).toHaveLength(7);
    expect(Object.keys(m.engine.features)).toHaveLength(11);
    expect(m.engine.features.returns_1?.value).toEqual({
      kind: "struct",
      fields: ["simple", "log"],
    });
    expect(m.engine.features["corr_100-returns_1"]?.pair).toBe(true);
    expect(m.engine.features["zscore_50-rsi_14"]?.deps).toEqual({ rsi: "rsi_14" });
    expect(m.config).toMatchObject({ engine: { type: "data_logger" } });
  });

  it("reads a null list or map as empty", () => {
    const json = decoded();
    json.engine.universes.same_bar.pairs = null;
    json.engine.features = null;
    const m = parseManifest(json);
    expect(m.engine.universes.same_bar?.pairs).toEqual([]);
    expect(m.engine.features).toEqual({});
  });

  it("drops fields it does not know", () => {
    const json = decoded();
    json.engine.extra = 1;
    expect(parseManifest(json).engine).not.toHaveProperty("extra");
  });

  it.each<[string, (j: Decoded) => void, string]>([
    [
      "version 2",
      (j) => {
        j.version = 2;
      },
      "manifest: version: 2; this UI reads 1",
    ],
    [
      "no engine.streams",
      (j) => {
        delete j.engine.streams;
      },
      "manifest: engine.streams: expected a list",
    ],
    [
      "a feature without value",
      (j) => {
        delete j.engine.features?.rsi_14?.value;
      },
      "manifest: engine.features.rsi_14.value: expected an object",
    ],
    [
      "an unknown stream kind",
      (j) => {
        const s = j.engine.streams?.[0];
        if (s) s.kind = "live";
      },
      'manifest: engine.streams[0].kind: "live", not direct or derived',
    ],
  ])("fails on %s", (_, edit, message) => {
    const json = decoded();
    edit(json);
    expect(() => parseManifest(json)).toThrow(message);
  });
});
