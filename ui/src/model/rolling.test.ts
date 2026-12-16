import { describe, expect, it } from "vitest";
import rowsText from "@/parsers/__fixtures__/run.jsonl?raw";
import manifestText from "@/parsers/__fixtures__/run.manifest.json?raw";
import { LineSplitter } from "@/parsers/lines";
import { parseManifest } from "@/parsers/manifest";
import { RowsParser } from "@/parsers/rows";
import { closedBars, timeframeMs } from "./rolling";
import type { StreamSeries } from "./run";

const HOUR = 3_600_000;
const parser = new RowsParser(parseManifest(JSON.parse(manifestText)));
const splitter = new LineSplitter();
for (const line of [...splitter.push(rowsText), ...splitter.end()]) parser.push(line);
const run = parser.finish();

function stream(id: string): StreamSeries {
  const s = run.streams.find((s) => s.id === id);
  if (!s) throw new Error(`no stream ${id}`);
  return s;
}

describe("timeframeMs", () => {
  it.each([
    ["1m", 60_000],
    ["5m", 300_000],
    ["15m", 900_000],
    ["1h", HOUR],
    ["1d", 24 * HOUR],
    ["1w", null],
  ])("%s", (timeframe, want) => {
    expect(timeframeMs(timeframe)).toBe(want);
  });
});

describe("closedBars", () => {
  it.each(["BTCUSDT", "ETHUSDT"])("leaves %s's rolling 1h with the direct 1h's bar", (symbol) => {
    const low = symbol.toLowerCase();
    const closed = closedBars(stream(`${symbol}:1h:derived_${symbol}:5m:${low}_5m`), HOUR);
    const direct = stream(`${symbol}:1h:${low}_1h`);
    expect(closed.length).toBe(1);
    expect([...closed.time]).toEqual([...direct.time]);
    for (const k of ["open", "high", "low", "close", "volume"] as const) {
      expect(closed[k][0]).toBeCloseTo(direct[k][0] as number, 6);
    }
    const plain = direct.series.filter((s) => s.partner === undefined);
    expect(plain.length).toBeGreaterThan(0);
    for (const s of plain) {
      const mine = closed.series.find((x) => x.key === s.key);
      expect(mine?.values).toHaveLength(1);
      expect(mine?.values[0]).toBeCloseTo(s.values[0] as number, 6);
    }
  });

  it("leaves nothing of a run with no window's end in it", () => {
    const closed = closedBars(stream("BTCUSDT:1d:derived_BTCUSDT:1h:btcusdt_1h"), 24 * HOUR);
    expect(closed.length).toBe(0);
    expect(closed.time).toHaveLength(0);
  });

  it("keeps a first bar covering less than its window", () => {
    // closes from 00:35 to 02:00, every 5m: the 01:00 bar covers 30m
    const time = Float64Array.from({ length: 18 }, (_, i) => (35 + 5 * i) * 60_000 - 1);
    const one = { time, length: 18, series: [] } as unknown as StreamSeries;
    const empty = new Float64Array(18);
    const s = { ...one, open: empty, high: empty, low: empty, close: empty, volume: empty };
    expect([...closedBars(s, HOUR).time]).toEqual([HOUR - 1, 2 * HOUR - 1]);
  });
});
