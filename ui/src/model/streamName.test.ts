import { describe, expect, it } from "vitest";
import type { StreamDescription } from "./manifest";
import { nameText, streamNames } from "./streamName";

const stream = (id: string, source?: string) => {
  const [symbol = "", timeframe = ""] = id.split(":");
  const kind = source ? "derived" : "direct";
  const description = { id, symbol, timeframe, kind, source: source ?? "" } as StreamDescription;
  return { id, symbol, timeframe, description };
};
const bare = (id: string) => ({ ...stream(id), description: null });

const BTC_5M = "BTCUSDT:5m:btcusdt_5m";
const BTC_1H = "BTCUSDT:1h:btcusdt_1h";
const BTC_1H_R = `BTCUSDT:1h:derived_${BTC_5M}`;

describe("streamNames", () => {
  it("tags a rolling stream with its source's timeframe, and a direct one with nothing", () => {
    const names = streamNames([stream(BTC_5M), stream(BTC_1H), stream(BTC_1H_R, BTC_5M)]);
    expect(names.get(BTC_1H)).toEqual({
      symbol: "BTCUSDT",
      timeframe: "1h",
      rolling: null,
      source: null,
      provider: null,
    });
    expect(names.get(BTC_1H_R)).toEqual({
      symbol: "BTCUSDT",
      timeframe: "1h",
      rolling: "5m",
      source: BTC_5M,
      provider: null,
    });
  });

  it("reads a rolling stream from its ID without a manifest", () => {
    const names = streamNames([bare(BTC_5M), bare(BTC_1H), bare(BTC_1H_R)]);
    expect(names.get(BTC_1H_R)).toMatchObject({ rolling: "5m", source: BTC_5M });
    expect(names.get(BTC_1H)?.rolling).toBeNull();
  });

  it("adds the provider only to streams that read the same without it", () => {
    const ids = [
      "BTCUSDT:5m:binance",
      "BTCUSDT:5m:kraken",
      "BTCUSDT:1h:derived_BTCUSDT:5m:binance",
      "BTCUSDT:1h:derived_BTCUSDT:5m:kraken",
      "BTCUSDT:1h:binance",
    ];
    const names = streamNames(ids.map(bare));
    expect(ids.map((id) => names.get(id)?.provider)).toEqual([
      "binance",
      "kraken",
      "binance",
      "kraken",
      null,
    ]);
  });
});

describe("nameText", () => {
  it("writes the name and its tags on one line", () => {
    const n = { symbol: "BTCUSDT", timeframe: "1h", rolling: null, source: null, provider: null };
    expect(nameText(n)).toBe("BTCUSDT 1h");
    expect(nameText({ ...n, rolling: "5m", source: BTC_5M, provider: "kraken" })).toBe(
      "BTCUSDT 1h rolling 5m kraken",
    );
  });
});
