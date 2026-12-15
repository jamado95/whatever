import type { StreamSeries } from "./run";

/**
 * StreamName is what tells a stream from the others of its run in few words: symbol, timeframe, and
 * tags only where they say something. The stream ID stays its identity.
 */
export interface StreamName {
  symbol: string;
  timeframe: string;
  rolling: string | null; // a rolling stream's source timeframe, `5m`; null when direct
  source: string | null; // a rolling stream's source ID
  provider: string | null; // only when another stream reads the same without it
}

// A derived stream's provider is this and its source's ID (internal/protocol/subscription.go).
const DERIVED = "derived_";

type Named = Pick<StreamSeries, "id" | "symbol" | "timeframe" | "description">;

/** sourceOf returns a rolling stream's source ID: the manifest's, else the one its own ID holds. */
function sourceOf(s: Named): string | null {
  if (s.description) return s.description.kind === "derived" ? s.description.source : null;
  const provider = s.id.slice(`${s.symbol}:${s.timeframe}:`.length);
  return provider.startsWith(DERIVED) ? provider.slice(DERIVED.length) : null;
}

/** streamNames names every stream of a run, by stream ID. */
export function streamNames(streams: readonly Named[]): Map<string, StreamName> {
  const names = new Map<string, StreamName>();
  for (const s of streams) {
    const source = sourceOf(s);
    const rolling = source?.split(":")[1] ?? null;
    const { symbol, timeframe } = s;
    names.set(s.id, { symbol, timeframe, rolling, source, provider: null });
  }

  const read = (n: StreamName) => `${n.symbol} ${n.timeframe} ${n.rolling}`;
  const count = new Map<string, number>();
  for (const n of names.values()) count.set(read(n), (count.get(read(n)) ?? 0) + 1);
  for (const [id, n] of names) {
    if ((count.get(read(n)) ?? 0) > 1) n.provider = id.slice(id.lastIndexOf(":") + 1);
  }
  return names;
}

/** nameText is a stream's name on one line of text: `BTCUSDT 1h rolling 5m`. */
export function nameText(n: StreamName): string {
  const tags = [n.rolling && `rolling ${n.rolling}`, n.provider].filter(Boolean);
  return [n.symbol, n.timeframe, ...tags].join(" ");
}
