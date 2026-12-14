import { matchType } from "@/features/registry";
import type { FeatureDescription, Manifest, StreamDescription } from "@/model/manifest";
import { type FeatureInfo, type ParsedRows, type Series, seriesKey } from "@/model/run";

/** RowsError names the line of the rows file that the parser rejects. */
export class RowsError extends Error {
  readonly line: number;

  constructor(line: number, message: string) {
    super(`line ${line}: ${message}`);
    this.name = "RowsError";
    this.line = line;
  }
}

/** Column is a growable Float64Array, NaN wherever nothing was set. */
class Column {
  private data = new Float64Array(64).fill(Number.NaN);

  set(i: number, v: number): void {
    if (i >= this.data.length) this.grow(i + 1);
    this.data[i] = v;
  }

  /** take returns the first n values, reordered by order when given. */
  take(n: number, order: number[] | null): Float64Array {
    if (n > this.data.length) this.grow(n);
    if (!order) return this.data.slice(0, n);
    const out = new Float64Array(n);
    for (let i = 0; i < n; i++) out[i] = this.data[order[i] as number] as number;
    return out;
  }

  private grow(n: number): void {
    let cap = this.data.length * 2;
    while (cap < n) cap *= 2;
    const data = new Float64Array(cap).fill(Number.NaN);
    data.set(this.data);
    this.data = data;
  }
}

const OHLCV = ["open", "high", "low", "close", "volume"] as const;

interface StreamState {
  symbol: string;
  timeframe: string;
  rows: number;
  sorted: boolean;
  lastTime: number;
  time: Column;
  ohlcv: Record<(typeof OHLCV)[number], Column>;
  values: Map<string, Map<string | null, Column>>; // composed ID → field or partner (null: plain)
}

interface FeatureState {
  shape: "number" | "object";
  line: number; // where the shape was first seen
  keys: Set<string>; // an object's keys, first-seen order
}

interface Row {
  stream: string;
  symbol: string;
  timeframe: string;
  timestamp: number;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  features: Record<string, unknown>;
}

/**
 * RowsParser builds a run's columns from its rows, one line at a time. With a manifest, every row
 * must agree with it: its stream, its composed IDs, their value kind, and their struct fields or pair
 * partners. Without one, a number is a plain series, and an object a pair when every key across the
 * rows is a stream of the run, else a struct.
 */
export class RowsParser {
  private line = 0;
  private rows = 0;
  private readonly streams = new Map<string, StreamState>();
  private readonly features = new Map<string, FeatureState>();
  private readonly manifest: Manifest | null;
  private readonly described: Map<string, StreamDescription>;
  private readonly partners = new Map<string, Map<string, Set<string>>>(); // pair ID → stream → partners

  constructor(manifest: Manifest | null) {
    this.manifest = manifest;
    this.described = new Map(manifest?.engine.streams.map((s) => [s.id, s]));
  }

  /** push parses one line; a blank line is skipped, though counted. */
  push(line: string): void {
    this.line++;
    if (line.trim() === "") return;
    let json: unknown;
    try {
      json = JSON.parse(line);
    } catch {
      throw this.error("not JSON");
    }
    const row = this.row(json);
    const st = this.stream(row);
    const i = st.rows++;
    if (row.timestamp < st.lastTime) st.sorted = false;
    st.lastTime = row.timestamp;
    st.time.set(i, row.timestamp);
    for (const k of OHLCV) st.ohlcv[k].set(i, row[k]);
    for (const [id, v] of Object.entries(row.features)) this.value(st, row.stream, i, id, v);
    this.rows++;
  }

  /** finish returns the columns: streams in the manifest's table order, else first seen. */
  finish(): ParsedRows {
    const info = this.featureInfo();
    const ids = this.manifest
      ? this.manifest.engine.streams.map((s) => s.id)
      : [...this.streams.keys()];
    const rank = new Map(ids.map((id, i) => [id, i]));
    const streams = ids.map((id) => {
      const st = this.streams.get(id) ?? this.emptyStream(id);
      const order = st.sorted ? null : stableOrder(st.time, st.rows);
      const n = st.rows;
      return {
        id,
        symbol: st.symbol,
        timeframe: st.timeframe,
        description: this.described.get(id) ?? null,
        length: n,
        time: st.time.take(n, order),
        open: st.ohlcv.open.take(n, order),
        high: st.ohlcv.high.take(n, order),
        low: st.ohlcv.low.take(n, order),
        close: st.ohlcv.close.take(n, order),
        volume: st.ohlcv.volume.take(n, order),
        series: this.series(st, info, rank, order),
      };
    });
    return { streams, features: [...info.values()], rows: this.rows };
  }

  private error(message: string): RowsError {
    return new RowsError(this.line, message);
  }

  private row(json: unknown): Row {
    if (typeof json !== "object" || json === null || Array.isArray(json)) {
      throw this.error("not an object");
    }
    const r = json as Record<string, unknown>;
    for (const k of ["stream", "symbol", "timeframe"]) {
      if (typeof r[k] !== "string") throw this.error(`${k} is not a string`);
    }
    for (const k of ["timestamp", ...OHLCV]) {
      if (typeof r[k] !== "number") throw this.error(`${k} is not a number`);
    }
    const f = r.features;
    if (typeof f !== "object" || f === null || Array.isArray(f)) {
      throw this.error("features is not an object");
    }
    return r as unknown as Row;
  }

  private stream(row: Row): StreamState {
    let st = this.streams.get(row.stream);
    if (!st) {
      if (this.manifest && !this.described.has(row.stream)) {
        throw this.error(`stream ${row.stream} is not in the manifest`);
      }
      st = newStream(row.symbol, row.timeframe);
      this.streams.set(row.stream, st);
    }
    return st;
  }

  private emptyStream(id: string): StreamState {
    const d = this.described.get(id);
    return newStream(d?.symbol ?? "", d?.timeframe ?? "");
  }

  private value(st: StreamState, stream: string, i: number, id: string, v: unknown): void {
    const d = this.manifest?.engine.features[id];
    if (this.manifest && !d) throw this.error(`feature ${id} is not in the manifest`);

    const shape = typeof v === "number" ? "number" : isObject(v) ? "object" : null;
    if (!shape) throw this.error(`feature ${id}: not a number or an object of numbers`);
    if (d) {
      const want = d.pair || d.value.kind === "struct" ? "object" : "number";
      if (shape !== want) {
        const declared = d.pair ? "a pair" : `a ${d.value.kind}`;
        throw this.error(`feature ${id}: ${a(shape)}, but the manifest declares ${declared}`);
      }
    }

    let f = this.features.get(id);
    if (!f) {
      f = { shape, line: this.line, keys: new Set() };
      this.features.set(id, f);
    } else if (f.shape !== shape) {
      throw this.error(`feature ${id}: ${a(shape)}, but ${a(f.shape)} on line ${f.line}`);
    }

    let cols = st.values.get(id);
    if (!cols) {
      cols = new Map();
      st.values.set(id, cols);
    }
    if (typeof v === "number") {
      column(cols, null).set(i, v);
      return;
    }
    for (const [k, x] of Object.entries(v as Record<string, unknown>)) {
      if (typeof x !== "number") throw this.error(`feature ${id}: ${k} is not a number`);
      if (d) this.checkKey(d, stream, k);
      f.keys.add(k);
      column(cols, k).set(i, x);
    }
  }

  private checkKey(d: FeatureDescription, stream: string, k: string): void {
    if (!d.pair) {
      if (!d.value.fields?.includes(k)) {
        throw this.error(`feature ${d.id}: field ${k} is not in the manifest`);
      }
      return;
    }
    if (!this.partnersOf(d).get(stream)?.has(k)) {
      throw this.error(`feature ${d.id}: ${stream} has no pair with ${k} in the manifest`);
    }
  }

  private partnersOf(d: FeatureDescription): Map<string, Set<string>> {
    let m = this.partners.get(d.id);
    if (!m) {
      m = new Map();
      for (const [x, y] of d.pairs ?? []) {
        for (const [s, p] of [
          [x, y],
          [y, x],
        ] as const) {
          let set = m.get(s);
          if (!set) {
            set = new Set();
            m.set(s, set);
          }
          set.add(p);
        }
      }
      this.partners.set(d.id, m);
    }
    return m;
  }

  /** featureInfo describes every composed ID: the manifest's, else those the rows hold. */
  private featureInfo(): Map<string, FeatureInfo> {
    const info = new Map<string, FeatureInfo>();
    if (this.manifest) {
      for (const d of Object.values(this.manifest.engine.features)) {
        info.set(d.id, {
          id: d.id,
          type: d.type,
          pair: d.pair,
          fields: d.value.fields ?? [],
          description: d,
        });
      }
      return info;
    }
    const streams = new Set(this.streams.keys());
    for (const [id, f] of this.features) {
      const pair = f.shape === "object" && [...f.keys].every((k) => streams.has(k));
      const fields = f.shape === "object" && !pair ? [...f.keys] : [];
      info.set(id, { id, type: matchType(id), pair, fields, description: null });
    }
    return info;
  }

  /** series lists a stream's series: by feature, then by field order or partner table order. */
  private series(
    st: StreamState,
    info: Map<string, FeatureInfo>,
    rank: Map<string, number>,
    order: number[] | null,
  ): Series[] {
    const out: Series[] = [];
    for (const [id, fi] of info) {
      const cols = st.values.get(id);
      if (!cols) continue;
      const plain = cols.get(null);
      if (plain) {
        out.push({ key: id, feature: id, values: plain.take(st.rows, order) });
        continue;
      }
      const keys = [...cols.keys()] as string[];
      if (fi.pair) {
        keys.sort((x, y) => (rank.get(x) ?? 0) - (rank.get(y) ?? 0));
      } else {
        keys.sort((x, y) => fi.fields.indexOf(x) - fi.fields.indexOf(y));
      }
      for (const k of keys) {
        const sub = fi.pair ? { partner: k } : { field: k };
        const values = (cols.get(k) as Column).take(st.rows, order);
        out.push({ key: seriesKey(id, sub), feature: id, ...sub, values });
      }
    }
    return out;
  }
}

function newStream(symbol: string, timeframe: string): StreamState {
  return {
    symbol,
    timeframe,
    rows: 0,
    sorted: true,
    lastTime: Number.NEGATIVE_INFINITY,
    time: new Column(),
    ohlcv: {
      open: new Column(),
      high: new Column(),
      low: new Column(),
      close: new Column(),
      volume: new Column(),
    },
    values: new Map(),
  };
}

function column(cols: Map<string | null, Column>, key: string | null): Column {
  let c = cols.get(key);
  if (!c) {
    c = new Column();
    cols.set(key, c);
  }
  return c;
}

/** stableOrder returns the row indices sorted by time, ties kept in arrival order. */
function stableOrder(time: Column, n: number): number[] {
  const t = time.take(n, null);
  return Array.from({ length: n }, (_, i) => i).sort(
    (x, y) => (t[x] as number) - (t[y] as number) || x - y,
  );
}

function isObject(v: unknown): boolean {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function a(shape: "number" | "object"): string {
  return shape === "number" ? "a number" : "an object";
}
