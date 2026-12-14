import {
  type EngineDescription,
  type FeatureDescription,
  MANIFEST_VERSION,
  type Manifest,
  type StreamDescription,
  type UniverseDescription,
  type ValueDescription,
} from "@/model/manifest";

/** ManifestError names the manifest field that does not hold what the UI reads. */
export class ManifestError extends Error {
  constructor(path: string, message: string) {
    super(`manifest: ${path}: ${message}`);
    this.name = "ManifestError";
  }
}

type Obj = Record<string, unknown>;

/**
 * parseManifest checks a decoded manifest file and returns the fields the UI reads. It fails on a
 * version other than MANIFEST_VERSION and on a missing or mistyped field; it drops fields it does not
 * know, which a newer engine may add without bumping the version. A null list or map reads as empty,
 * as Go encodes an empty one.
 */
export function parseManifest(json: unknown): Manifest {
  const root = obj(json, "(root)");
  const version = num(root, "version", "");
  if (version !== MANIFEST_VERSION) {
    throw new ManifestError("version", `${version}; this UI reads ${MANIFEST_VERSION}`);
  }
  return { version, config: root.config ?? null, engine: engine(obj(root.engine, "engine")) };
}

function engine(e: Obj): EngineDescription {
  const p = "engine";
  return {
    type: str(e, "type", p),
    options: e.options ?? null,
    lookback: num(e, "lookback", p),
    stride_ms: num(e, "stride_ms", p),
    streams: list(e, "streams", p).map((s, i) => stream(obj(s, `${p}.streams[${i}]`), i)),
    universes: map(e, "universes", p, (u, k) => universe(obj(u, `${p}.universes.${k}`), k)),
    features: map(e, "features", p, (f, k) => feature(obj(f, `${p}.features.${k}`), k)),
  };
}

function stream(s: Obj, i: number): StreamDescription {
  const p = `engine.streams[${i}]`;
  const kind = str(s, "kind", p);
  if (kind !== "direct" && kind !== "derived") {
    throw new ManifestError(`${p}.kind`, `${JSON.stringify(kind)}, not direct or derived`);
  }
  return {
    id: str(s, "id", p),
    symbol: str(s, "symbol", p),
    timeframe: str(s, "timeframe", p),
    provider: str(s, "provider", p),
    kind,
    source: str(s, "source", p),
    period: num(s, "period", p),
    window: num(s, "window", p),
  };
}

function universe(u: Obj, name: string): UniverseDescription {
  const p = `engine.universes.${name}`;
  return {
    name: str(u, "name", p),
    streams: strings(u, "streams", p),
    pairs: pairs(u, "pairs", p),
  };
}

function feature(f: Obj, id: string): FeatureDescription {
  const p = `engine.features.${id}`;
  const d: FeatureDescription = {
    id: str(f, "id", p),
    type: str(f, "type", p),
    variant: str(f, "variant", p),
    universe: str(f, "universe", p),
    pair: bool(f, "pair", p),
    lookback: num(f, "lookback", p),
    value: value(obj(f.value, `${p}.value`), `${p}.value`),
  };
  if (f.deps != null) d.deps = map(f, "deps", p, (v, k) => strOf(v, `${p}.deps.${k}`));
  if (f.streams != null) d.streams = strings(f, "streams", p);
  if (f.pairs != null) d.pairs = pairs(f, "pairs", p);
  return d;
}

function value(v: Obj, p: string): ValueDescription {
  const kind = str(v, "kind", p);
  if (kind === "float" || kind === "int") return { kind };
  if (kind === "struct") return { kind, fields: strings(v, "fields", p) };
  throw new ManifestError(`${p}.kind`, `${JSON.stringify(kind)}, not float, int or struct`);
}

function obj(v: unknown, p: string): Obj {
  if (typeof v !== "object" || v === null || Array.isArray(v)) {
    throw new ManifestError(p, "expected an object");
  }
  return v as Obj;
}

function at(parent: string, key: string): string {
  return parent ? `${parent}.${key}` : key;
}

function str(o: Obj, key: string, p: string): string {
  return strOf(o[key], at(p, key));
}

function strOf(v: unknown, p: string): string {
  if (typeof v !== "string") throw new ManifestError(p, "expected a string");
  return v;
}

function num(o: Obj, key: string, p: string): number {
  const v = o[key];
  if (typeof v !== "number") throw new ManifestError(at(p, key), "expected a number");
  return v;
}

function bool(o: Obj, key: string, p: string): boolean {
  const v = o[key];
  if (typeof v !== "boolean") throw new ManifestError(at(p, key), "expected a boolean");
  return v;
}

function list(o: Obj, key: string, p: string): unknown[] {
  const v = o[key];
  if (v === null) return [];
  if (!Array.isArray(v)) throw new ManifestError(at(p, key), "expected a list");
  return v;
}

function strings(o: Obj, key: string, p: string): string[] {
  return list(o, key, p).map((v, i) => strOf(v, `${at(p, key)}[${i}]`));
}

function pairs(o: Obj, key: string, p: string): [string, string][] {
  return list(o, key, p).map((v, i) => {
    const q = `${at(p, key)}[${i}]`;
    if (!Array.isArray(v) || v.length !== 2) throw new ManifestError(q, "expected a pair");
    return [strOf(v[0], `${q}[0]`), strOf(v[1], `${q}[1]`)];
  });
}

function map<T>(
  o: Obj,
  key: string,
  p: string,
  f: (v: unknown, k: string) => T,
): Record<string, T> {
  const v = o[key];
  if (v === null) return {};
  const m = obj(v, at(p, key));
  return Object.fromEntries(Object.entries(m).map(([k, x]) => [k, f(x, k)]));
}
