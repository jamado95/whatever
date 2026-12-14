import type { Manifest } from "@/model/manifest";

/** Placement is where a feature is drawn: on the price pane as a line or a marker, or in a pane. */
export type Placement = "overlay" | "marker" | "pane";

/** FeatureType is how a feature type is presented; semantics come from the manifest. */
export interface FeatureType {
  type: string;
  placement: Placement;
  pane?: string; // features naming the same pane share it
  lines?: number[]; // reference lines
  range?: [number, number]; // value range
}

/** FEATURE_TYPES holds the presentation of the engine's feature types (internal/domains/features). */
export const FEATURE_TYPES: readonly FeatureType[] = [
  { type: "sma", placement: "overlay" },
  { type: "ema", placement: "overlay" },
  { type: "vwap", placement: "overlay" },
  { type: "engulfing_candle", placement: "marker" },
  { type: "rsi", placement: "pane", pane: "rsi", lines: [30, 70], range: [0, 100] },
  { type: "zscore", placement: "pane", pane: "zscore", lines: [-2, 0, 2] },
  { type: "returns", placement: "pane", pane: "returns", lines: [0] },
  { type: "corr", placement: "pane", pane: "corr", lines: [0], range: [-1, 1] },
];

/** FALLBACK presents a type without an entry: its own pane. */
export const FALLBACK: Omit<FeatureType, "type"> = { placement: "pane" };

const byLength = [...FEATURE_TYPES].sort((a, b) => b.type.length - a.type.length);

/** featureType returns type's entry, or undefined for an unregistered or unknown type. */
export function featureType(type: string | null): FeatureType | undefined {
  return FEATURE_TYPES.find((t) => t.type === type);
}

/**
 * matchType returns the registered type whose name is the longest prefix of id's outermost variant
 * (id up to its first `-`), followed by `_` or nothing: `ema_20_s2` is `ema`, `zscore_50-rsi_14`
 * `zscore`. Null when none matches.
 */
export function matchType(id: string): string | null {
  const variant = id.split("-", 1)[0] ?? id;
  const t = byLength.find((t) => variant === t.type || variant.startsWith(`${t.type}_`));
  return t?.type ?? null;
}

/** resolveType returns id's type: the manifest's when it has one, else matched by name. */
export function resolveType(id: string, manifest: Manifest | null): string | null {
  return manifest?.engine.features[id]?.type ?? matchType(id);
}
