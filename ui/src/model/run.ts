import type { FeatureDescription, Manifest, StreamDescription } from "./manifest";

export interface FileEntry {
  name: string;
  size: number;
  mtime: number; // ms since the epoch
}

/** RunEntry is one run as GET /api/runs lists it (server/runs.ts). */
export interface RunEntry extends FileEntry {
  engine: string;
  first: number; // first close, ms
  last: number; // last close, ms
  format: "rows" | "other";
  manifest: FileEntry | null;
}

/**
 * Series is one plottable series of a stream: a plain feature's values, one struct field's, or one
 * pair's against one partner. NaN where the row has no value.
 */
export interface Series {
  key: string;
  feature: string; // composed ID
  field?: string;
  partner?: string; // the other stream's ID
  values: Float64Array;
}

/** StreamSeries is one stream's rows as columns, sorted by time. */
export interface StreamSeries {
  id: string;
  symbol: string;
  timeframe: string;
  description: StreamDescription | null;
  length: number;
  time: Float64Array; // the row's timestamp: close time, ms
  open: Float64Array;
  high: Float64Array;
  low: Float64Array;
  close: Float64Array;
  volume: Float64Array;
  series: Series[];
}

/** FeatureInfo is what is known of one composed ID: from the manifest, or from its values. */
export interface FeatureInfo {
  id: string;
  type: string | null; // null: no manifest, and no registered type matches its name
  pair: boolean;
  fields: string[]; // a struct's fields; empty otherwise
  description: FeatureDescription | null;
}

/** ParsedRows is what the rows parser builds from a run's rows. */
export interface ParsedRows {
  streams: StreamSeries[];
  features: FeatureInfo[];
  rows: number;
}

/** RunData is one loaded run. */
export interface RunData extends ParsedRows {
  entry: RunEntry;
  manifest: Manifest | null;
  loadMs: number; // fetch and parse, in the worker
}

/** seriesKey names a series: `rsi_14`, `returns_1.log`, `corr_100-returns_1@<partner>`. */
export function seriesKey(feature: string, sub?: { field?: string; partner?: string }): string {
  if (sub?.field !== undefined) return `${feature}.${sub.field}`;
  if (sub?.partner !== undefined) return `${feature}@${sub.partner}`;
  return feature;
}
