/*
The run manifest, as the engine writes it: internal/protocol/manifest.go, field for field, with its
JSON names. Streams and features are named by ID, never by index.
*/

/** MANIFEST_VERSION is the manifest version this UI reads. */
export const MANIFEST_VERSION = 1;

export interface Manifest {
  version: number;
  config: unknown; // the config file as loaded
  engine: EngineDescription;
}

export interface EngineDescription {
  type: string;
  options: unknown;
  lookback: number;
  stride_ms: number;
  streams: StreamDescription[]; // in table order
  universes: Record<string, UniverseDescription>; // by name
  features: Record<string, FeatureDescription>; // by composed ID
}

export type StreamKind = "direct" | "derived";

export interface StreamDescription {
  id: string;
  symbol: string;
  timeframe: string;
  provider: string;
  kind: StreamKind;
  source: string; // the source's stream ID; "" when direct
  period: number;
  window: number;
}

export interface UniverseDescription {
  name: string;
  streams: string[];
  pairs: [string, string][];
}

export type ValueKind = "float" | "int" | "struct";

export interface ValueDescription {
  kind: ValueKind;
  fields?: string[]; // a struct's json field names, in field order
}

export interface FeatureDescription {
  id: string; // composed
  type: string;
  variant: string;
  universe: string; // "" runs on every stream
  pair: boolean;
  lookback: number;
  value: ValueDescription;
  deps?: Record<string, string>; // dependency type → composed ID
  streams?: string[];
  pairs?: [string, string][];
}
