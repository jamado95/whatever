import type { FeatureInfo, StreamSeries } from "@/model/run";

/** StreamFeature is one composed ID found on a stream, with its fields or partners there. */
export interface StreamFeature {
  id: string;
  type: string | null;
  fields: string[];
  partners: string[];
}

/** streamFeatures groups a stream's series by composed ID, in series order. */
export function streamFeatures(stream: StreamSeries, features: FeatureInfo[]): StreamFeature[] {
  const info = new Map(features.map((f) => [f.id, f]));
  const out = new Map<string, StreamFeature>();
  for (const s of stream.series) {
    let f = out.get(s.feature);
    if (!f) {
      f = { id: s.feature, type: info.get(s.feature)?.type ?? null, fields: [], partners: [] };
      out.set(s.feature, f);
    }
    if (s.field !== undefined) f.fields.push(s.field);
    if (s.partner !== undefined) f.partners.push(s.partner);
  }
  return [...out.values()];
}

/** TypeGroup is a stream's composed IDs of one type, each with what its ID adds to the type. */
export interface TypeGroup {
  name: string; // the type, or the composed ID when its type is unknown
  variants: { feature: StreamFeature; params: string }[]; // `rsi_14` adds `14`; `""` when nothing
}

/** groupByType groups features by type, in order of first appearance; an unknown type stands alone. */
export function groupByType(features: StreamFeature[]): TypeGroup[] {
  const out = new Map<string, TypeGroup>();
  for (const f of features) {
    const name = f.type ?? f.id;
    const group = out.get(name) ?? { name, variants: [] };
    const params = f.id.startsWith(`${name}_`) ? f.id.slice(name.length + 1) : f.id;
    group.variants.push({ feature: f, params: f.id === name ? "" : params });
    out.set(name, group);
  }
  return [...out.values()];
}
