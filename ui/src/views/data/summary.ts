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
