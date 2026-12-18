import { heldValue } from "@/charts/data";
import type { StreamSeries } from "@/model/run";

/** AT_OPEN is how many partners of a pair are drawn at open: the line palette's length. */
export const AT_OPEN = 8;

/** partnersOff is the series keys of each pair's partners past its first AT_OPEN, in table order. */
export function partnersOff(stream: StreamSeries): Set<string> {
  const seen = new Map<string, number>();
  const off = new Set<string>();
  for (const s of stream.series) {
    if (s.partner === undefined) continue;
    const n = seen.get(s.feature) ?? 0;
    seen.set(s.feature, n + 1);
    if (n >= AT_OPEN) off.add(s.key);
  }
  return off;
}

/** PartnerValue is one partner of a pair, by its series key and stream ID, with a value. */
export interface PartnerValue {
  key: string;
  stream: string;
  value: number;
}

/** partnersAt is a pair's partners with their values held at row, highest first, those without last. */
export function partnersAt(stream: StreamSeries, feature: string, row: number): PartnerValue[] {
  const partners: PartnerValue[] = [];
  for (const s of stream.series) {
    if (s.feature !== feature || s.partner === undefined) continue;
    partners.push({ key: s.key, stream: s.partner, value: heldValue(s.values, row) });
  }
  const rank = (v: number) => (Number.isNaN(v) ? Number.NEGATIVE_INFINITY : v);
  return partners.sort((a, b) => {
    const [x, y] = [rank(a.value), rank(b.value)];
    return x === y ? 0 : y > x ? 1 : -1;
  });
}
