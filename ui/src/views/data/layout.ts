import {
  candleData,
  checkAscending,
  hasGaps,
  lineData,
  markerData,
  timeSlice,
  volumeData,
} from "@/charts/data";
import type { ChartSpec, PaneSpec, PriceDraw, SeriesSpec } from "@/charts/spec";
import { DOWN, UP, VOLUME_DOWN, VOLUME_UP } from "@/charts/theme";
import { FALLBACK, FEATURE_TYPES, type FeatureType, featureType } from "@/features/registry";
import { formatClose } from "@/lib/format";
import type { FeatureInfo, Series, StreamSeries } from "@/model/run";
import { nameText, type StreamName } from "@/model/streamName";

export const PRICE = "price";
export const VOLUME = "volume";

/** LayoutError is a stream the chart cannot draw. */
export class LayoutError extends Error {}

export interface LayoutOptions {
  off?: ReadonlySet<string>; // composed IDs and series keys left out
  volume?: boolean; // default true
  price?: PriceDraw; // default candles
  from?: number | null; // bar end, ms, inclusive
  to?: number | null;
  names?: ReadonlyMap<string, StreamName>; // by stream ID, to label a pair's partners
}

/** FeatureGroup is the composed IDs a stream draws in one pane, for the features menu. */
export interface FeatureGroup {
  pane: string;
  features: { id: string; type: string | null; partners: string[] }[]; // a pair's series keys
}

interface Placed {
  feature: string;
  type: string | null;
  entry: Omit<FeatureType, "type">;
  pane: string;
  series: Series[];
}

const REGISTRY_PANES = [...new Set(FEATURE_TYPES.flatMap((t) => (t.pane ? [t.pane] : [])))];

/** place groups a stream's series by composed ID, each with its registry entry and pane. */
function place(stream: StreamSeries, features: FeatureInfo[]): Placed[] {
  const info = new Map(features.map((f) => [f.id, f]));
  const out = new Map<string, Placed>();
  for (const s of stream.series) {
    let p = out.get(s.feature);
    if (!p) {
      const type = info.get(s.feature)?.type ?? null;
      const entry = featureType(type) ?? FALLBACK;
      const pane = entry.placement === "pane" ? (entry.pane ?? s.feature) : PRICE;
      p = { feature: s.feature, type, entry, pane, series: [] };
      out.set(s.feature, p);
    }
    p.series.push(s);
  }
  return [...out.values()];
}

/**
 * naming is how the legend names a series: a plain feature by its composed ID, a struct's field or a
 * pair's partner by its own name, in the feature's group.
 */
function naming(s: Series, names: LayoutOptions["names"]): { label: string; group?: string } {
  if (s.field !== undefined) return { label: s.field, group: s.feature };
  if (s.partner === undefined) return { label: s.feature };
  return { label: partnerName(s.partner, names), group: s.feature };
}

/** partnerName is a partner's stream name, or its stream ID when the run does not name it. */
export function partnerName(id: string, names: LayoutOptions["names"]): string {
  const name = names?.get(id);
  return name ? nameText(name) : id;
}

const partnerKeys = (p: Placed) =>
  p.series.filter((s) => s.partner !== undefined).map((s) => s.key);

/** paneOrder is price, the registry's panes in its order, then the others in feature order. */
function paneOrder(placed: Placed[]): string[] {
  const used = new Set(placed.map((p) => p.pane));
  const order = [PRICE, ...REGISTRY_PANES.filter((p) => used.has(p))];
  for (const p of placed) if (!order.includes(p.pane)) order.push(p.pane);
  return order;
}

/** featureGroups lists a stream's composed IDs by pane, in pane order. */
export function featureGroups(stream: StreamSeries, features: FeatureInfo[]): FeatureGroup[] {
  const placed = place(stream, features);
  return paneOrder(placed)
    .map((pane) => ({
      pane,
      features: placed
        .filter((p) => p.pane === pane)
        .map((p) => ({ id: p.feature, type: p.type, partners: partnerKeys(p) })),
    }))
    .filter((g) => g.features.length > 0);
}

/** groupDrawn is how many of a pane's features are drawn, for the features menu. */
export function groupDrawn(group: FeatureGroup, off: ReadonlySet<string>): "all" | "some" | "none" {
  const drawn = group.features.filter((f) => !off.has(f.id)).length;
  if (drawn === group.features.length) return "all";
  return drawn === 0 ? "none" : "some";
}

/**
 * streamLayout builds the chart of one stream: its price, overlays and markers on the price pane, a
 * pane per registry pane (or per composed ID without an entry), and volume. A line's colour slot is
 * its position among all of its pane's lines on the stream, so leaving features out repaints none.
 */
export function streamLayout(
  stream: StreamSeries,
  features: FeatureInfo[],
  opts: LayoutOptions = {},
): ChartSpec {
  if (stream.length === 0) throw new LayoutError(`${stream.id} has no rows`);
  const bad = checkAscending(stream.time);
  if (bad !== null) {
    const t = formatClose(stream.time[bad] as number);
    throw new LayoutError(`${stream.id}: rows ${bad} and ${bad + 1} share the bar ending ${t}`);
  }

  const [i0, i1] = timeSlice(stream.time, opts.from, opts.to);
  const off = opts.off ?? new Set<string>();
  const draw = opts.price ?? "candles";
  const placed = place(stream, features);
  const panes: PaneSpec[] = [];

  for (const id of paneOrder(placed)) {
    const inPane = placed.filter((p) => p.pane === id);
    const price = id === PRICE;
    const series: SeriesSpec[] = [];
    if (price) {
      series.push({
        kind: "candles",
        draw,
        key: "candles",
        label: `${stream.symbol} ${stream.timeframe}`,
        data: candleData(stream, i0, i1),
        open: stream.open.subarray(i0, i1),
        high: stream.high.subarray(i0, i1),
        low: stream.low.subarray(i0, i1),
        close: stream.close.subarray(i0, i1),
      });
    }
    let slot = 0;
    for (const p of inPane) {
      const marker = p.entry.placement === "marker";
      const partners = partnerKeys(p).length;
      for (const s of p.series) {
        const mine = marker ? 0 : slot++;
        if (off.has(p.feature) || off.has(s.key)) continue;
        const values = s.values.subarray(i0, i1);
        const name = naming(s, opts.names);
        if (marker) {
          const at = draw === "line" ? stream : undefined;
          const markers = markerData(stream.time, s.values, i0, i1, UP, DOWN, at);
          series.push({ kind: "markers", key: s.key, ...name, markers, values });
        } else {
          series.push({
            kind: "line",
            key: s.key,
            ...name,
            palette: price ? "overlay" : "line",
            slot: mine,
            ...(s.partner !== undefined && { stream: s.partner, partners }),
            steps: s.partner !== undefined && hasGaps(values),
            data: lineData(stream.time, s.values, i0, i1),
            values,
          });
        }
      }
    }
    if (!price && series.length === 0) continue;

    const pane: PaneSpec = {
      id,
      stretch: price ? 3 : 1,
      format: price ? "price" : "value",
      lines: price ? [] : [...new Set(inPane.flatMap((p) => p.entry.lines ?? []))],
      series,
    };
    const range = price ? undefined : inPane.find((p) => p.entry.range)?.entry.range;
    if (range) pane.range = range;
    panes.push(pane);
  }

  if (opts.volume !== false) {
    panes.push({
      id: VOLUME,
      stretch: 1,
      format: "value",
      lines: [],
      series: [
        {
          kind: "histogram",
          key: VOLUME,
          label: VOLUME,
          data: volumeData(stream, i0, i1, VOLUME_UP, VOLUME_DOWN),
          values: stream.volume.subarray(i0, i1),
        },
      ],
    });
  }
  return { time: stream.time.subarray(i0, i1), first: i0, panes };
}
