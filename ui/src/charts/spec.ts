import type {
  CandlestickData,
  HistogramData,
  LineData,
  SeriesMarker,
  UTCTimestamp,
  WhitespaceData,
} from "lightweight-charts";

/** Palette names a line palette of the chart theme (charts/theme.ts). */
export type Palette = "line" | "overlay";

/** ValueFormat is how a pane's axis and legend show values. */
export type ValueFormat = "price" | "value";

/** PriceDraw is how a stream's bars are drawn: as candles, or as lines of their four prices. */
export type PriceDraw = "candles" | "line";

interface Base {
  key: string; // series key, unique in the chart
  label: string; // the member's name in a group
  group?: string; // the composed ID this is one field or partner of
}

export interface CandlesSpec extends Base {
  kind: "candles";
  draw: PriceDraw;
  data: CandlestickData<UTCTimestamp>[];
  open: Float64Array;
  high: Float64Array;
  low: Float64Array;
  close: Float64Array;
}

export interface LineSpec extends Base {
  kind: "line";
  palette: Palette;
  slot: number; // colour slot in the palette, fixed per series
  stream?: string; // a pair's partner, its stream ID
  partners?: number; // a partner's: how many its pair has, drawn or not
  steps: boolean; // holds each value until the next, across rows without one
  data: (LineData<UTCTimestamp> | WhitespaceData<UTCTimestamp>)[];
  values: Float64Array;
}

export interface HistogramSpec extends Base {
  kind: "histogram";
  data: HistogramData<UTCTimestamp>[];
  values: Float64Array;
}

/** MarkersSpec is drawn on the price pane's candles. */
export interface MarkersSpec extends Base {
  kind: "markers";
  markers: SeriesMarker<UTCTimestamp>[];
  values: Float64Array;
}

export type SeriesSpec = CandlesSpec | LineSpec | HistogramSpec | MarkersSpec;

export interface PaneSpec {
  id: string;
  stretch: number;
  format: ValueFormat;
  range?: [number, number]; // a fixed value range; none fits the visible bars
  lines: number[]; // reference lines, on each line series of the pane
  series: SeriesSpec[];
}

/** ChartSpec is one chart: its bars' close times (ms) and its panes, top to bottom. */
export interface ChartSpec {
  time: Float64Array;
  first: number; // the stream's row of the first bar
  panes: PaneSpec[];
}
