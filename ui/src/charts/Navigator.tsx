import {
  ColorType,
  CrosshairMode,
  createChart,
  type IChartApi,
  type ISeriesApi,
  LineSeries,
  type LogicalRange,
} from "lightweight-charts";
import { type PointerEvent, useCallback, useEffect, useRef, useState } from "react";
import type { Theme } from "@/app/theme";
import type { ChartSpec } from "./spec";
import { CHART_THEMES } from "./theme";
import { centreWindow, type Drag, dragWindow } from "./window";

const EDGE = 6; // px either side of the window's edges that grab an edge

/**
 * Navigator draws the chart's closes over all of its bars, under a window showing the chart's
 * visible range. Dragging the window moves it, dragging an edge resizes it, and a press elsewhere
 * centres it there. It reports the window it wants; the chart's range comes back as `range`.
 */
export function Navigator({
  spec,
  theme,
  range,
  onRange,
}: {
  spec: ChartSpec;
  theme: Theme;
  range: LogicalRange | null;
  onRange: (range: LogicalRange) => void;
}) {
  const el = useRef<HTMLDivElement>(null);
  const chart = useRef<IChartApi | null>(null);
  const line = useRef<ISeriesApi<"Line"> | null>(null);
  const drag = useRef<{ kind: Drag; at: number; start: LogicalRange } | null>(null);
  const [box, setBox] = useState<{ left: number; width: number } | null>(null);
  const [resized, setResized] = useState(0);
  const n = spec.time.length;

  useEffect(() => {
    const container = el.current;
    if (!container) return;
    const c = createChart(container, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        attributionLogo: false,
      },
      grid: { vertLines: { visible: false }, horzLines: { visible: false } },
      crosshair: { mode: CrosshairMode.Hidden },
      rightPriceScale: { visible: false },
      timeScale: { visible: false },
      handleScroll: false,
      handleScale: false,
    });
    chart.current = c;
    line.current = c.addSeries(LineSeries, {
      lineWidth: 1,
      lastValueVisible: false,
      priceLineVisible: false,
      crosshairMarkerVisible: false,
    });
    const onSize = () => {
      c.timeScale().fitContent();
      setResized((r) => r + 1);
    };
    c.timeScale().subscribeSizeChange(onSize);
    return () => {
      chart.current = null;
      line.current = null;
      c.remove();
    };
  }, []);

  useEffect(() => {
    const candles = spec.panes[0]?.series.find((s) => s.kind === "candles");
    if (!line.current || candles?.kind !== "candles") return;
    line.current.setData(candles.data.map((c) => ({ time: c.time, value: c.close })));
    chart.current?.timeScale().fitContent();
    setResized((r) => r + 1);
  }, [spec]);

  useEffect(() => {
    line.current?.applyOptions({ color: CHART_THEMES[theme].text });
  }, [theme]);

  // The window's box, from the chart's range in the navigator's coordinates.
  // biome-ignore lint/correctness/useExhaustiveDependencies: `resized` re-reads coordinates after a fit
  useEffect(() => {
    const ts = chart.current?.timeScale();
    if (!ts || !range) return setBox(null);
    const x0 = ts.logicalToCoordinate(Math.max(range.from, -0.5) as LogicalRange["from"]);
    const x1 = ts.logicalToCoordinate(Math.min(range.to, n - 0.5) as LogicalRange["to"]);
    setBox(x0 === null || x1 === null ? null : { left: x0, width: Math.max(x1 - x0, 2) });
  }, [range, n, resized]);

  const logicalAt = useCallback((e: PointerEvent<HTMLDivElement>): number | null => {
    const rect = e.currentTarget.getBoundingClientRect();
    return chart.current?.timeScale().coordinateToLogical(e.clientX - rect.left) ?? null;
  }, []);

  const onDown = (e: PointerEvent<HTMLDivElement>) => {
    const at = logicalAt(e);
    if (at === null || !range || !box) return;
    const x = e.clientX - e.currentTarget.getBoundingClientRect().left;
    let kind: Drag = "move";
    let start = range;
    if (Math.abs(x - box.left) <= EDGE) kind = "from";
    else if (Math.abs(x - (box.left + box.width)) <= EDGE) kind = "to";
    else if (x < box.left || x > box.left + box.width) {
      start = centreWindow(range, at, n);
      onRange(start);
    }
    e.currentTarget.setPointerCapture(e.pointerId);
    drag.current = { kind, at, start };
  };

  const onMove = (e: PointerEvent<HTMLDivElement>) => {
    const d = drag.current;
    const at = d && logicalAt(e);
    if (!d || at === null || at === undefined) return;
    onRange(dragWindow(d.kind, d.start, at - d.at, n));
  };

  const onUp = () => {
    drag.current = null;
  };

  return (
    <div
      className="relative h-14 shrink-0 cursor-pointer touch-none select-none rounded-md border"
      onPointerDown={onDown}
      onPointerMove={onMove}
      onPointerUp={onUp}
      onPointerCancel={onUp}
    >
      <div ref={el} className="absolute inset-0" />
      {box && (
        <div
          className="pointer-events-none absolute inset-y-0 border-x-2 border-primary/60 bg-primary/10"
          style={{ left: box.left, width: box.width }}
        />
      )}
    </div>
  );
}
