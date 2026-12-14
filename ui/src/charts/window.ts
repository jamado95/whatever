import type { LogicalRange } from "lightweight-charts";

/** Drag is what a pointer does to the navigator's window: move it, or move one of its edges. */
export type Drag = "move" | "from" | "to";

const MIN_BARS = 2;

function range(from: number, to: number): LogicalRange {
  return { from, to } as LogicalRange;
}

/**
 * dragWindow applies a drag of `by` bars to window `start`, over n bars: a move keeps the width
 * and stays within the bars; an edge stops MIN_BARS short of the other and at the bars' ends.
 */
export function dragWindow(drag: Drag, start: LogicalRange, by: number, n: number): LogicalRange {
  const last = Math.max(n - 1, 0);
  if (drag === "move") {
    const width = start.to - start.from;
    if (width >= last) return start;
    const from = Math.min(Math.max(start.from + by, 0), last - width);
    return range(from, from + width);
  }
  if (drag === "from") {
    return range(Math.min(Math.max(start.from + by, 0), start.to - MIN_BARS), start.to);
  }
  return range(start.from, Math.max(Math.min(start.to + by, last), start.from + MIN_BARS));
}

/** centreWindow moves window `w` to centre on bar `at`, within n bars. */
export function centreWindow(w: LogicalRange, at: number, n: number): LogicalRange {
  const half = (w.to - w.from) / 2;
  return dragWindow("move", w, at - (w.from + half), n);
}
