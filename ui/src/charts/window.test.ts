import type { LogicalRange } from "lightweight-charts";
import { describe, expect, it } from "vitest";
import { centreWindow, dragWindow } from "./window";

const w = (from: number, to: number) => ({ from, to }) as LogicalRange;

describe("dragWindow", () => {
  it("moves the window, keeping its width, within the bars", () => {
    expect(dragWindow("move", w(100, 300), 50, 1000)).toEqual(w(150, 350));
    expect(dragWindow("move", w(100, 300), -500, 1000)).toEqual(w(0, 200));
    expect(dragWindow("move", w(100, 300), 5000, 1000)).toEqual(w(799, 999));
  });

  it("leaves a window as wide as the bars where it is", () => {
    expect(dragWindow("move", w(-3, 1002), 10, 1000)).toEqual(w(-3, 1002));
  });

  it("moves one edge, stopping short of the other and at the ends", () => {
    expect(dragWindow("from", w(100, 300), -20, 1000)).toEqual(w(80, 300));
    expect(dragWindow("from", w(100, 300), 500, 1000)).toEqual(w(298, 300));
    expect(dragWindow("from", w(100, 300), -500, 1000)).toEqual(w(0, 300));
    expect(dragWindow("to", w(100, 300), 20, 1000)).toEqual(w(100, 320));
    expect(dragWindow("to", w(100, 300), -500, 1000)).toEqual(w(100, 102));
    expect(dragWindow("to", w(100, 300), 5000, 1000)).toEqual(w(100, 999));
  });
});

describe("centreWindow", () => {
  it("centres the window on a bar, within the bars", () => {
    expect(centreWindow(w(100, 300), 500, 1000)).toEqual(w(400, 600));
    expect(centreWindow(w(100, 300), 950, 1000)).toEqual(w(799, 999));
  });
});
