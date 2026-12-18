import type { Theme } from "@/app/theme";
import type { Palette } from "./spec";

/** The candles' colours, as the script's; volume and markers follow them. */
export const UP = "#26a69a";
export const DOWN = "#ef5350";
export const VOLUME_UP = "rgba(38, 166, 154, 0.7)";
export const VOLUME_DOWN = "rgba(239, 83, 80, 0.7)";

/** ChartTheme is the chart's chrome for one app theme, as hex: the chart reads no CSS variables. */
export interface ChartTheme {
  text: string;
  grid: string;
  separator: string;
  crosshair: string;
  reference: string; // reference lines
  price: string; // the close and open, when the price is drawn as lines
}

export const CHART_THEMES: Record<Theme, ChartTheme> = {
  dark: {
    text: "#a1a1a1",
    grid: "rgba(255, 255, 255, 0.06)",
    separator: "rgba(255, 255, 255, 0.1)",
    crosshair: "#737373",
    reference: "#a1a1a1",
    price: "#e5e5e5",
  },
  light: {
    text: "#737373",
    grid: "rgba(0, 0, 0, 0.06)",
    separator: "#e5e5e5",
    crosshair: "#a1a1a1",
    reference: "#737373",
    price: "#262626",
  },
};

/*
Line palettes, validated for colour-blind separation in both themes (the dark steps against the
app's dark background). "line": blue, orange, aqua, yellow, magenta, green, violet, red. "overlay",
for the price pane: blue, orange, violet, yellow, magenta, leaving out the hues near the candles'.
*/
const PALETTES: Record<Palette, Record<Theme, string[]>> = {
  line: {
    light: ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"],
    dark: ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"],
  },
  overlay: {
    light: ["#257de0", "#f47230", "#6a4ce2", "#f2a600", "#ee7fac"],
    dark: ["#338ced", "#e76624", "#9887ef", "#d28e05", "#e24d8b"],
  },
};

/** lineColor is a slot's colour; past the palette's end the colours repeat, in another stroke. */
export function lineColor(theme: Theme, palette: Palette, slot: number): string {
  const colors = PALETTES[palette][theme];
  return colors[slot % colors.length] as string;
}

/** LineDash is a line's stroke, named as in CSS. */
export type LineDash = "solid" | "dashed" | "dotted";

const DASHES: LineDash[] = ["solid", "dashed", "dotted"];

/** lineDash is a slot's stroke: solid through the palette, then dashed, then dotted, then over again. */
export function lineDash(palette: Palette, slot: number): LineDash {
  const n = PALETTES[palette].light.length;
  return DASHES[Math.floor(slot / n) % DASHES.length] as LineDash;
}
