import { cn } from "cn";
import { ArrowRight } from "lucide-react";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { Link } from "react-router";
import type { Theme } from "@/app/theme";
import { lineValue, paneShown } from "@/charts/data";
import type { ChartSpec, PaneSpec, SeriesSpec } from "@/charts/spec";
import { lineColor, lineDash, UP, VOLUME_UP } from "@/charts/theme";
import { formatClose, formatPrice, formatValue } from "@/lib/format";

// Keeps the text readable over the lines.
const CHIP = "rounded-sm bg-background/70";

interface LegendProps {
  spec: ChartSpec;
  index: number; // bar the values are read at
  hidden: ReadonlySet<string>;
  theme: Theme;
  onToggle: (key: string) => void;
  onHighlight: (key: string | null) => void; // the entry under the pointer or the keyboard focus
  streamLink: (id: string) => string | null; // a partner's chart; null when it has none
}

/**
 * PaneLegend names a pane's series, each with its colour and its value at bar `index`; it is drawn
 * over the pane. A struct or a pair is named once, before its fields or partners. Clicking a series
 * hides or shows it, the arrow after a partner opens it; the candles cannot be hidden. It is two rows
 * at most, scrolling past them.
 */
export function PaneLegend({ pane, ...props }: LegendProps & { pane: PaneSpec }) {
  const time = props.spec.time[props.index];
  const candles = pane.series.some((s) => s.kind === "candles");
  const ref = useRef<HTMLDivElement>(null);
  const [scrolls, setScrolls] = useState(false);
  useLayoutEffect(() => {
    const el = ref.current;
    if (el) setScrolls(el.scrollHeight > el.clientHeight);
  });
  useEffect(() => {
    const el = ref.current;
    if (!el || !scrolls) return;
    // The chart, around the legend, would take the wheel for a zoom.
    const keep = (e: WheelEvent) => e.stopPropagation();
    el.addEventListener("wheel", keep, { passive: true });
    return () => el.removeEventListener("wheel", keep);
  }, [scrolls]);
  return (
    // Two rows at most, the rest scrolled to; only a legend that scrolls takes the pointer.
    <div
      ref={ref}
      className={cn(
        "flex max-h-[34px] flex-wrap items-center gap-x-3 gap-y-0.5 overflow-y-auto overscroll-contain text-xs leading-4 text-foreground [scrollbar-color:var(--muted-foreground)_transparent] [scrollbar-width:thin]",
        scrolls && "pointer-events-auto",
      )}
    >
      {candles && time !== undefined && (
        <span className={cn(CHIP, "text-muted-foreground tabular-nums")}>
          {formatClose(time)} UTC
        </span>
      )}
      <Items pane={pane} {...props} />
    </div>
  );
}

/** CollapsedPanes lists the series of the panes hidden whole, to bring them back. */
export function CollapsedPanes(props: LegendProps) {
  const panes = props.spec.panes.filter((p) => !paneShown(p, props.hidden));
  if (panes.length === 0) return null;
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs">
      <span className="text-muted-foreground">Hidden</span>
      {panes.map((pane) => (
        <Items key={pane.id} pane={pane} {...props} />
      ))}
    </div>
  );
}

function Items({
  pane,
  index,
  hidden,
  theme,
  onToggle,
  onHighlight,
  streamLink,
}: LegendProps & { pane: PaneSpec }) {
  return pane.series.map((s, i) => {
    const partner = s.kind === "line" ? s.stream : undefined;
    const link = partner === undefined ? null : streamLink(partner);
    return (
      // A group's name stays on the line of its first member.
      <span key={s.key} className="flex items-center gap-x-2">
        {s.group !== undefined && s.group !== pane.series[i - 1]?.group && (
          <span className={cn(CHIP, "font-mono text-muted-foreground")}>
            {s.group}
            <Drawn series={s} pane={pane} />
          </span>
        )}
        <span className="flex items-center gap-x-1">
          <Item
            series={s}
            pane={pane}
            i={index}
            hidden={hidden.has(s.key)}
            theme={theme}
            onToggle={onToggle}
            onHighlight={onHighlight}
          />
          {link !== null && (
            <Link
              to={link}
              aria-label={`Open ${s.label}`}
              title={`Open ${s.label}`}
              className={cn(
                CHIP,
                "pointer-events-auto text-muted-foreground hover:text-foreground",
              )}
            >
              <ArrowRight className="size-3" />
            </Link>
          )}
        </span>
      </span>
    );
  });
}

/** Drawn is `8 of 49` after a pair's name, when some of its partners are left out. */
function Drawn({ series: s, pane }: { series: SeriesSpec; pane: PaneSpec }) {
  if (s.kind !== "line" || s.partners === undefined) return null;
  const drawn = pane.series.filter((m) => m.group === s.group).length;
  if (drawn === s.partners) return null;
  return (
    <span className="pl-1.5 font-sans tabular-nums">
      {drawn} of {s.partners}
    </span>
  );
}

function Item({
  series: s,
  pane,
  i,
  hidden,
  theme,
  onToggle,
  onHighlight,
}: {
  series: SeriesSpec;
  pane: PaneSpec;
  i: number;
  hidden: boolean;
  theme: Theme;
  onToggle: (key: string) => void;
  onHighlight: (key: string | null) => void;
}) {
  const format = pane.format === "price" ? formatPrice : (v: number) => formatValue(v);
  const at = (a: Float64Array) => format(a[i] ?? Number.NaN);

  if (s.kind === "candles") {
    return (
      <span className={cn(CHIP, "flex gap-2 tabular-nums")}>
        {(["O", "H", "L", "C"] as const).map((k) => {
          const a = { O: s.open, H: s.high, L: s.low, C: s.close }[k];
          return (
            <span key={k}>
              <span className="text-muted-foreground">{k}</span> {at(a)}
            </span>
          );
        })}
      </span>
    );
  }

  let key: string;
  let value: string;
  if (s.kind === "markers") {
    key = UP;
    const v = s.values[i];
    value = v === 1 ? "bullish" : v === -1 ? "bearish" : "—";
  } else {
    key = s.kind === "line" ? lineColor(theme, s.palette, s.slot) : VOLUME_UP;
    value = s.kind === "line" ? format(lineValue(s, i)) : at(s.values);
  }
  // A line's stroke as the chart draws it.
  const swatch =
    s.kind === "line"
      ? { borderTop: `2px ${lineDash(s.palette, s.slot)} ${key}` }
      : { background: key };
  return (
    <button
      type="button"
      title={`${hidden ? "Show" : "Hide"} ${s.key}`}
      onClick={() => onToggle(s.key)}
      onPointerEnter={() => onHighlight(s.key)}
      onPointerLeave={() => onHighlight(null)}
      onFocus={(e) => {
        // Not the focus a click leaves behind.
        if (e.currentTarget.matches(":focus-visible")) onHighlight(s.key);
      }}
      onBlur={() => onHighlight(null)}
      className={cn(
        CHIP,
        "pointer-events-auto flex items-center gap-1.5 text-left hover:underline",
        hidden && "opacity-40 line-through",
      )}
    >
      <span
        className={cn("inline-block shrink-0", s.kind === "line" ? "w-3.5" : "size-2")}
        style={swatch}
      />
      <span className="font-mono">{s.label}</span>
      {!hidden && <span className="tabular-nums">{value}</span>}
    </button>
  );
}
