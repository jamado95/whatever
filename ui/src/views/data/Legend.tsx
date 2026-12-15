import { cn } from "cn";
import type { Theme } from "@/app/theme";
import { paneShown } from "@/charts/data";
import type { ChartSpec, PaneSpec, SeriesSpec } from "@/charts/spec";
import { lineColor, UP, VOLUME_UP } from "@/charts/theme";
import { formatClose, formatPrice, formatValue } from "@/lib/format";

// Keeps the text readable over the lines.
const CHIP = "rounded-sm bg-background/70";

interface LegendProps {
  spec: ChartSpec;
  index: number; // bar the values are read at
  hidden: ReadonlySet<string>;
  theme: Theme;
  onToggle: (key: string) => void;
}

/**
 * PaneLegend names a pane's series, each with its colour and its value at bar `index`; it is drawn
 * over the pane. Clicking a series hides or shows it; the candles cannot be hidden.
 */
export function PaneLegend({ pane, ...props }: LegendProps & { pane: PaneSpec }) {
  const time = props.spec.time[props.index];
  const candles = pane.series.some((s) => s.kind === "candles");
  return (
    <div className="flex flex-wrap items-center gap-x-3 gap-y-0.5 text-xs leading-4 text-foreground">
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

function Items({ pane, index, hidden, theme, onToggle }: LegendProps & { pane: PaneSpec }) {
  return pane.series.map((s) => (
    <Item
      key={s.key}
      series={s}
      pane={pane}
      i={index}
      hidden={hidden.has(s.key)}
      theme={theme}
      onToggle={onToggle}
    />
  ));
}

function Item({
  series: s,
  pane,
  i,
  hidden,
  theme,
  onToggle,
}: {
  series: SeriesSpec;
  pane: PaneSpec;
  i: number;
  hidden: boolean;
  theme: Theme;
  onToggle: (key: string) => void;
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
    value = at(s.values);
  }
  return (
    <button
      type="button"
      title={`${hidden ? "Show" : "Hide"} ${s.key}`}
      onClick={() => onToggle(s.key)}
      className={cn(
        CHIP,
        "pointer-events-auto flex items-center gap-1.5 text-left hover:underline",
        hidden && "opacity-40 line-through",
      )}
    >
      <span
        className={cn("inline-block shrink-0", s.kind === "line" ? "h-0.5 w-3" : "size-2")}
        style={{ background: key }}
      />
      <span className="font-mono">{s.label}</span>
      <span className="tabular-nums">{hidden ? "" : value}</span>
    </button>
  );
}
