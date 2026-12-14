import { cn } from "cn";
import type { Theme } from "@/app/theme";
import type { ChartSpec, PaneSpec, SeriesSpec } from "@/charts/spec";
import { lineColor, UP, VOLUME_UP } from "@/charts/theme";
import { formatClose, formatPrice, formatValue } from "@/lib/format";

/**
 * Legend lists every pane's series with its value at bar `index`, one row per pane. Clicking a
 * series hides or shows it; the candles cannot be hidden.
 */
export function Legend({
  spec,
  index,
  hidden,
  theme,
  onToggle,
}: {
  spec: ChartSpec;
  index: number | null;
  hidden: ReadonlySet<string>;
  theme: Theme;
  onToggle: (key: string) => void;
}) {
  const i = index ?? spec.time.length - 1;
  const time = spec.time[i];
  return (
    <div className="flex flex-col gap-1 text-xs">
      <div className="font-medium tabular-nums">
        {time === undefined ? "—" : `${formatClose(time)} UTC`}
      </div>
      {spec.panes.map((pane) => (
        <div key={pane.id} className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
          <span className="w-16 shrink-0 truncate text-muted-foreground">{pane.title}</span>
          {pane.series.map((s) => (
            <Item
              key={s.key}
              series={s}
              pane={pane}
              i={i}
              hidden={hidden.has(s.key)}
              theme={theme}
              onToggle={onToggle}
            />
          ))}
        </div>
      ))}
    </div>
  );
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
      <span className="flex gap-2 tabular-nums">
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
      title={hidden ? `Show ${s.label}` : `Hide ${s.label}`}
      onClick={() => onToggle(s.key)}
      className={cn(
        "flex items-center gap-1.5 hover:underline",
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
