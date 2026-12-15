import type { LogicalRange } from "lightweight-charts";
import { ArrowLeft } from "lucide-react";
import { type ReactNode, useId, useMemo, useRef, useState } from "react";
import { Link, useSearchParams } from "react-router";
import { useTheme } from "@/app/ThemeProvider";
import { Chart, type ChartHandle } from "@/charts/Chart";
import { Navigator } from "@/charts/Navigator";
import type { ChartSpec } from "@/charts/spec";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectLabel,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { parseUtc } from "@/lib/format";
import type { RunData, StreamSeries } from "@/model/run";
import { streamNames } from "@/model/streamName";
import { FeatureMenu } from "./FeatureMenu";
import { CollapsedPanes, PaneLegend } from "./Legend";
import { featureGroups, LayoutError, streamLayout } from "./layout";
import { StreamTags } from "./StreamTags";

const BARS = 200;
const DATE = { hint: "YYYY-MM-DD[ HH:MM[:SS]] UTC", className: "h-8 w-56 font-mono text-xs" };

/** StreamView charts one stream of a loaded run, under its toolbar. */
export function StreamView({ run, streamId }: { run: RunData; streamId: string }) {
  const stream = run.streams.find((s) => s.id === streamId);
  const back = `?${new URLSearchParams({ run: run.entry.name })}`;
  const toolbar = (
    <>
      <Button variant="ghost" size="sm" asChild>
        <Link to={{ search: back }}>
          <ArrowLeft />
          Run
        </Link>
      </Button>
      <StreamSelect run={run} value={streamId} />
    </>
  );
  return (
    <div className="flex h-full min-h-0 flex-col gap-3">
      {stream ? (
        <StreamChart key={stream.id} run={run} stream={stream} toolbar={toolbar} />
      ) : (
        <>
          <Toolbar>{toolbar}</Toolbar>
          <p className="text-sm text-destructive">No stream {streamId} in this run.</p>
        </>
      )}
    </div>
  );
}

function Toolbar({ children }: { children: ReactNode }) {
  return <div className="flex flex-wrap items-center gap-2">{children}</div>;
}

/**
 * StreamSelect is the view's title, the charted stream's name, and switches stream, grouped by
 * symbol; streams without rows cannot be picked.
 */
function StreamSelect({ run, value }: { run: RunData; value: string }) {
  const [, setParams] = useSearchParams();
  const names = useMemo(() => streamNames(run.streams), [run.streams]);
  const symbols = [...new Set(run.streams.map((s) => s.symbol))];
  const name = names.get(value);
  return (
    <Select value={value} onValueChange={(stream) => setParams({ run: run.entry.name, stream })}>
      <SelectTrigger size="sm" aria-label="Stream" className="font-medium">
        <SelectValue>
          {name ? (
            <>
              {name.symbol} {name.timeframe}
              <StreamTags name={name} />
            </>
          ) : (
            "Pick a stream"
          )}
        </SelectValue>
      </SelectTrigger>
      <SelectContent position="popper" align="start">
        {symbols.map((symbol) => (
          <SelectGroup key={symbol}>
            <SelectLabel>{symbol}</SelectLabel>
            {run.streams
              .filter((s) => s.symbol === symbol)
              .map((s) => (
                <SelectItem key={s.id} value={s.id} disabled={s.length === 0}>
                  {s.timeframe}
                  <StreamTags name={names.get(s.id)} />
                  {s.length === 0 && <span className="text-xs">no rows</span>}
                </SelectItem>
              ))}
          </SelectGroup>
        ))}
      </SelectContent>
    </Select>
  );
}

function StreamChart({
  run,
  stream,
  toolbar,
}: {
  run: RunData;
  stream: StreamSeries;
  toolbar: ReactNode;
}) {
  const { theme } = useTheme();
  const [off, setOff] = useState<ReadonlySet<string>>(new Set());
  const [volume, setVolume] = useState(true);
  const [hidden, setHidden] = useState<ReadonlySet<string>>(new Set());
  const [hover, setHover] = useState<number | null>(null);
  const [range, setRange] = useState<LogicalRange | null>(null);
  const [from, setFrom] = useState<number | null>(null);
  const [to, setTo] = useState<number | null>(null);
  const [bars, setBars] = useState(BARS);
  const [navigator, setNavigator] = useState(false);
  const chart = useRef<ChartHandle>(null);
  const navId = useId();

  const groups = useMemo(() => featureGroups(stream, run.features), [stream, run.features]);
  const names = useMemo(() => streamNames(run.streams), [run.streams]);
  const built = useMemo((): { spec: ChartSpec } | { error: string } => {
    try {
      return { spec: streamLayout(stream, run.features, { off, volume, from, to, names }) };
    } catch (err) {
      if (err instanceof LayoutError) return { error: err.message };
      throw err;
    }
  }, [stream, run.features, off, volume, from, to, names]);

  const toggle = <T,>(set: ReadonlySet<T>, item: T, on: boolean): ReadonlySet<T> => {
    const next = new Set(set);
    if (on) next.add(item);
    else next.delete(item);
    return next;
  };

  if ("error" in built) {
    return (
      <>
        <Toolbar>{toolbar}</Toolbar>
        <p className="text-sm text-destructive">{built.error}</p>
      </>
    );
  }
  const { spec } = built;
  const n = spec.time.length;
  const lastInView = range ? Math.min(n - 1, Math.max(0, Math.floor(range.to))) : n - 1;
  const legend = {
    spec,
    index: hover ?? lastInView,
    hidden,
    theme,
    onToggle: (key: string) => setHidden((s) => toggle(s, key, !s.has(key))),
  };

  return (
    <>
      <Toolbar>
        {toolbar}
        <FeatureMenu
          groups={groups}
          off={off}
          volume={volume}
          onFeature={(id, on) => setOff((s) => toggle(s, id, !on))}
          onVolume={setVolume}
        />
        <Field label="From" initial="" read={readDate} onApply={setFrom} {...DATE} />
        <Field label="To" initial="" read={readDate} onApply={setTo} {...DATE} />
        <Field
          label="Bars"
          initial={String(BARS)}
          read={readBars}
          onApply={setBars}
          hint="0 for all"
          className="h-8 w-20"
        />
        <span className="flex items-center gap-2">
          <Switch id={navId} checked={navigator} onCheckedChange={setNavigator} />
          <label htmlFor={navId} className="text-sm">
            Navigator
          </label>
        </span>
      </Toolbar>
      <CollapsedPanes {...legend} />
      {n === 0 ? (
        <p className="text-sm text-muted-foreground">No bars between From and To.</p>
      ) : (
        <>
          <div className="relative min-h-0 flex-1">
            <Chart
              ref={chart}
              spec={spec}
              bars={bars}
              hidden={hidden}
              theme={theme}
              paneLabel={(pane) => <PaneLegend pane={pane} {...legend} />}
              onHover={setHover}
              onRange={setRange}
            />
          </div>
          {navigator && (
            <Navigator
              spec={spec}
              theme={theme}
              range={range}
              onRange={(r) => chart.current?.setRange(r)}
            />
          )}
        </>
      )}
      <Attribution />
    </>
  );
}

/** Parsed is a field's text read: a value to apply, or text to refuse. */
type Parsed<T> = { ok: true; value: T } | { ok: false };

/** readDate reads a UTC date for From or To; empty clears it. */
function readDate(text: string): Parsed<number | null> {
  if (text.trim() === "") return { ok: true, value: null };
  const ms = parseUtc(text);
  return ms === null ? { ok: false } : { ok: true, value: ms };
}

/** readBars reads a whole number of bars, 0 for all. */
function readBars(text: string): Parsed<number> {
  return /^\d+$/.test(text.trim()) ? { ok: true, value: Number(text) } : { ok: false };
}

/** Field is a text input applied on Enter or on leaving it; text that does not read is marked. */
function Field<T>({
  label,
  initial,
  read,
  onApply,
  hint,
  className,
}: {
  label: string;
  initial: string;
  read: (text: string) => Parsed<T>;
  onApply: (value: T) => void;
  hint: string;
  className: string;
}) {
  const id = useId();
  const [text, setText] = useState(initial);
  const [bad, setBad] = useState(false);
  const apply = () => {
    const r = read(text);
    setBad(!r.ok);
    if (r.ok) onApply(r.value);
  };
  return (
    <span className="flex items-center gap-1.5">
      <label htmlFor={id} className="text-sm text-muted-foreground">
        {label}
      </label>
      <Input
        id={id}
        value={text}
        aria-invalid={bad}
        title={hint}
        placeholder={hint}
        className={className}
        onChange={(e) => setText(e.target.value)}
        onBlur={apply}
        onKeyDown={(e) => e.key === "Enter" && apply()}
      />
    </span>
  );
}

/** Attribution is lightweight-charts' notice, as its licence asks (with the logo's link). */
function Attribution() {
  return (
    <p className="text-[11px] text-muted-foreground">
      TradingView Lightweight Charts™ · Copyright (c) 2025 TradingView, Inc. ·{" "}
      <a href="https://www.tradingview.com/" className="underline underline-offset-2">
        https://www.tradingview.com/
      </a>
    </p>
  );
}
