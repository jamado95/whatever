import type { LogicalRange } from "lightweight-charts";
import { ArrowLeft } from "lucide-react";
import { type ReactNode, type RefObject, useId, useMemo, useRef, useState } from "react";
import { Link, useSearchParams } from "react-router";
import { useTheme } from "@/app/ThemeProvider";
import { Chart, type ChartHandle } from "@/charts/Chart";
import { type View, viewOf } from "@/charts/data";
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
import { closedBars, timeframeMs } from "@/model/rolling";
import type { RunData, StreamSeries } from "@/model/run";
import { streamNames } from "@/model/streamName";
import { FeatureMenu } from "./FeatureMenu";
import { CollapsedPanes, PaneLegend } from "./Legend";
import { featureGroups, LayoutError, partnerName, streamLayout } from "./layout";
import { partnersAt, partnersOff } from "./partners";
import { StreamTags } from "./StreamTags";

const BARS = 200;
const DATE = { hint: "YYYY-MM-DD[ HH:MM[:SS]] UTC", className: "h-8 w-56 font-mono text-xs" };

/** StreamView charts one stream of a loaded run, under its toolbar. */
export function StreamView({ run, streamId }: { run: RunData; streamId: string }) {
  const stream = run.streams.find((s) => s.id === streamId);
  const view = useRef<View | null>(null);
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
        <StreamChart key={stream.id} run={run} stream={stream} toolbar={toolbar} view={view} />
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

/**
 * StreamChart charts a stream, opening on `view`, the stretch of time the last chart was left on. It
 * replaces that view only once it is panned, zoomed or given another bar count, so a chart that could
 * not open on it (openRange) does not lose it.
 */
function StreamChart({
  run,
  stream,
  toolbar,
  view,
}: {
  run: RunData;
  stream: StreamSeries;
  toolbar: ReactNode;
  view: RefObject<View | null>;
}) {
  const { theme } = useTheme();
  const [off, setOff] = useState<ReadonlySet<string>>(() => partnersOff(stream));
  const [volume, setVolume] = useState(true);
  const [hidden, setHidden] = useState<ReadonlySet<string>>(new Set());
  const [hover, setHover] = useState<number | null>(null);
  const [pointed, setPointed] = useState<string | null>(null); // the line under the pointer
  const [entry, setEntry] = useState<string | null>(null); // the legend entry under it
  const [range, setRange] = useState<LogicalRange | null>(null);
  const [from, setFrom] = useState<number | null>(null);
  const [to, setTo] = useState<number | null>(null);
  const [bars, setBars] = useState(BARS);
  const [navigator, setNavigator] = useState(false);
  const [closed, setClosed] = useState(false);
  const chart = useRef<ChartHandle>(null);
  const moved = useRef(false); // since the chart opened

  const groups = useMemo(() => featureGroups(stream, run.features), [stream, run.features]);
  const names = useMemo(() => streamNames(run.streams), [run.streams]);
  const rolling = names.get(stream.id)?.source != null;
  const windowMs = rolling ? timeframeMs(stream.timeframe) : null;
  const shown = useMemo(
    () => (closed && windowMs !== null ? closedBars(stream, windowMs) : stream),
    [stream, closed, windowMs],
  );
  const price = rolling && !closed ? "line" : "candles";
  const built = useMemo((): { spec: ChartSpec } | { error: string } => {
    if (stream.length > 0 && shown.length === 0) {
      return { error: `No closed bars: no ${stream.timeframe} window ends within this run.` };
    }
    try {
      return { spec: streamLayout(shown, run.features, { off, volume, price, from, to, names }) };
    } catch (err) {
      if (err instanceof LayoutError) return { error: err.message };
      throw err;
    }
  }, [stream, shown, run.features, off, volume, price, from, to, names]);

  const toggle = <T,>(set: ReadonlySet<T>, item: T, on: boolean): ReadonlySet<T> => {
    const next = new Set(set);
    if (on) next.add(item);
    else next.delete(item);
    return next;
  };

  const onHover = (index: number | null, line: string | null) => {
    setHover(index);
    setPointed(line);
  };

  const n = "spec" in built ? built.spec.time.length : 0;
  const lastInView = range ? Math.min(n - 1, Math.max(0, Math.floor(range.to))) : n - 1;
  const index = hover ?? lastInView; // the bar the legend reads
  const row = ("spec" in built ? built.spec.first : 0) + index; // and its row in `shown`

  const controls = (
    <Toolbar>
      {toolbar}
      {windowMs !== null && (
        <Toggle
          label="Closed bars"
          checked={closed}
          onChange={(on) => {
            setClosed(on);
            onHover(null, null);
            moved.current = false; // a new chart, opening on the view
          }}
        />
      )}
      <FeatureMenu
        groups={groups}
        off={off}
        volume={volume}
        partners={(id) =>
          partnersAt(shown, id, row).map((p) => ({ ...p, label: partnerName(p.stream, names) }))
        }
        onFeature={(id, on) => setOff((s) => toggle(s, id, !on))}
        onPartners={(keys, on) =>
          setOff((s) => keys.reduce((next, key) => toggle(next, key, !on), s))
        }
        onVolume={setVolume}
      />
      <Field label="From" initial="" read={readDate} onApply={setFrom} {...DATE} />
      <Field label="To" initial="" read={readDate} onApply={setTo} {...DATE} />
      <Field
        label="Bars"
        initial={String(BARS)}
        read={readBars}
        onApply={(n) => {
          if (n !== bars) moved.current = true;
          setBars(n);
        }}
        hint="0 for all"
        className="h-8 w-20"
      />
      <Toggle label="Navigator" checked={navigator} onChange={setNavigator} />
    </Toolbar>
  );

  if ("error" in built) {
    return (
      <>
        {controls}
        <p className="text-sm text-destructive">{built.error}</p>
      </>
    );
  }
  const { spec } = built;
  const onRange = (r: LogicalRange | null) => {
    setRange(r);
    if (r && moved.current) view.current = viewOf(spec.time, r);
  };
  const legend = {
    spec,
    index,
    hidden,
    theme,
    onToggle: (key: string) => {
      setHidden((s) => toggle(s, key, !s.has(key)));
      setEntry(null); // the entry may go with its pane, never seeing the pointer leave
    },
    onHighlight: setEntry,
    streamLink: (id: string) =>
      run.streams.some((s) => s.id === id && s.length > 0)
        ? `?${new URLSearchParams({ run: run.entry.name, stream: id })}`
        : null,
  };

  return (
    <>
      {controls}
      <CollapsedPanes {...legend} />
      {n === 0 ? (
        <p className="text-sm text-muted-foreground">No bars between From and To.</p>
      ) : (
        <>
          <div
            className="relative min-h-0 flex-1"
            onPointerMoveCapture={(e) => {
              if (e.buttons !== 0) moved.current = true;
            }}
            onWheelCapture={() => {
              moved.current = true;
            }}
          >
            <Chart
              key={String(closed)}
              ref={chart}
              spec={spec}
              bars={bars}
              start={view.current}
              hidden={hidden}
              theme={theme}
              highlighted={entry ?? pointed}
              index={legend.index}
              paneLabel={(pane) => <PaneLegend pane={pane} {...legend} />}
              onHover={onHover}
              onRange={onRange}
            />
          </div>
          {navigator && (
            <Navigator
              spec={spec}
              theme={theme}
              range={range}
              onRange={(r) => {
                moved.current = true;
                chart.current?.setRange(r);
              }}
            />
          )}
        </>
      )}
      <Attribution />
    </>
  );
}

/** Toggle is a labelled switch of the toolbar. */
function Toggle({
  label,
  checked,
  onChange,
}: {
  label: string;
  checked: boolean;
  onChange: (on: boolean) => void;
}) {
  const id = useId();
  return (
    <span className="flex items-center gap-2">
      <Switch id={id} checked={checked} onCheckedChange={onChange} />
      <label htmlFor={id} className="text-sm">
        {label}
      </label>
    </span>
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
