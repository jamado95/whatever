import { Link } from "react-router";
import { Badge } from "@/components/ui/badge";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { formatClose, formatCount } from "@/lib/format";
import type { RunData, StreamSeries } from "@/model/run";
import { streamFeatures } from "./summary";

/** RunSummary shows what a loaded run holds: per stream, its range, rows and features found. */
export function RunSummary({ run }: { run: RunData }) {
  const manifest = run.manifest
    ? `manifest v${run.manifest.version}`
    : "no manifest: semantics from the values";
  return (
    <section className="flex flex-col gap-2">
      <h2 className="font-mono text-sm font-medium">{run.entry.name}</h2>
      <p className="text-sm text-muted-foreground">
        {formatCount(run.rows)} rows · {run.streams.length} streams · {run.features.length} features
        · {manifest} · loaded in {formatCount(Math.round(run.loadMs))} ms
      </p>
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Stream</TableHead>
            <TableHead>Symbol</TableHead>
            <TableHead>Timeframe</TableHead>
            <TableHead>Kind</TableHead>
            <TableHead>First close (UTC)</TableHead>
            <TableHead>Last close (UTC)</TableHead>
            <TableHead className="text-right">Rows</TableHead>
            <TableHead>Features</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {run.streams.map((s) => (
            <StreamRow key={s.id} stream={s} run={run} />
          ))}
        </TableBody>
      </Table>
    </section>
  );
}

function StreamRow({ stream: s, run }: { stream: StreamSeries; run: RunData }) {
  const d = s.description;
  const empty = s.length === 0;
  return (
    <TableRow className="align-top">
      <TableCell className="font-mono text-xs">
        {empty ? (
          s.id
        ) : (
          <Link
            to={{ search: `?${new URLSearchParams({ run: run.entry.name, stream: s.id })}` }}
            className="underline-offset-4 hover:underline"
          >
            {s.id}
          </Link>
        )}
      </TableCell>
      <TableCell>{s.symbol}</TableCell>
      <TableCell>{s.timeframe}</TableCell>
      <TableCell>
        {d ? (d.kind === "derived" ? `rolling, from ${d.source}` : "direct") : "—"}
      </TableCell>
      <TableCell className="tabular-nums">
        {empty ? "—" : formatClose(s.time[0] as number)}
      </TableCell>
      <TableCell className="tabular-nums">
        {empty ? "—" : formatClose(s.time[s.length - 1] as number)}
      </TableCell>
      <TableCell className="text-right tabular-nums">{formatCount(s.length)}</TableCell>
      <TableCell className="whitespace-normal">
        <ul className="flex flex-col gap-1">
          {streamFeatures(s, run.features).map((f) => (
            <li key={f.id} className="flex flex-wrap items-baseline gap-1.5">
              <Badge variant="outline" className="font-mono">
                {f.id}
              </Badge>
              <span className="text-xs text-muted-foreground">
                {f.type ?? "unknown type"}
                {f.fields.length > 0 && `: ${f.fields.join(", ")}`}
                {f.partners.length > 0 && ` with ${f.partners.join(", ")}`}
              </span>
            </li>
          ))}
        </ul>
      </TableCell>
    </TableRow>
  );
}
