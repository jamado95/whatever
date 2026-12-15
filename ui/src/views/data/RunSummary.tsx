import { useMemo } from "react";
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
import { nameText, type StreamName, streamNames } from "@/model/streamName";
import { StreamTags } from "./StreamTags";
import { groupByType, streamFeatures, type TypeGroup } from "./summary";

type Names = ReadonlyMap<string, StreamName>;

/** RunSummary shows what a loaded run holds: per stream, its range, rows and features found. */
export function RunSummary({ run }: { run: RunData }) {
  const names = useMemo(() => streamNames(run.streams), [run.streams]);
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
            <StreamRow key={s.id} stream={s} names={names} run={run} />
          ))}
        </TableBody>
      </Table>
    </section>
  );
}

function StreamRow({
  stream: s,
  names,
  run,
}: {
  stream: StreamSeries;
  names: Names;
  run: RunData;
}) {
  const name = names.get(s.id);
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
      <TableCell>{name?.rolling ? <StreamTags name={name} /> : "direct"}</TableCell>
      <TableCell className="tabular-nums">
        {empty ? "—" : formatClose(s.time[0] as number)}
      </TableCell>
      <TableCell className="tabular-nums">
        {empty ? "—" : formatClose(s.time[s.length - 1] as number)}
      </TableCell>
      <TableCell className="text-right tabular-nums">{formatCount(s.length)}</TableCell>
      <TableCell className="whitespace-normal">
        <ul className="flex flex-wrap gap-1">
          {groupByType(streamFeatures(s, run.features)).map((g) => (
            <TypeChip key={g.name} group={g} names={names} />
          ))}
        </ul>
      </TableCell>
    </TableRow>
  );
}

/** TypeChip is a feature type and its variants on a stream; a variant's composed ID is on hover. */
function TypeChip({ group, names }: { group: TypeGroup; names: Names }) {
  const bare = group.variants.every((v) => v.params === "");
  return (
    <li className="max-w-full">
      <Badge
        variant="outline"
        className="h-auto min-h-5 max-w-full shrink flex-wrap justify-start gap-x-2 gap-y-0 rounded-md font-mono whitespace-normal"
      >
        <span className={bare ? undefined : "font-normal text-muted-foreground"}>{group.name}</span>
        {group.variants.map((v) => (
          <Variant key={v.feature.id} {...v} names={names} />
        ))}
      </Badge>
    </li>
  );
}

/** Variant is one composed ID of a TypeChip, with its fields or how many partners it has. */
function Variant({ feature: f, params, names }: TypeGroup["variants"][number] & { names: Names }) {
  const n = f.partners.length;
  const detail = n > 0 ? `${n} pair${n > 1 ? "s" : ""}` : f.fields.join(", ");
  if (!params && !detail) return null;
  const partners = f.partners.map((id) => {
    const name = names.get(id);
    return name ? nameText(name) : id;
  });
  return (
    <span
      title={n > 0 ? `${f.id} with ${partners.join(", ")}` : f.id}
      className="whitespace-nowrap"
    >
      {params}
      {detail && <span className="ml-1 font-sans font-normal text-muted-foreground">{detail}</span>}
    </span>
  );
}
