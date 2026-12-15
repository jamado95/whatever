import type { ReactNode } from "react";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { formatBytes, formatClose, formatTime } from "@/lib/format";
import { Tag } from "./Tag";
import type { RunsState } from "./useRuns";

const NO_MANIFEST =
  "The engine wrote no manifest beside this run: feature types, pairs and fields are read from its values and names";

/** RunPicker lists the runs in data_logger's row format, newest first; selecting one opens it. */
export function RunPicker({
  state,
  selected,
  onSelect,
}: {
  state: RunsState;
  selected: string | null;
  onSelect: (name: string) => void;
}) {
  if (state.status === "loading") return <Note>Listing runs…</Note>;
  if (state.status === "error") return <Note>Could not list the runs: {state.message}</Note>;

  const runs = state.runs.filter((r) => r.format === "rows");
  const others = state.runs.length - runs.length;
  return (
    <section className="flex flex-col gap-2">
      <h2 className="text-sm font-medium">Runs</h2>
      {runs.length === 0 ? (
        <Note>
          No runs in the exports directory. <code>make run</code> writes one.
        </Note>
      ) : (
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Run</TableHead>
              <TableHead>First close (UTC)</TableHead>
              <TableHead>Last close (UTC)</TableHead>
              <TableHead>Engine</TableHead>
              <TableHead className="text-right">Size</TableHead>
              <TableHead>Modified (UTC)</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {runs.map((r) => (
              <TableRow key={r.name} data-state={r.name === selected ? "selected" : undefined}>
                <TableCell>
                  <span className="flex items-center gap-2">
                    <button
                      type="button"
                      className="font-mono text-xs underline-offset-4 hover:underline"
                      onClick={() => onSelect(r.name)}
                    >
                      {r.name}
                    </button>
                    {!r.manifest && <Tag hint={NO_MANIFEST}>no manifest</Tag>}
                  </span>
                </TableCell>
                <TableCell className="tabular-nums">{formatClose(r.first)}</TableCell>
                <TableCell className="tabular-nums">{formatClose(r.last)}</TableCell>
                <TableCell>{r.engine}</TableCell>
                <TableCell className="text-right tabular-nums">{formatBytes(r.size)}</TableCell>
                <TableCell className="tabular-nums">{formatTime(r.mtime)}</TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      )}
      {others > 0 && (
        <Note>
          {others} {others === 1 ? "export is" : "exports are"} in another format, not listed: see{" "}
          <code>scripts/plot_market_data.py</code>.
        </Note>
      )}
    </section>
  );
}

function Note({ children }: { children: ReactNode }) {
  return <p className="text-sm text-muted-foreground">{children}</p>;
}
