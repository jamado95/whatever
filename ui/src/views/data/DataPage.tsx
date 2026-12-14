import { useMemo } from "react";
import { useSearchParams } from "react-router";
import { Progress } from "@/components/ui/progress";
import { formatBytes } from "@/lib/format";
import { RunPicker } from "./RunPicker";
import { RunSummary } from "./RunSummary";
import { type RunState, useRun } from "./useRun";
import { useRuns } from "./useRuns";

/** DataPage lists the runs and summarises the one named by `?run=`. */
export function DataPage() {
  const [params, setParams] = useSearchParams();
  const name = params.get("run");
  const runs = useRuns();
  const entry = useMemo(
    () => (runs.status === "ready" ? (runs.runs.find((r) => r.name === name) ?? null) : null),
    [runs, name],
  );
  const run = useRun(entry);

  return (
    <div className="flex flex-col gap-8">
      <RunPicker state={runs} selected={name} onSelect={(n) => setParams({ run: n })} />
      {name && runs.status === "ready" && !entry ? (
        <p className="text-sm text-destructive">No run named {name} in the exports directory.</p>
      ) : (
        <RunStatus state={run} />
      )}
    </div>
  );
}

function RunStatus({ state }: { state: RunState }) {
  switch (state.status) {
    case "idle":
      return null;
    case "loading": {
      const pct = state.total > 0 ? (100 * state.loaded) / state.total : 0;
      return (
        <section className="flex max-w-md flex-col gap-2">
          <p className="text-sm text-muted-foreground">
            Loading <span className="font-mono">{state.name}</span>: {formatBytes(state.loaded)} of{" "}
            {formatBytes(state.total)}
          </p>
          <Progress value={pct} />
        </section>
      );
    }
    case "error":
      return (
        <p className="text-sm text-destructive">
          Could not load <span className="font-mono">{state.name}</span>: {state.message}
        </p>
      );
    case "ready":
      return <RunSummary run={state.run} />;
  }
}
