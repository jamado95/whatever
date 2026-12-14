import { useEffect, useState } from "react";
import type { RunEntry } from "@/model/run";
import { listRuns } from "@/sources/api";

export type RunsState =
  | { status: "loading" }
  | { status: "ready"; runs: RunEntry[] }
  | { status: "error"; message: string };

/** useRuns lists the runs once per mount. */
export function useRuns(): RunsState {
  const [state, setState] = useState<RunsState>({ status: "loading" });
  useEffect(() => {
    const ctl = new AbortController();
    listRuns(ctl.signal).then(
      (runs) => setState({ status: "ready", runs }),
      (err: unknown) => {
        if (!ctl.signal.aborted) setState({ status: "error", message: String(err) });
      },
    );
    return () => ctl.abort();
  }, []);
  return state;
}
