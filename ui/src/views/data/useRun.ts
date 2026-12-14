import { useEffect, useState } from "react";
import type { RunData, RunEntry } from "@/model/run";
import { isAbort, loadRun } from "@/parsers/loadRun";

export type RunState =
  | { status: "idle" }
  | { status: "loading"; name: string; loaded: number; total: number }
  | { status: "ready"; run: RunData }
  | { status: "error"; name: string; message: string };

// The last run loaded, kept across mounts of the Data view.
let cached: RunData | null = null;

function fromCache(entry: RunEntry | null): RunData | null {
  return entry && cached?.entry.name === entry.name && cached.entry.mtime === entry.mtime
    ? cached
    : null;
}

/**
 * useRun loads entry in a worker, or returns it from the cache when it is the last run loaded and
 * its file has not changed. A new entry aborts the load in flight.
 */
export function useRun(entry: RunEntry | null): RunState {
  const [state, setState] = useState<RunState>(() => {
    const run = fromCache(entry);
    return run ? { status: "ready", run } : { status: "idle" };
  });

  useEffect(() => {
    if (!entry) {
      setState({ status: "idle" });
      return;
    }
    const run = fromCache(entry);
    if (run) {
      setState({ status: "ready", run });
      return;
    }
    const { name, size } = entry;
    setState({ status: "loading", name, loaded: 0, total: size });
    const load = loadRun(entry, (loaded, total) =>
      setState({ status: "loading", name, loaded, total }),
    );
    load.promise.then(
      (run) => {
        cached = run;
        setState({ status: "ready", run });
      },
      (err: unknown) => {
        if (!isAbort(err)) setState({ status: "error", name, message: String(err) });
      },
    );
    return () => load.abort();
  }, [entry]);

  return state;
}
