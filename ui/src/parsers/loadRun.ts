import type { RunData, RunEntry } from "@/model/run";
import type { LoadReply, LoadRequest } from "./run.worker";

export interface RunLoad {
  promise: Promise<RunData>;
  /** abort stops the load: the worker is terminated and promise rejects with an AbortError. */
  abort(): void;
}

/** loadRun loads entry in a worker of its own, reporting progress in bytes. */
export function loadRun(
  entry: RunEntry,
  onProgress: (loaded: number, total: number) => void,
): RunLoad {
  const worker = new Worker(new URL("./run.worker.ts", import.meta.url), { type: "module" });
  let fail: (err: unknown) => void = () => {};

  const promise = new Promise<RunData>((resolve, reject) => {
    fail = reject;
    worker.onmessage = (e: MessageEvent<LoadReply>) => {
      const reply = e.data;
      if (reply.type === "progress") {
        onProgress(reply.loaded, reply.total);
        return;
      }
      worker.terminate();
      if (reply.type === "done") resolve(reply.run);
      else reject(new Error(reply.message));
    };
    worker.onerror = (e) => {
      worker.terminate();
      reject(new Error(e.message || "the loading worker failed"));
    };
    worker.postMessage({ entry } satisfies LoadRequest);
  });

  return {
    promise,
    abort() {
      worker.terminate();
      fail(new DOMException("run load aborted", "AbortError"));
    },
  };
}

/** isAbort reports whether err is the rejection of an aborted load. */
export function isAbort(err: unknown): boolean {
  return err instanceof DOMException && err.name === "AbortError";
}
