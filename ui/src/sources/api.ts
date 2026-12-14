import type { RunEntry } from "@/model/run";

/** listRuns fetches the runs the artifact server lists (server/artifacts.ts). */
export async function listRuns(signal?: AbortSignal): Promise<RunEntry[]> {
  const res = await fetch("/api/runs", { signal });
  if (!res.ok) throw new Error(`GET /api/runs: ${res.status} ${res.statusText}`);
  return (await res.json()) as RunEntry[];
}

/** runFileUrl is where a run's rows file or manifest is served. */
export function runFileUrl(name: string): string {
  return `/api/runs/${encodeURIComponent(name)}`;
}
