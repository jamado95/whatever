/*
Loads one run off the main thread: fetches its manifest, then streams its rows through the parsers,
and posts progress and, at the end, the RunData with its arrays' buffers transferred.
*/
import type { RunData, RunEntry } from "@/model/run";
import { runFileUrl } from "@/sources/api";
import { LineSplitter } from "./lines";
import { parseManifest } from "./manifest";
import { RowsParser } from "./rows";

export interface LoadRequest {
  entry: RunEntry;
}

export type LoadReply =
  | { type: "progress"; loaded: number; total: number }
  | { type: "done"; run: RunData }
  | { type: "error"; message: string };

function post(reply: LoadReply, transfer: Transferable[] = []): void {
  self.postMessage(reply, { transfer });
}

async function get(name: string): Promise<Response> {
  const res = await fetch(runFileUrl(name));
  if (!res.ok || !res.body) throw new Error(`GET ${name}: ${res.status} ${res.statusText}`);
  return res;
}

async function load({ entry }: LoadRequest): Promise<void> {
  const start = performance.now();

  let manifest = null;
  if (entry.manifest) {
    const text = await (await get(entry.manifest.name)).text();
    let json: unknown;
    try {
      json = JSON.parse(text);
    } catch {
      throw new Error("manifest: not JSON");
    }
    manifest = parseManifest(json);
  }

  const res = await get(entry.name);
  const total = Number(res.headers.get("Content-Length")) || entry.size;
  const reader = (res.body as ReadableStream<Uint8Array>).getReader();
  const decoder = new TextDecoder();
  const lines = new LineSplitter();
  const parser = new RowsParser(manifest);

  let loaded = 0;
  let reported = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    loaded += value.byteLength;
    for (const line of lines.push(decoder.decode(value, { stream: true }))) parser.push(line);
    if (loaded - reported >= total / 100) {
      reported = loaded;
      post({ type: "progress", loaded, total });
    }
  }
  for (const line of [...lines.push(decoder.decode()), ...lines.end()]) parser.push(line);

  const run: RunData = { ...parser.finish(), entry, manifest, loadMs: performance.now() - start };
  post({ type: "done", run }, buffers(run));
}

/** buffers lists every array buffer of run, to transfer rather than copy. */
function buffers(run: RunData): Transferable[] {
  return run.streams.flatMap((s) => [
    ...[s.time, s.open, s.high, s.low, s.close, s.volume].map((a) => a.buffer),
    ...s.series.map((x) => x.values.buffer),
  ]);
}

self.onmessage = (e: MessageEvent<LoadRequest>) => {
  load(e.data).catch((err: unknown) => {
    post({ type: "error", message: err instanceof Error ? err.message : String(err) });
  });
};
