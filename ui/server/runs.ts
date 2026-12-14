import { open, readdir, realpath, stat } from "node:fs/promises";
import path from "node:path";

const ROWS_RE = /^(.+)_(\d+)_(\d+)\.jsonl$/;
const MANIFEST_RE = /^.+_\d+_\d+\.manifest\.json$/;
const SNIFF_BYTES = 64 * 1024;

/** RunFormat is what a run file's first line holds: data_logger's rows, or anything else. */
export type RunFormat = "rows" | "other";

export interface FileEntry {
  name: string;
  size: number;
  mtime: number; // ms since the epoch
}

/** RunEntry is a listed run: its rows file, parsed from the name, and its manifest when beside it. */
export interface RunEntry extends FileEntry {
  engine: string;
  first: number; // first close, ms
  last: number; // last close, ms
  format: RunFormat;
  manifest: FileEntry | null;
}

/** parseRunName splits `<engine>_<first>_<last>.jsonl`, or returns null for any other name. */
export function parseRunName(
  name: string,
): { base: string; engine: string; first: number; last: number } | null {
  const m = ROWS_RE.exec(name);
  if (!m) return null;
  const [, engine = "", first = "", last = ""] = m;
  return {
    base: name.slice(0, -".jsonl".length),
    engine,
    first: Number(first),
    last: Number(last),
  };
}

/** isRunFileName reports whether name is one path segment naming a rows file or a manifest. */
export function isRunFileName(name: string): boolean {
  if (name === "" || name === "." || name === "..") return false;
  if (/[/\\\0]/.test(name)) return false;
  return ROWS_RE.test(name) || MANIFEST_RE.test(name);
}

/**
 * resolveRunFile returns the real path of the rows file or manifest name names under root, or null
 * when the name is refused, the file is missing, it is not a regular file, or its real path (symlinks
 * resolved) is not directly in root's.
 */
export async function resolveRunFile(root: string, name: string): Promise<string | null> {
  if (!isRunFileName(name)) return null;
  try {
    const rootReal = await realpath(root);
    const real = await realpath(path.join(rootReal, name));
    if (path.dirname(real) !== rootReal) return null;
    return (await stat(real)).isFile() ? real : null;
  } catch {
    return null;
  }
}

/** listRuns lists the runs directly under root, newest first; a missing root lists nothing. */
export async function listRuns(root: string): Promise<RunEntry[]> {
  let names: string[];
  try {
    names = await readdir(root);
  } catch {
    return [];
  }

  const runs: RunEntry[] = [];
  for (const name of names) {
    const parsed = parseRunName(name);
    if (!parsed) continue;
    const file = await fileEntry(root, name);
    if (!file) continue;
    runs.push({
      ...file,
      engine: parsed.engine,
      first: parsed.first,
      last: parsed.last,
      format: await sniff(path.join(root, name)),
      manifest: await fileEntry(root, `${parsed.base}.manifest.json`),
    });
  }
  return runs.sort((a, b) => b.mtime - a.mtime || a.name.localeCompare(b.name));
}

async function fileEntry(root: string, name: string): Promise<FileEntry | null> {
  const real = await resolveRunFile(root, name);
  if (!real) return null;
  const st = await stat(real);
  return { name, size: st.size, mtime: st.mtimeMs };
}

/** sniff classifies a file by its first line, read from at most its first SNIFF_BYTES. */
async function sniff(file: string): Promise<RunFormat> {
  const handle = await open(file, "r");
  try {
    const buf = Buffer.alloc(SNIFF_BYTES);
    const { bytesRead } = await handle.read(buf, 0, SNIFF_BYTES, 0);
    const text = buf.subarray(0, bytesRead).toString("utf8");
    const end = text.indexOf("\n");
    const row: unknown = JSON.parse(end < 0 ? text : text.slice(0, end));
    return isRowLike(row) ? "rows" : "other";
  } catch {
    return "other";
  } finally {
    await handle.close();
  }
}

function isRowLike(v: unknown): boolean {
  if (typeof v !== "object" || v === null) return false;
  const { stream, features } = v as Record<string, unknown>;
  return (
    typeof stream === "string" &&
    typeof features === "object" &&
    features !== null &&
    !Array.isArray(features)
  );
}
