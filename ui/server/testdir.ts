import { mkdir, mkdtemp, rm, symlink, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";

export const ROW =
  '{"stream":"BTCUSDT:5m:btc_5m","symbol":"BTCUSDT","timeframe":"5m","timestamp":1704067499999,"open":1,"high":2,"low":0.5,"close":1.5,"volume":10,"features":{}}\n';
export const V1_ROW =
  '{"close":1.5,"high":2,"low":0.5,"open":1,"symbol":"BTCUSDT","timeframe":"1h","timestamp":1704153599999,"volume":10}\n';
export const MANIFEST = '{"version":1}\n';

/**
 * exportsDir makes a temp root holding: a rows export with its manifest (newest), one without, a v1
 * export, an empty .jsonl, a .tmp, an .html, a subdirectory named as a run, and a symlink, named as
 * a run, to a rows file outside the root. Returns the root and a cleanup.
 */
export async function exportsDir() {
  const base = await mkdtemp(path.join(tmpdir(), "ui-runs-"));
  const root = path.join(base, "exports");
  await mkdir(root);

  const files: [string, string, number][] = [
    ["data_logger_1000_2000.jsonl", ROW, 400],
    ["data_logger_1000_2000.manifest.json", MANIFEST, 400],
    ["data_logger_v2_1000_3000.jsonl", ROW + ROW, 300],
    ["multi_multi_data_logger_1000_4000.jsonl", V1_ROW, 200],
    ["empty_1000_5000.jsonl", "", 100],
    ["export_123.jsonl.tmp", ROW, 500],
    ["data_logger_1000_2000.html", "<html></html>", 500],
  ];
  for (const [name, body, t] of files) {
    const file = path.join(root, name);
    await writeFile(file, body);
    await utimes(file, t, t);
  }
  await mkdir(path.join(root, "dir_1000_6000.jsonl"));

  const outside = path.join(base, "outside_1000_7000.jsonl");
  await writeFile(outside, ROW);
  await symlink(outside, path.join(root, "link_1000_7000.jsonl"));

  return { root, cleanup: () => rm(base, { recursive: true, force: true }) };
}
