import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { isRunFileName, listRuns, parseRunName, resolveRunFile } from "./runs";
import { exportsDir, MANIFEST, ROW } from "./testdir";

let root: string;
let cleanup: () => Promise<void>;

beforeAll(async () => {
  ({ root, cleanup } = await exportsDir());
});
afterAll(() => cleanup());

describe("parseRunName", () => {
  it("splits engine, first and last", () => {
    expect(parseRunName("multi_multi_data_logger_v2_1704067499999_1707067199999.jsonl")).toEqual({
      base: "multi_multi_data_logger_v2_1704067499999_1707067199999",
      engine: "multi_multi_data_logger_v2",
      first: 1704067499999,
      last: 1707067199999,
    });
  });

  it.each(["data_logger_1000.jsonl", "data_logger_1000_2000.manifest.json", "export_1.jsonl.tmp"])(
    "rejects %s",
    (name) => {
      expect(parseRunName(name)).toBeNull();
    },
  );
});

describe("isRunFileName", () => {
  it.each(["", ".", "..", "a/b_1_2.jsonl", "a\\b_1_2.jsonl", "a\0_1_2.jsonl", "x.txt"])(
    "refuses %j",
    (name) => {
      expect(isRunFileName(name)).toBe(false);
    },
  );
});

describe("listRuns", () => {
  it("lists the four runs, newest first, with their manifest and format", async () => {
    const runs = await listRuns(root);
    expect(runs.map((r) => [r.name, r.engine, r.first, r.last, r.format])).toEqual([
      ["data_logger_1000_2000.jsonl", "data_logger", 1000, 2000, "rows"],
      ["data_logger_v2_1000_3000.jsonl", "data_logger_v2", 1000, 3000, "rows"],
      ["multi_multi_data_logger_1000_4000.jsonl", "multi_multi_data_logger", 1000, 4000, "other"],
      ["empty_1000_5000.jsonl", "empty", 1000, 5000, "other"],
    ]);
    expect(runs[0]?.size).toBe(ROW.length);
    expect(runs[0]?.mtime).toBe(400_000);
    expect(runs[0]?.manifest).toEqual({
      name: "data_logger_1000_2000.manifest.json",
      size: MANIFEST.length,
      mtime: 400_000,
    });
    expect(runs.slice(1).map((r) => r.manifest)).toEqual([null, null, null]);
  });

  it("lists nothing for a missing root", async () => {
    expect(await listRuns(path.join(root, "missing"))).toEqual([]);
  });
});

describe("resolveRunFile", () => {
  it.each(["data_logger_1000_2000.jsonl", "data_logger_1000_2000.manifest.json"])(
    "resolves %s",
    async (name) => {
      expect(await resolveRunFile(root, name)).toBe(path.join(root, name));
    },
  );

  it.each([
    "..",
    ".",
    "../outside_1000_7000.jsonl",
    "sub/data_logger_1000_2000.jsonl",
    "sub\\data_logger_1000_2000.jsonl",
    "%2F",
    "%2e%2e",
    "data_logger\0_1000_2000.jsonl",
    "/tmp/data_logger_1000_2000.jsonl",
    "missing_1000_2000.jsonl",
    "data_logger_1000_2000.html",
    "dir_1000_6000.jsonl",
    "link_1000_7000.jsonl",
  ])("refuses %j", async (name) => {
    expect(await resolveRunFile(root, name)).toBeNull();
  });
});
