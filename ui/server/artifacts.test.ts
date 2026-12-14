import { createServer, request, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { apiMiddleware, exportsRoot } from "./artifacts";
import { exportsDir, MANIFEST, ROW } from "./testdir";

let server: Server;
let port: number;
let cleanup: () => Promise<void>;

beforeAll(async () => {
  const dir = await exportsDir();
  cleanup = dir.cleanup;
  const api = apiMiddleware(dir.root);
  server = createServer((req, res) => api(req, res, () => res.writeHead(418).end("next")));
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  port = (server.address() as AddressInfo).port;
});
afterAll(async () => {
  await new Promise((resolve) => server.close(resolve));
  await cleanup();
});

/** get sends the raw path as is: fetch would normalise `..` and `%2e%2e` away. */
function get(rawPath: string, method = "GET") {
  return new Promise<{ status: number; headers: Record<string, unknown>; body: string }>(
    (resolve, reject) => {
      const req = request({ host: "127.0.0.1", port, path: rawPath, method }, (res) => {
        let body = "";
        res.setEncoding("utf8");
        res.on("data", (chunk: string) => {
          body += chunk;
        });
        res.on("end", () => resolve({ status: res.statusCode ?? 0, headers: res.headers, body }));
      });
      req.on("error", reject);
      req.end();
    },
  );
}

describe("apiMiddleware", () => {
  it("lists the runs as JSON", async () => {
    const res = await get("/api/runs");
    expect(res.status).toBe(200);
    expect(res.headers["content-type"]).toBe("application/json; charset=utf-8");
    expect(res.headers["cache-control"]).toBe("no-store");
    const runs = JSON.parse(res.body) as { name: string }[];
    expect(runs.map((r) => r.name)).toContain("data_logger_1000_2000.jsonl");
  });

  it("streams a rows file with its length and type", async () => {
    const res = await get("/api/runs/data_logger_1000_2000.jsonl");
    expect(res.status).toBe(200);
    expect(res.headers["content-type"]).toBe("application/x-ndjson");
    expect(res.headers["content-length"]).toBe(String(ROW.length));
    expect(res.body).toBe(ROW);
  });

  it("streams a manifest as JSON", async () => {
    const res = await get("/api/runs/data_logger_1000_2000.manifest.json");
    expect(res.headers["content-type"]).toBe("application/json");
    expect(res.body).toBe(MANIFEST);
  });

  it("answers HEAD without a body", async () => {
    const res = await get("/api/runs/data_logger_1000_2000.jsonl", "HEAD");
    expect(res.status).toBe(200);
    expect(res.headers["content-length"]).toBe(String(ROW.length));
    expect(res.body).toBe("");
  });

  it.each([
    "/api/runs/..%2Foutside_1000_7000.jsonl",
    "/api/runs/%2e%2e",
    "/api/runs/link_1000_7000.jsonl",
    "/api/runs/missing_1000_2000.jsonl",
    "/api/runs/%E0%A4%A",
    "/api/runs/",
    "/api/runs/a/b",
    "/api/other",
    "/api",
  ])("answers 404 to %s", async (p) => {
    expect((await get(p)).status).toBe(404);
  });

  it("answers 405 to POST", async () => {
    const res = await get("/api/runs", "POST");
    expect(res.status).toBe(405);
    expect(res.headers.allow).toBe("GET, HEAD");
  });

  it("passes other paths on", async () => {
    expect((await get("/data")).status).toBe(418);
    expect((await get("/apis")).status).toBe(418);
  });
});

describe("exportsRoot", () => {
  it("defaults to data/exports under the repo root", () => {
    expect(exportsRoot("/repo", {})).toBe(path.join("/repo", "data", "exports"));
  });

  it("takes UI_EXPORTS_DIR, relative to the repo root", () => {
    expect(exportsRoot("/repo", { UI_EXPORTS_DIR: "out" })).toBe("/repo/out");
    expect(exportsRoot("/repo", { UI_EXPORTS_DIR: "/abs" })).toBe("/abs");
  });
});
