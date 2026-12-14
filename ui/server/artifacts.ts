import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import type { IncomingMessage, ServerResponse } from "node:http";
import path from "node:path";
import type { Plugin } from "vite";
import { listRuns, resolveRunFile } from "./runs.ts";

export type Next = (err?: unknown) => void;
export type Middleware = (req: IncomingMessage, res: ServerResponse, next: Next) => void;

/** exportsRoot is where the engine's exports are read: UI_EXPORTS_DIR, else data/exports. */
export function exportsRoot(repoRoot: string, env: NodeJS.ProcessEnv = process.env): string {
  const dir = env.UI_EXPORTS_DIR;
  return dir ? path.resolve(repoRoot, dir) : path.join(repoRoot, "data", "exports");
}

/**
 * artifacts serves the engine's artifacts to the UI, read-only, in both `vite dev` and
 * `vite preview`. Vite's CORS and host-validation middleware run before it in both.
 */
export function artifacts(): Plugin {
  let api: Middleware = (_req, _res, next) => next();
  return {
    name: "whatever:artifacts",
    configResolved(config) {
      api = apiMiddleware(exportsRoot(path.resolve(config.root, "..")));
    },
    configureServer(server) {
      server.middlewares.use((req, res, next) => api(req, res, next));
    },
    configurePreviewServer(server) {
      server.middlewares.use((req, res, next) => api(req, res, next));
    },
  };
}

/**
 * apiMiddleware answers `/api/`: `GET /api/runs` lists the runs under root, `GET /api/runs/<file>`
 * streams a rows file or manifest. HEAD as GET without a body; other methods 405; other `/api/`
 * paths, and refused or missing files, 404. Any other path goes to next.
 */
export function apiMiddleware(root: string): Middleware {
  return (req, res, next) => {
    const raw = (req.url ?? "").split("?")[0] ?? "";
    if (raw !== "/api" && !raw.startsWith("/api/")) return next();

    let route: () => Promise<void>;
    if (raw === "/api/runs") {
      route = () => sendRuns(req, res, root);
    } else {
      const m = /^\/api\/runs\/([^/]+)$/.exec(raw);
      if (!m?.[1]) return notFound(res);
      const encoded = m[1];
      route = () => sendFile(req, res, root, encoded);
    }

    if (req.method !== "GET" && req.method !== "HEAD") {
      res.writeHead(405, { Allow: "GET, HEAD" }).end();
      return;
    }
    route().catch((err: unknown) => {
      if (res.headersSent) res.destroy();
      else res.writeHead(500, { "Content-Type": "text/plain" }).end(String(err));
    });
  };
}

async function sendRuns(req: IncomingMessage, res: ServerResponse, root: string) {
  const body = JSON.stringify(await listRuns(root));
  res.writeHead(200, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(body),
    "Cache-Control": "no-store",
  });
  res.end(req.method === "HEAD" ? undefined : body);
}

async function sendFile(req: IncomingMessage, res: ServerResponse, root: string, encoded: string) {
  let name: string;
  try {
    name = decodeURIComponent(encoded);
  } catch {
    return notFound(res);
  }
  const file = await resolveRunFile(root, name);
  if (!file) return notFound(res);

  const { size } = await stat(file);
  res.writeHead(200, {
    "Content-Type": name.endsWith(".jsonl") ? "application/x-ndjson" : "application/json",
    "Content-Length": size,
    "Cache-Control": "no-store",
  });
  if (req.method === "HEAD") {
    res.end();
    return;
  }
  createReadStream(file)
    .on("error", () => res.destroy())
    .pipe(res);
}

function notFound(res: ServerResponse) {
  res.writeHead(404, { "Content-Type": "text/plain" }).end("not found");
}
