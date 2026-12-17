// A static file server for the tests, with HTTP Range support (node:http, so it
// runs under both Node and Bun).
//
//   /<mount>/<path>     files from the mounted directory, Range honored
//   /norange/<path>     the index files, Range ignored (always 200 + whole file)

import { readFile, stat } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";

const TYPES: Record<string, string> = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".map": "application/json",
  ".json": "application/json",
};

export interface TestServer {
  url: string;
  /** Requests served so far. */
  requests: number;
  close(): Promise<void>;
}

export async function startServer(
  mounts: Record<string, string>,
  extra: Record<string, string> = {},
): Promise<TestServer> {
  const state = { requests: 0 };
  const server: Server = createServer(async (req, res) => {
    state.requests++;
    try {
      const url = new URL(req.url ?? "/", "http://x");
      const pathname = decodeURIComponent(url.pathname);
      if (pathname in extra) {
        res.writeHead(200, { "content-type": TYPES[path.extname(pathname) || ".html"] ?? "text/plain" });
        res.end(extra[pathname]);
        return;
      }
      const [, mount = "", ...rest] = pathname.split("/");
      const noRange = mount === "norange";
      const dir = noRange ? mounts["index"] : mounts[mount];
      const file = dir && path.resolve(dir, rest.join("/"));
      if (!dir || !file?.startsWith(path.resolve(dir)) || !(await stat(file).catch(() => null))?.isFile()) {
        res.writeHead(404).end("not found");
        return;
      }
      const body = await readFile(file);
      const headers: Record<string, string> = {
        "content-type": TYPES[path.extname(file)] ?? "application/octet-stream",
        "access-control-allow-origin": "*",
        "accept-ranges": noRange ? "none" : "bytes",
      };
      const m = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range ?? "");
      if (!m || noRange) {
        res.writeHead(200, headers).end(body);
        return;
      }
      let lo = m[1] ? Number(m[1]) : body.length - Number(m[2]);
      let hi = m[1] && m[2] ? Number(m[2]) + 1 : body.length;
      lo = Math.max(0, lo);
      hi = Math.min(body.length, hi);
      if (lo >= hi) {
        res.writeHead(416, { "content-range": `bytes */${body.length}` }).end();
        return;
      }
      headers["content-range"] = `bytes ${lo}-${hi - 1}/${body.length}`;
      res.writeHead(206, headers).end(body.subarray(lo, hi));
    } catch (e) {
      res.writeHead(500).end(String(e));
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}`,
    get requests() {
      return state.requests;
    },
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections?.();
        server.close(() => resolve());
      }),
  };
}
