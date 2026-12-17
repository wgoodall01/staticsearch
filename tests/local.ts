// Pieces the Bun and Node runners share: the fixture server and a getChunk over
// the local files.

import { open } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import type { GetChunk } from "@staticsearch/web";
import type { Env } from "./cases.ts";
import { startServer, type TestServer } from "./server.ts";

const root = path.dirname(fileURLToPath(import.meta.url));
export const INDEX_DIR = path.join(root, ".fixture", "index");
export const VARIANTS_DIR = path.join(root, ".fixture", "variants");

/** A getChunk over local files: the fixture index, or another directory. */
export const fsGetChunk = async ({ subpath, range }: Parameters<GetChunk>[0], dir = INDEX_DIR) => {
  const fh = await open(path.join(dir, subpath), "r");
  try {
    const lo = range.lo ?? 0;
    const hi = range.hi ?? (await fh.stat()).size;
    const buf = new Uint8Array(hi - lo);
    let o = 0;
    while (o < buf.length) {
      const { bytesRead } = await fh.read(buf, o, buf.length - o, lo + o);
      if (!bytesRead) break;
      o += bytesRead;
    }
    return buf.subarray(0, o);
  } finally {
    await fh.close();
  }
};

export async function localEnv(gc?: () => Promise<void>): Promise<{ env: Env; server: TestServer }> {
  const server = await startServer({ index: INDEX_DIR, variants: VARIANTS_DIR });
  const env: Env = {
    indexUrl: `${server.url}/index/`,
    variantsUrl: `${server.url}/variants/`,
    noRangeUrl: `${server.url}/norange/`,
    getChunk: fsGetChunk,
    ...(gc && { gc }),
  };
  return { env, server };
}
