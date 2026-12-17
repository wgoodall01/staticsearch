// The shared cases in a browser page. The runner (run.ts) serves this bundle
// with the built @staticsearch/web via an import map, and reads window.staticsearchResults.

import type { GetChunk } from "@staticsearch/web";
import { cases, type Env } from "../cases.ts";

interface Outcome {
  name: string;
  ok: boolean;
  ms: number;
  error?: string;
}

const origin = location.origin;
const getChunk: GetChunk = async ({ subpath, range }) => {
  const headers: Record<string, string> = {};
  if (range.lo !== undefined || range.hi !== undefined) {
    headers["Range"] = `bytes=${range.lo ?? 0}-${range.hi === undefined ? "" : range.hi - 1}`;
  }
  const res = await fetch(`${origin}/index/${subpath}`, { headers });
  if (!res.ok) throw new Error(`HTTP ${res.status}`);
  return new Uint8Array(await res.arrayBuffer());
};

const env: Env = {
  indexUrl: `${origin}/index/`,
  variantsUrl: `${origin}/variants/`,
  noRangeUrl: `${origin}/norange/`,
  getChunk,
};
const results: Outcome[] = [];
for (const c of cases) {
  const t0 = performance.now();
  console.log(`running: ${c.name}`);
  try {
    await c.run(env);
    results.push({ name: c.name, ok: true, ms: performance.now() - t0 });
  } catch (e) {
    const error = e instanceof Error ? `${e.name}: ${e.message}\n${e.stack ?? ""}` : String(e);
    results.push({ name: c.name, ok: false, ms: performance.now() - t0, error });
  }
}
(window as unknown as { staticsearchResults: Outcome[] }).staticsearchResults = results;
