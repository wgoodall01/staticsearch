// Check the benchmark's time model against real Chrome on a throttled network.
//
//   bun bench/chrome.ts [variant...] [--queries N]
//
// Serves bench/.indexes over local HTTP/1.1 (with Range), opens Chrome through
// Playwright with DevTools' "Slow 4G" network emulation, and
// times cold queries in the page: a new Index each, from query() to the first
// results and to complete results. Prints them next to what bench/report.ts's
// model predicts for the same queries from bench/.results (same requests,
// rounds and bytes), on HTTP/1.1 with this server's response headers.

import { open, readFile, stat } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { chromium } from "playwright";
import { QUERIES } from "./queries.ts";
import type { Cost, VariantRun } from "./run.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.join(here, "..");

/** DevTools' "Slow 4G" preset (formerly "Fast 3G"). */
const SLOW_4G = {
  offline: false,
  latency: 150 * 3.75,
  downloadThroughput: ((1.6 * 1000 * 1000) / 8) * 0.9,
  uploadThroughput: ((750 * 1000) / 8) * 0.9,
};
/** Chrome's HTTP/1.1 connections per host. */
const CONNECTIONS = 6;

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: { queries: { type: "string" } },
});
const variants = positionals.length
  ? positionals
  : ["baseline", "granules-rows-128-dict", "granules-columns-128-dict"];
const n = Number(values.queries ?? 8);
// An even spread over the query groups.
const queries = Array.from({ length: n }, (_, i) => QUERIES[Math.floor((i * QUERIES.length) / n)]!.query);

const html = `<!doctype html><meta charset="utf-8"><script type="module">
import { Index } from "/web/index.js";
window.run = async (base, query) => {
  const index = new Index({ baseUrl: base });
  await index.info();
  const t0 = performance.now();
  const rs = index.query({ query, limit: 20 });
  const eager = await rs.eager;
  const t1 = performance.now();
  const complete = await rs.complete;
  const t2 = performance.now();
  await index.clear();
  return { eager: t1 - t0, complete: t2 - t0, results: complete.length, first: eager[0]?.text ?? null };
};
window.ready = true;
</script>`;

/** Serves the page, packages/web/dist at /web/ and bench/.indexes at /indexes/, reading only the range asked for. */
function serve(): Promise<{ url: string; close(): Promise<void> }> {
  const mounts: Record<string, string> = {
    web: path.join(root, "packages/web/dist"),
    indexes: path.join(here, ".indexes"),
  };
  const server = createServer(async (req, res) => {
    const pathname = decodeURIComponent(new URL(req.url ?? "/", "http://x").pathname);
    if (pathname === "/") return void res.writeHead(200, { "content-type": "text/html" }).end(html);
    const [, mount = "", ...rest] = pathname.split("/");
    const dir = mounts[mount];
    const file = dir && path.resolve(dir, rest.join("/"));
    const st = file?.startsWith(path.resolve(dir!)) ? await stat(file).catch(() => null) : null;
    if (!file || !st?.isFile()) return void res.writeHead(404).end();
    const headers: Record<string, string | number> = {
      "content-type": file.endsWith(".js") ? "text/javascript" : "application/octet-stream",
      "access-control-allow-origin": "*",
      "accept-ranges": "bytes",
    };
    const m = /^bytes=(\d*)-(\d*)$/.exec(req.headers.range ?? "");
    if (!m) return void res.writeHead(200, headers).end(await readFile(file));
    const lo = m[1] ? Number(m[1]) : st.size - Number(m[2]);
    const hi = m[1] && m[2] ? Math.min(Number(m[2]), st.size - 1) : st.size - 1;
    const body = Buffer.alloc(hi - lo + 1);
    const fh = await open(file);
    await fh.read(body, 0, body.length, lo).finally(() => fh.close());
    headers["content-range"] = `bytes ${lo}-${hi}/${st.size}`;
    res.writeHead(206, headers).end(body);
  });
  return new Promise((resolve) =>
    server.listen(0, "127.0.0.1", () =>
      resolve({
        url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
        close: () => new Promise<void>((r) => server.close(() => r())),
      }),
    ),
  );
}

const server = await serve();
const browser = await chromium.launch({ channel: process.env["PW_CHANNEL"] ?? "chrome" });
try {
  const page = await browser.newPage();
  await page.goto(`${server.url}/`);
  await page.waitForFunction(() => (window as unknown as { ready?: boolean }).ready === true);
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Network.enable");
  // Response header bytes this server sends with a 206, for the model.
  const probe = await fetch(`${server.url}/indexes/${variants[0]}/index.json`, {
    headers: { range: "bytes=0-9" },
  });
  const headerBytes =
    [...probe.headers].reduce((s, [k, v]) => s + k.length + v.length + 4, 0) +
    "HTTP/1.1 206 Partial Content\r\n\r\n".length;
  await probe.arrayBuffer();
  await cdp.send("Network.emulateNetworkConditions", SLOW_4G);

  const model = (c: Cost) =>
    c.rounds.reduce(
      (t, r) =>
        t +
        Math.ceil(r.requests / CONNECTIONS) * SLOW_4G.latency +
        ((r.bytes + r.requests * headerBytes) / SLOW_4G.downloadThroughput) * 1000,
      0,
    );

  console.log(
    `Chrome ${browser.version()}, Slow 4G (${SLOW_4G.latency} ms, ${((SLOW_4G.downloadThroughput * 8) / 1e6).toFixed(2)} Mbit/s), HTTP/1.1; ` +
      `${headerBytes} B response headers per request\n`,
  );
  console.log(
    "| Variant | Query | rt | req | KB | First results: measured / model | Complete: measured / model |",
  );
  console.log("|---|---|--:|--:|--:|--:|--:|");
  for (const v of variants) {
    const run = JSON.parse(await readFile(path.join(here, ".results", `${v}.json`), "utf8")) as VariantRun;
    let sum = { me: 0, pe: 0, mc: 0, pc: 0 };
    for (const query of queries) {
      const q = run.queries.find((x) => x.query === query)!;
      const r = (await page.evaluate(([base, qq]) => (window as unknown as { run: Function }).run(base, qq), [
        `/indexes/${v}/`,
        query,
      ] as const)) as { eager: number; complete: number; results: number };
      if (r.results !== q.results)
        throw new Error(`${v} ${query}: ${r.results} results in Chrome, ${q.results} in the benchmark`);
      const pe = model(q.eager);
      const pc = model(q.complete);
      sum = { me: sum.me + r.eager, pe: sum.pe + pe, mc: sum.mc + r.complete, pc: sum.pc + pc };
      console.log(
        `| \`${v}\` | ${query} | ${q.complete.rounds.length} | ${q.complete.requests} | ${(q.complete.bytes / 1024).toFixed(0)} | ` +
          `${r.eager.toFixed(0)} / ${pe.toFixed(0)} ms | ${r.complete.toFixed(0)} / ${pc.toFixed(0)} ms |`,
      );
    }
    console.log(
      `| \`${v}\` | **mean** | | | | **${(sum.me / n).toFixed(0)} / ${(sum.pe / n).toFixed(0)} ms** | ` +
        `**${(sum.mc / n).toFixed(0)} / ${(sum.pc / n).toFixed(0)} ms** |`,
    );
  }
} finally {
  await browser.close();
  await server.close();
}
