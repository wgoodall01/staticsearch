// Run the shared cases in headless Chromium (Playwright). Serves the built
// @staticsearch/web from packages/web/dist through an import map, so the test
// exercises exactly what ships, worker URL resolution included.
//
//   bun tests/browser/run.ts      (PW_CHANNEL=chrome to use an installed Chrome)

import path from "node:path";
import { chromium } from "playwright";
import { startServer } from "../server.ts";

const root = path.resolve(import.meta.dir, "../..");
const build = await Bun.build({
  entrypoints: [path.join(import.meta.dir, "entry.ts")],
  target: "browser",
  format: "esm",
  external: ["@staticsearch/web", "@staticsearch/web/format"],
  sourcemap: "inline",
});
if (!build.success) {
  for (const log of build.logs) console.error(log);
  process.exit(1);
}
const bundle = await build.outputs[0]!.text();

const html = `<!doctype html>
<meta charset="utf-8">
<title>staticsearch tests</title>
<script type="importmap">
{ "imports": { "@staticsearch/web": "/web/index.js", "@staticsearch/web/format": "/web/format.js" } }
</script>
<script type="module" src="/tests.js"></script>`;

const server = await startServer(
  {
    index: path.join(root, "tests/.fixture/index"),
    variants: path.join(root, "tests/.fixture/variants"),
    web: path.join(root, "packages/web/dist"),
  },
  { "/": html, "/tests.js": bundle },
);
const channel = process.env["PW_CHANNEL"];
const browser = await chromium.launch(channel ? { channel } : {});
let failed = 0;
try {
  const page = await browser.newPage();
  const errors: string[] = [];
  page.on("pageerror", (e) => errors.push(e.message));
  page.on("console", (m) => {
    if (m.type() === "error") errors.push(m.text());
    if (process.env["VERBOSE"]) console.log(`[page] ${m.text()}`);
  });
  page.on("pageerror", (e) => console.log(`[pageerror] ${e.message}`));
  if (process.env["VERBOSE"]) {
    page.on("response", (r) => console.log(`[${r.status()}] ${r.url()}`));
    page.on("console", (m) => console.log(`[console] ${JSON.stringify(m.location())}`));
  }
  await page.goto(`${server.url}/`);
  const handle = await page.waitForFunction(
    () => (window as unknown as { staticsearchResults?: unknown }).staticsearchResults,
    null,
    {
      timeout: Number(process.env["TEST_TIMEOUT_MS"] ?? 120_000),
    },
  );
  const results = (await handle.jsonValue()) as { name: string; ok: boolean; ms: number; error?: string }[];
  for (const r of results) {
    console.log(`${r.ok ? "✓" : "✗"} ${r.name} (${Math.round(r.ms)}ms)`);
    if (!r.ok) {
      failed++;
      console.log(`  ${r.error?.split("\n").join("\n  ")}`);
    }
  }
  const pageErrors = errors.filter((e) => !/Failed to load resource/.test(e));
  if (pageErrors.length) console.log(`page errors:\n  ${pageErrors.join("\n  ")}`);
  console.log(`\n${results.length - failed} passed, ${failed} failed (chromium ${browser.version()})`);
} finally {
  await browser.close();
  await server.close();
}
process.exit(failed ? 1 : 0);
