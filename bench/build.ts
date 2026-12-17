// Build the benchmark's index variants from the EO BMF Parquet file.
//
//   bun bench/build.ts <eob.parquet> [variant...] [--force] [--jobs N]
//
// Writes bench/.indexes/<variant>/ and bench/.indexes/<variant>.build.json
// (build time, peak memory). Existing builds are kept unless --force.

import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { BASE_ARGS, VARIANTS } from "./variants.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
export const INDEXES = path.join(here, ".indexes");
const CLI = path.join(here, "..", "packages", "cli", "dist", "cli.js");

const { values, positionals } = parseArgs({
  allowPositionals: true,
  options: { force: { type: "boolean" }, jobs: { type: "string" } },
});
const [input, ...names] = positionals;
if (!input) {
  console.error("usage: bun bench/build.ts <eob.parquet> [variant...] [--force] [--jobs N]");
  process.exit(2);
}
const todo = names.length ? VARIANTS.filter((v) => names.includes(v.name)) : VARIANTS;
const jobs = Number(values.jobs ?? 4);
await mkdir(INDEXES, { recursive: true });

/** Run the CLI under /usr/bin/time to get its peak memory. */
function build(name: string, args: string[]): Promise<{ seconds: number; peakMB: number | null }> {
  const out = path.join(INDEXES, name);
  const t0 = performance.now();
  return new Promise((resolve, reject) => {
    const p = spawn(
      "/usr/bin/time",
      ["-l", "node", CLI, input!, "--out", out, "--quiet", ...BASE_ARGS, ...args],
      { stdio: ["ignore", "inherit", "pipe"] },
    );
    let err = "";
    p.stderr.on("data", (d: Buffer) => (err += d.toString()));
    p.on("close", (code) => {
      if (code !== 0) return reject(new Error(`${name}: exit ${code}\n${err}`));
      const rss = /(\d+)\s+maximum resident set size/.exec(err);
      resolve({
        seconds: (performance.now() - t0) / 1000,
        peakMB: rss ? Math.round(Number(rss[1]) / 2 ** 20) : null,
      });
    });
  });
}

const queue = todo.filter((v) => values.force || !existsSync(path.join(INDEXES, v.name, "index.json")));
for (const v of todo) if (!queue.includes(v)) console.log(`${v.name}: built already`);
await Promise.all(
  Array.from({ length: jobs }, async () => {
    for (let v = queue.shift(); v; v = queue.shift()) {
      await rm(path.join(INDEXES, v.name), { recursive: true, force: true });
      console.log(`${v.name}: building (${v.args.join(" ") || "defaults"})`);
      const stats = await build(v.name, v.args);
      const manifest = JSON.parse(await readFile(path.join(INDEXES, v.name, "index.json"), "utf8")) as {
        files: Record<string, number>;
      };
      const total = Object.values(manifest.files).reduce((a, b) => a + b, 0);
      await writeFile(
        path.join(INDEXES, `${v.name}.build.json`),
        `${JSON.stringify({ ...stats, bytes: total, files: manifest.files }, null, 2)}\n`,
      );
      console.log(
        `${v.name}: ${(total / 1e6).toFixed(1)} MB in ${stats.seconds.toFixed(0)}s, peak ${stats.peakMB} MB`,
      );
    }
  }),
);
