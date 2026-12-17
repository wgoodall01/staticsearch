// Build @staticsearch/web: bundle the entry points with `bun build`, then emit
// type declarations with tsc.
import { rm } from "node:fs/promises";
import { $ } from "bun";

const dir = import.meta.dir;
await rm(`${dir}/dist`, { recursive: true, force: true });

const result = await Bun.build({
  entrypoints: [`${dir}/src/index.ts`, `${dir}/src/worker.ts`, `${dir}/src/format.ts`],
  outdir: `${dir}/dist`,
  target: "browser",
  format: "esm",
  sourcemap: "linked",
  minify: { syntax: true, whitespace: false, identifiers: false },
});
if (!result.success) {
  for (const log of result.logs) console.error(log);
  process.exit(1);
}
await $`bunx tsc -p ${dir}/tsconfig.build.json`;

for (const out of result.outputs) {
  if (!out.path.endsWith(".js")) continue;
  const bytes = await out.arrayBuffer();
  const gz = Bun.gzipSync(new Uint8Array(bytes)).byteLength;
  console.log(
    `${out.path.slice(dir.length + 1).padEnd(20)} ${(bytes.byteLength / 1024).toFixed(1)} KB (${(gz / 1024).toFixed(1)} KB gzip)`,
  );
}
