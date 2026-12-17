// Build @staticsearch/cli: one self-contained Node/Bun script (dependencies
// bundled), plus the programmatic API and its type declarations.
import { chmod, readFile, rm } from "node:fs/promises";
import { $ } from "bun";

const dir = import.meta.dir;
const { version } = JSON.parse(await readFile(`${dir}/package.json`, "utf8")) as { version: string };
await rm(`${dir}/dist`, { recursive: true, force: true });

const result = await Bun.build({
  entrypoints: [`${dir}/src/cli.ts`, `${dir}/src/index.ts`],
  outdir: `${dir}/dist`,
  target: "node",
  format: "esm",
  sourcemap: "linked",
  define: { STATICSEARCH_VERSION: JSON.stringify(version) },
});
if (!result.success) {
  for (const log of result.logs) console.error(log);
  process.exit(1);
}
await chmod(`${dir}/dist/cli.js`, 0o755);
await $`bunx tsc -p ${dir}/tsconfig.build.json`;
console.log(result.outputs.map((o) => o.path.slice(dir.length + 1)).join("\n"));
