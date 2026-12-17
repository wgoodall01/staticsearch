// Write the fixture as Parquet files and build its index with the CLI.
// Run with `bun tests/setup.ts` (or `node tests/setup.ts`); needs `bun run build` first.
//
//   tests/.fixture/data/part-N.parquet   the 10,000 records, in FILES parts
//   tests/.fixture/index/                the index built from them

import { spawnSync } from "node:child_process";
import { mkdir, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parquetWriteBuffer } from "hyparquet-writer";
import { BUILD_ARGS, FILES, generate } from "./fixture.ts";

const root = path.dirname(fileURLToPath(import.meta.url));
export const FIXTURE_DIR = path.join(root, ".fixture");
export const INDEX_DIR = path.join(FIXTURE_DIR, "index");

const records = generate();
const dataDir = path.join(FIXTURE_DIR, "data");
await rm(FIXTURE_DIR, { recursive: true, force: true });
await mkdir(dataDir, { recursive: true });

const per = Math.ceil(records.length / FILES);
for (let f = 0; f < FILES; f++) {
  const part = records.slice(f * per, (f + 1) * per);
  const buf = parquetWriteBuffer({
    columnData: [
      { name: "id", data: Int32Array.from(part, (r) => r.id), type: "INT32", nullable: false },
      { name: "name", data: part.map((r) => r.name), type: "STRING", nullable: true },
      { name: "city", data: part.map((r) => r.city), type: "STRING", nullable: false },
      { name: "state", data: part.map((r) => r.state), type: "STRING", nullable: false },
      { name: "revenue", data: BigInt64Array.from(part, (r) => r.revenue), type: "INT64", nullable: false },
      { name: "score", data: Float64Array.from(part, (r) => r.score), type: "DOUBLE", nullable: false },
      { name: "active", data: part.map((r) => r.active), type: "BOOLEAN", nullable: false },
      { name: "founded", data: part.map((r) => r.founded), type: "TIMESTAMP", nullable: false },
      { name: "secret", data: part.map((r) => r.secret), type: "STRING", nullable: false },
    ],
    rowGroupSize: 1000,
  });
  await writeFile(path.join(dataDir, `part-${f}.parquet`), new Uint8Array(buf));
}

const cli = path.join(root, "..", "packages", "cli", "dist", "cli.js");
const res = spawnSync(
  process.execPath,
  [cli, path.join(dataDir, "*.parquet"), "--out", INDEX_DIR, "--quiet", ...BUILD_ARGS],
  { stdio: "inherit" },
);
if (res.status !== 0) {
  console.error(`staticsearch CLI failed (exit ${res.status})`);
  process.exit(1);
}
console.log(
  `fixture: ${records.length} records in ${FILES} files → ${path.relative(process.cwd(), INDEX_DIR)}/`,
);
