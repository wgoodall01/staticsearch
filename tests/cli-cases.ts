// CLI behavior: usage errors, input validation, and alternative codecs. Run by
// the Bun and Node runners (the CLI isn't a browser thing).

import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Index } from "@staticsearch/web";
import { parquetWriteBuffer } from "hyparquet-writer";
import { type Case, eq, ok } from "./cases.ts";
import { BUILD_ARGS } from "./fixture.ts";
import { fsGetChunk } from "./local.ts";

const root = path.join(path.dirname(fileURLToPath(import.meta.url)), "..");
const CLI = path.join(root, "packages", "cli", "dist", "cli.js");
const DATA = path.join(root, "tests", ".fixture", "data");

interface Run {
  code: number;
  stdout: string;
  stderr: string;
}

function cli(...args: string[]): Promise<Run> {
  return new Promise((resolve) =>
    execFile(process.execPath, [CLI, ...args], { timeout: 60_000 }, (err, stdout, stderr) =>
      resolve({ code: err ? ((err as { code?: number }).code ?? 1) : 0, stdout, stderr }),
    ),
  );
}

async function withTmp<T>(f: (dir: string) => Promise<T>): Promise<T> {
  const dir = await mkdtemp(path.join(os.tmpdir(), "staticsearch-test-"));
  try {
    return await f(dir);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

function expectFailure(r: Run, code: number, pattern: RegExp, what: string): void {
  eq(r.code, code, `${what}: exit code (stderr: ${r.stderr.trim()})`);
  ok(pattern.test(r.stderr), `${what}: message ${JSON.stringify(r.stderr.trim())} should match ${pattern}`);
}

export const cliCases: Case[] = [
  {
    name: "cli: --help and --version",
    async run() {
      const help = await cli("--help");
      eq(help.code, 0, "--help exit code");
      ok(help.stdout.includes("Usage:") && help.stdout.includes("--row-group-size"), "--help text");
      const { version } = JSON.parse(await readFile(path.join(root, "packages/cli/package.json"), "utf8"));
      eq((await cli("--version")).stdout.trim(), version, "--version");
    },
  },
  {
    name: "cli: usage errors exit 2",
    async run() {
      expectFailure(await cli(), 2, /no input files/, "no inputs");
      expectFailure(
        await cli(path.join(DATA, "*.parquet"), "--text", "name"),
        2,
        /--out is required/,
        "no --out",
      );
      expectFailure(await cli(path.join(DATA, "*.parquet"), "-o", "x"), 2, /--text is required/, "no --text");
      expectFailure(await cli("--bogus"), 2, /bogus/, "unknown option");
      expectFailure(
        await cli("a.parquet", "-o", "x", "-t", "n", "--codec", "lz4"),
        2,
        /--codec/,
        "bad codec",
      );
      expectFailure(
        await cli("a.parquet", "-o", "x", "-t", "n", "--page-size", "0"),
        2,
        /positive integer/,
        "bad size",
      );
      for (const [flag, value, why] of [
        ["--store", "sqlite", /--store must be parquet, granules/],
        ["--granule-layout", "diagonal", /--granule-layout must be rows, columns/],
        ["--blob-codec", "brotli", /--blob-codec must be deflate-raw, zstd/],
        ["--zstd-level", "23", /--zstd-level must be an integer from 1 to 22/],
        ["--sketch-values", "65", /--sketch-values must be an integer from 0 to 64/],
        ["--granule-size", "0", /--granule-size must be a positive integer/],
      ] as const) {
        expectFailure(await cli("a.parquet", "-o", "x", "-t", "n", flag, value), 2, why, `bad ${flag}`);
      }
    },
  },
  {
    name: "cli: input and column errors exit 1",
    async run() {
      await withTmp(async (out) => {
        const data = path.join(DATA, "*.parquet");
        expectFailure(
          await cli(path.join(out, "*.parquet"), "-o", out, "-t", "name"),
          1,
          /no files match/,
          "empty glob",
        );
        expectFailure(
          await cli(data, "-o", out, "-t", "nope"),
          1,
          /text column "nope" is not in the input/,
          "missing text column",
        );
        expectFailure(
          await cli(data, "-o", out, "-t", "id"),
          1,
          /must be a string column/,
          "non-string text column",
        );
        expectFailure(
          await cli(data, "-o", out, "-t", "name", "-e", "zip"),
          1,
          /eager column "zip"/,
          "missing eager column",
        );
        expectFailure(
          await cli(data, "-o", out, "-t", "name", "-e", "city", "-l", "city"),
          1,
          /both eager and lazy/,
          "eager and lazy overlap",
        );
        const other = path.join(out, "other.parquet");
        const buf = parquetWriteBuffer({ columnData: [{ name: "name", data: ["x"], type: "STRING" }] });
        await writeFile(other, new Uint8Array(buf));
        expectFailure(
          await cli(data, other, "-o", out, "-t", "name"),
          1,
          /schema differs/,
          "schema mismatch",
        );
        const junk = path.join(out, "junk.parquet");
        await writeFile(junk, "not parquet");
        expectFailure(
          await cli(junk, "-o", out, "-t", "name"),
          1,
          /not a readable Parquet file/,
          "not Parquet",
        );
      });
    },
  },
  {
    name: "cli: snappy and uncompressed indexes return the same results",
    async run() {
      const reference = new Index({ getChunk: fsGetChunk });
      const queries = ["red cross", "zen", "st jude", "日本語"];
      const want = await Promise.all(queries.map((query) => reference.query({ query, limit: 30 }).complete));
      await reference.clear();
      for (const codec of ["snappy", "uncompressed"]) {
        await withTmp(async (out) => {
          const r = await cli(path.join(DATA, "*.parquet"), "-o", out, "--codec", codec, "-q", ...BUILD_ARGS);
          eq(r.code, 0, `${codec} build (stderr: ${r.stderr})`);
          const index = new Index({ getChunk: (req) => fsGetChunk(req, out) });
          for (const [i, query] of queries.entries()) {
            eq(await index.query({ query, limit: 30 }).complete, want[i], `${codec}: results for ${query}`);
          }
          await index.clear();
        });
      }
    },
  },
];
