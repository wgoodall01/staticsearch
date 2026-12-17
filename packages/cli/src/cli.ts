#!/usr/bin/env node
// staticsearch: build a search index from Parquet files.

import { parseArgs } from "node:util";
import { buildIndex, type Codec, DEFAULTS } from "./build.ts";

declare const STATICSEARCH_VERSION: string;
const version = typeof STATICSEARCH_VERSION === "string" ? STATICSEARCH_VERSION : "dev";

const HELP = `staticsearch ${version}: build a static search index from Parquet files

Usage:
  staticsearch <input>... --out <dir> --text <column> [options]

  <input>  Parquet files or glob patterns (quote globs: "data/*.parquet").
           Every file must have the same schema.

Required:
  -o, --out <dir>            Directory to write the index into (created if
                             missing). It's the index's URL prefix once deployed.
  -t, --text <column>        String column to search.

Columns:
  -e, --eager <cols>         Comma-separated columns returned with the first
                             results, along with the text column. Default: none.
  -l, --lazy <cols>          Comma-separated columns loaded after the first
                             results. Default: every other column.
  -x, --exclude <cols>       Comma-separated columns to leave out of the index.

Layout:
      --row-group-size <n>   Rows per docs.parquet row group (default ${DEFAULTS.rowGroupSize}).
      --page-size <bytes>    Target docs.parquet page size, uncompressed
                             (default ${DEFAULTS.pageSize}).
      --codec <codec>        zstd | snappy | uncompressed (default ${DEFAULTS.codec}).
      --sketch-values <n>    Hashes per posting-list sketch (default ${DEFAULTS.sketchValues}).

Other:
  -q, --quiet                Print nothing but errors.
  -h, --help                 Show this help.
  -v, --version              Show the version.
`;

function list(v: string | undefined): string[] | undefined {
  return v === undefined
    ? undefined
    : v
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
}

function int(name: string, v: string | undefined): number | undefined {
  if (v === undefined) return undefined;
  const n = Number(v);
  if (!Number.isInteger(n) || n <= 0)
    throw new UsageError(`--${name} must be a positive integer (got ${JSON.stringify(v)})`);
  return n;
}

class UsageError extends Error {}

function fmtBytes(n: number): string {
  if (n < 1024) return `${n} B`;
  if (n < 1024 ** 2) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 ** 2).toFixed(1)} MB`;
}

async function main(argv: string[]): Promise<number> {
  let parsed: ReturnType<typeof parse>;
  try {
    parsed = parse(argv);
  } catch (e) {
    console.error(
      `staticsearch: ${e instanceof Error ? e.message : String(e)}\nRun staticsearch --help for usage.`,
    );
    return 2;
  }
  const { values: v, positionals } = parsed;
  if (v.help) {
    process.stdout.write(HELP);
    return 0;
  }
  if (v.version) {
    console.log(version);
    return 0;
  }
  try {
    if (!positionals.length) throw new UsageError("no input files given");
    if (!v.out) throw new UsageError("--out is required");
    if (!v.text) throw new UsageError("--text is required");
    const codec = v.codec as Codec | undefined;
    if (codec !== undefined && !["zstd", "snappy", "uncompressed"].includes(codec)) {
      throw new UsageError(`--codec must be zstd, snappy or uncompressed (got ${JSON.stringify(codec)})`);
    }
    const log = v.quiet ? undefined : (m: string) => console.error(m);
    const opts = {
      inputs: positionals,
      out: v.out,
      text: v.text,
      ...(v.eager !== undefined && { eager: list(v.eager)! }),
      ...(v.lazy !== undefined && { lazy: list(v.lazy)! }),
      ...(v.exclude !== undefined && { exclude: list(v.exclude)! }),
      ...(v["row-group-size"] !== undefined && { rowGroupSize: int("row-group-size", v["row-group-size"])! }),
      ...(v["page-size"] !== undefined && { pageSize: int("page-size", v["page-size"])! }),
      ...(v["sketch-values"] !== undefined && { sketchValues: int("sketch-values", v["sketch-values"])! }),
      ...(codec !== undefined && { codec }),
      ...(log && { log }),
    };
    const m = await buildIndex(opts);
    if (log) {
      for (const [name, size] of Object.entries(m.files)) log(`  ${name.padEnd(22)} ${fmtBytes(size)}`);
      log(`wrote ${v.out}/ (${m.docs.toLocaleString()} documents) in ${m.build.seconds}s`);
    }
    return 0;
  } catch (e) {
    const usage = e instanceof UsageError;
    console.error(
      `staticsearch: ${e instanceof Error ? e.message : String(e)}${usage ? "\nRun staticsearch --help for usage." : ""}`,
    );
    return usage ? 2 : 1;
  }
}

function parse(argv: string[]) {
  return parseArgs({
    args: argv,
    allowPositionals: true,
    strict: true,
    options: {
      out: { type: "string", short: "o" },
      text: { type: "string", short: "t" },
      eager: { type: "string", short: "e" },
      lazy: { type: "string", short: "l" },
      exclude: { type: "string", short: "x" },
      "row-group-size": { type: "string" },
      "page-size": { type: "string" },
      codec: { type: "string" },
      "sketch-values": { type: "string" },
      quiet: { type: "boolean", short: "q" },
      help: { type: "boolean", short: "h" },
      version: { type: "boolean", short: "v" },
    },
  });
}

process.exitCode = await main(process.argv.slice(2));
