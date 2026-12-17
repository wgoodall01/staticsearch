// Summarize bench/.results/*.json (from run.ts) into bench/RESULTS.md.
//
//   bun bench/report.ts

import { existsSync } from "node:fs";
import { readdir, readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { QUERY_GROUPS, type QueryGroup } from "./queries.ts";
import type { Cost, QueryRun, VariantRun } from "./run.ts";
import { type Variant, VARIANTS } from "./variants.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const RESULTS = path.join(here, ".results");
const INDEXES = path.join(here, ".indexes");

// ------------------------------------------------------------------ network model

/**
 * Per-request overhead on HTTP/1.1: what Chrome sends for a cross-origin
 * `fetch` with a Range header, and what Cloudflare sends back for a cached
 * 206, uncompressed, plus TCP/IP and TLS record framing (one segment and one
 * record each way: 2 × (52 + 29) bytes).
 */
const H1_REQUEST = [
  "GET /orgs/docs.parquet HTTP/1.1",
  "Host: cdn.example.com",
  "Connection: keep-alive",
  'sec-ch-ua-platform: "macOS"',
  "Range: bytes=161581467-161581806",
  "User-Agent: Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36",
  'sec-ch-ua: "Google Chrome";v="143", "Chromium";v="143", "Not A(Brand";v="24"',
  "sec-ch-ua-mobile: ?0",
  "Accept: */*",
  "Origin: https://www.example.com",
  "Sec-Fetch-Site: cross-site",
  "Sec-Fetch-Mode: cors",
  "Sec-Fetch-Dest: empty",
  "Referer: https://www.example.com/",
  "Accept-Encoding: gzip, deflate, br, zstd",
  "Accept-Language: en-US,en;q=0.9",
];
const H1_RESPONSE = [
  "HTTP/1.1 206 Partial Content",
  "Date: Thu, 17 Dec 2026 06:00:00 GMT",
  "Content-Type: application/octet-stream",
  "Content-Length: 340",
  "Connection: keep-alive",
  "Content-Range: bytes 161581467-161581806/162101957",
  "Accept-Ranges: bytes",
  'ETag: "5d2f1c0e8b7a6f4e3d2c1b0a99887766"',
  "Last-Modified: Wed, 16 Dec 2026 20:00:00 GMT",
  "Cache-Control: public, max-age=31536000, immutable",
  "CF-Cache-Status: HIT",
  "Age: 3600",
  "Access-Control-Allow-Origin: *",
  "Vary: Accept-Encoding",
  "Server: cloudflare",
  "CF-RAY: 8f1a2b3c4d5e6f7a-SJC",
  'alt-svc: h3=":443"; ma=86400',
];
const headerBytes = (lines: string[]) => lines.reduce((n, l) => n + l.length + 2, 2);
const FRAMING = 2 * (52 + 29);
const H1_OVERHEAD = headerBytes(H1_REQUEST) + headerBytes(H1_RESPONSE) + FRAMING;
/**
 * HTTP/2: HPACK leaves, after the first request on a connection, the changing
 * headers (:path ~25 B, range ~30 B; content-range ~40 B, content-length,
 * date, age, cf-ray ~70 B together; the rest ~1 B each as table indexes),
 * plus HEADERS and DATA frame headers (9 B each) and a share of TCP/TLS
 * framing on a multiplexed connection.
 */
const H2_OVERHEAD = 250;
/** Chrome's HTTP/1.1 connections per host: a round with more requests takes more round trips. */
const H1_CONNECTIONS = 6;

const PROFILES = [
  { name: "fast", rtt: 10, mbps: 200 },
  { name: "broadband", rtt: 30, mbps: 50 },
  { name: "4G", rtt: 60, mbps: 12 },
  { name: "slow", rtt: 150, mbps: 2 },
];
type Profile = (typeof PROFILES)[number];

/** Estimated ms for a phase: per round, its round trips plus its bytes (with headers) over the bandwidth. */
function ms(c: Cost, p: Profile, http: 1 | 2): number {
  let t = 0;
  for (const r of c.rounds) {
    const trips = http === 1 ? Math.ceil(r.requests / H1_CONNECTIONS) : 1;
    const wire = r.bytes + r.requests * (http === 1 ? H1_OVERHEAD : H2_OVERHEAD);
    t += trips * p.rtt + (wire * 8) / (p.mbps * 1000);
  }
  return t;
}

// ------------------------------------------------------------------ data

interface Build {
  seconds: number;
  peakMB: number | null;
  bytes: number;
  files: Record<string, number>;
}

interface Row {
  v: Variant;
  run: VariantRun;
  build: Build;
}

const rows: Row[] = [];
/** Runs of a variant with a modified client (run.ts --client). */
const clientRows: Row[] = [];
const resultFiles = existsSync(RESULTS) ? await readdir(RESULTS) : [];
for (const v of VARIANTS) {
  const b = path.join(INDEXES, `${v.name}.build.json`);
  if (!existsSync(b)) continue;
  const build = JSON.parse(await readFile(b, "utf8")) as Build;
  for (const f of resultFiles) {
    if (f !== `${v.name}.json` && !f.startsWith(`${v.name}@`)) continue;
    const run = JSON.parse(await readFile(path.join(RESULTS, f), "utf8")) as VariantRun;
    (run.client ? clientRows : rows).push({ v, run, build });
  }
}
const base = rows.find((r) => r.v.name === "baseline");
if (!base) throw new Error("no baseline results: run bench/run.ts baseline");

const kb = (n: number) => (n / 1024).toFixed(n < 10 * 1024 ? 1 : 0);
const mb = (n: number) => (n / 1e6).toFixed(1);
const mean = (xs: number[]) => xs.reduce((a, b) => a + b, 0) / xs.length;
const avg = (qs: QueryRun[], f: (q: QueryRun) => number) => mean(qs.map(f));
function pct(xs: number[], p: number): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!;
}
function delta(x: number, ref: number): string {
  if (!ref) return "";
  const d = (x / ref - 1) * 100;
  return Math.abs(d) < 0.5 ? "±0%" : `${d > 0 ? "+" : ""}${d.toFixed(0)}%`;
}

/** Queries whose results differ from the baseline's. */
function mismatches(run: VariantRun): string[] {
  const ref = new Map(base!.run.queries.map((q) => [q.query, q.docids.join(",")]));
  return run.queries.filter((q) => ref.get(q.query) !== q.docids.join(",")).map((q) => q.query);
}

/** A query's bytes by kind of data, from the library's own accounting. */
function kinds(q: QueryRun): Record<string, number> {
  const out: Record<string, number> = {};
  for (const [kind, n] of Object.entries(q.byKind)) {
    const k =
      kind === "postings"
        ? "posting lists"
        : kind === "sketches"
          ? "sketches"
          : kind === "docs:text" || kind === "docs:rows"
            ? "texts"
            : kind === "docs:offset index" || kind === "docs:index"
              ? "docs index"
              : "other columns";
    out[k] = (out[k] ?? 0) + n;
  }
  return out;
}

/** "bytes / requests / round trips" of a phase, averaged over queries. */
function triple(qs: QueryRun[], phase: "eager" | "complete"): string {
  return (
    `${kb(avg(qs, (q) => q[phase].bytes))} KB / ${avg(qs, (q) => q[phase].requests).toFixed(0)} / ` +
    `${avg(qs, (q) => q[phase].rounds.length).toFixed(1)}`
  );
}

// ------------------------------------------------------------------ report

const L: string[] = [];
const qs0 = base.run.queries;
L.push(
  "# Benchmark results",
  "",
  `Generated by \`bun bench/report.ts\` from ${rows.length} index variants of the IRS EO BMF ` +
    `(${qs0.length} queries; method in [README](README.md)). Each query runs cold: a new \`Index\`, nothing cached, ` +
    "`limit: 20`, every column loaded. Every variant returned the same top 20 as the baseline for every query " +
    "unless noted under *Result mismatches*.",
  "",
  "- **KB / req / rt**: mean bytes of content, requests, and round trips (waterfall depth) per query.",
  "- **Open** is paid once per page load before the first query: index.json, the postings directory, and the " +
    "docs store's metadata. Query columns exclude it.",
  "- **First results**: until texts and eager columns are ready. **Complete**: until every column is.",
  `- **Per-request overhead**: ${H1_OVERHEAD} B on HTTP/1.1 (Chrome's request headers for a cross-origin ranged ` +
    `\`fetch\` and Cloudflare's 206 response headers, uncompressed, plus TCP/TLS framing), about ${H2_OVERHEAD} B on ` +
    `HTTP/2 (HPACK-compressed headers). HTTP/1.1 also runs at most ${H1_CONNECTIONS} requests at once per host.`,
  "",
  "## All variants",
  "",
  "| Variant | Index | Build | Open: KB / req / rt | First results: KB / req / rt | Complete: KB / req / rt | Complete p90 KB | Complete on the wire, HTTP/1.1 / HTTP/2 |",
  "|---|--:|--:|--:|--:|--:|--:|--:|",
);
const wire = (qs: QueryRun[], o: number) => avg(qs, (q) => q.complete.bytes + q.complete.requests * o);
for (const { v, run, build } of rows) {
  const qs = run.queries;
  L.push(
    `| \`${v.name}\` | ${mb(build.bytes)} MB | ${build.seconds.toFixed(0)} s | ` +
      `${kb(run.open.bytes)} KB / ${run.open.requests} / ${run.open.rounds.length} | ${triple(qs, "eager")} | ` +
      `${triple(qs, "complete")} | ${kb(
        pct(
          qs.map((q) => q.complete.bytes),
          90,
        ),
      )} | ` +
      `${kb(wire(qs, H1_OVERHEAD))} / ${kb(wire(qs, H2_OVERHEAD))} KB |`,
  );
}
L.push(
  "",
  "Build times are from builds run four or five at a time on a 12-core Apple M2 Max: compare them loosely.",
);

const STUDIES = ["sketches", "docs store", "granule size", "dictionary", "codecs", "zstd level"] as const;
L.push("", "## By study, against the baseline", "");
L.push(
  "Time is the model's estimate of the mean time to complete results on HTTP/2 (see *Modeled time*). " +
    "Percentages are against the baseline.",
  "",
);
for (const study of STUDIES) {
  const rs = rows.filter((r) => r.v.study === study);
  if (!rs.length) continue;
  L.push(
    `### ${study[0]!.toUpperCase()}${study.slice(1)}`,
    "",
    "| Variant | | Index | Open | First results | Complete | Requests | Round trips | Time, broadband / 4G |",
    "|---|---|--:|--:|--:|--:|--:|--:|--:|",
  );
  const ref = {
    e: avg(qs0, (q) => q.eager.bytes),
    c: avg(qs0, (q) => q.complete.bytes),
    r: avg(qs0, (q) => q.complete.requests),
  };
  for (const { v, run, build } of [base, ...rs]) {
    const qs = run.queries;
    const e = avg(qs, (q) => q.eager.bytes);
    const c = avg(qs, (q) => q.complete.bytes);
    const r = avg(qs, (q) => q.complete.requests);
    const tag = (x: number, y: number) => (v === base.v ? "" : ` (${delta(x, y)})`);
    const t = (p: Profile) => avg(qs, (q) => ms(q.complete, p, 2)).toFixed(0);
    L.push(
      `| \`${v.name}\` | ${v.description} | ${mb(build.bytes)} MB${tag(build.bytes, base.build.bytes)} | ` +
        `${kb(run.open.bytes)} KB${tag(run.open.bytes, base.run.open.bytes)} | ${kb(e)} KB${tag(e, ref.e)} | ` +
        `${kb(c)} KB${tag(c, ref.c)} | ${r.toFixed(0)}${tag(r, ref.r)} | ` +
        `${avg(qs, (q) => q.complete.rounds.length).toFixed(1)} | ${t(PROFILES[1]!)} / ${t(PROFILES[2]!)} ms |`,
    );
  }
  L.push("");
}

L.push(
  "## Where the bytes go",
  "",
  "Mean KB per query until complete, by kind of data. *Texts*: what verifying candidates reads (a docs.parquet " +
    "`text` page, a text granule, or a rows granule, which also holds the other columns). *Other columns*: the " +
    "eager and lazy columns. *Docs index*: docs.parquet offset indexes or `docs.idx` chunks.",
  "",
  "| Variant | posting lists | sketches | texts | other columns | docs index |",
  "|---|--:|--:|--:|--:|--:|",
);
for (const { run } of [...rows, ...clientRows]) {
  const tot: Record<string, number> = {};
  for (const q of run.queries) for (const [k, n] of Object.entries(kinds(q))) tot[k] = (tot[k] ?? 0) + n;
  const col = (k: string) => kb((tot[k] ?? 0) / run.queries.length);
  L.push(
    `| \`${run.variant}\` | ${col("posting lists")} | ${col("sketches")} | ${col("texts")} | ` +
      `${col("other columns")} | ${col("docs index")} |`,
  );
}

if (clientRows.length) {
  L.push(
    "",
    "## Client settings",
    "",
    "The same indexes read by a modified client (`bun bench/run.ts --client <label>` after changing the engine).",
    "",
    "| Run | First results: KB / req / rt | Complete: KB / req / rt |",
    "|---|--:|--:|",
  );
  for (const { run } of [...rows.filter((r) => clientRows.some((c) => c.v === r.v)), ...clientRows]) {
    L.push(`| \`${run.variant}\` | ${triple(run.queries, "eager")} | ${triple(run.queries, "complete")} |`);
  }
}

L.push(
  "",
  "## Modeled time",
  "",
  "Mean estimated ms per query, from the measured rounds: each round costs its round trips (on HTTP/1.1, one per " +
    `${H1_CONNECTIONS} requests) plus its bytes and headers over the bandwidth. Assumes local processing takes no ` +
    "time, ignores TCP slow start, and excludes opening the index and connection setup. " +
    `Profiles: ${PROFILES.map((p) => `${p.name} ${p.rtt} ms RTT, ${p.mbps} Mbit/s`).join("; ")}.`,
  "",
  `| Variant | ${PROFILES.map((p) => `${p.name}: first / complete, HTTP/2`).join(" | ")} | ${PROFILES.map((p) => `${p.name}: complete, HTTP/1.1`).join(" | ")} |`,
  `|---|${PROFILES.map(() => "--:").join("|")}|${PROFILES.map(() => "--:").join("|")}|`,
);
for (const { v, run } of rows) {
  const qs = run.queries;
  const h2 = PROFILES.map(
    (p) =>
      `${avg(qs, (q) => ms(q.eager, p, 2)).toFixed(0)} / ${avg(qs, (q) => ms(q.complete, p, 2)).toFixed(0)}`,
  );
  const h1 = PROFILES.map((p) => avg(qs, (q) => ms(q.complete, p, 1)).toFixed(0));
  L.push(`| \`${v.name}\` | ${h2.join(" | ")} | ${h1.join(" | ")} |`);
}

L.push(
  "",
  "## By query group",
  "",
  "Mean KB / requests / round trips until complete, per group of queries.",
  "",
  `| Variant | ${Object.keys(QUERY_GROUPS).join(" | ")} |`,
  `|---|${Object.keys(QUERY_GROUPS)
    .map(() => "--:")
    .join("|")}|`,
);
for (const { v, run } of rows) {
  const cells = (Object.keys(QUERY_GROUPS) as QueryGroup[]).map((g) =>
    triple(
      run.queries.filter((q) => q.group === g),
      "complete",
    ),
  );
  L.push(`| \`${v.name}\` | ${cells.join(" | ")} |`);
}

L.push(
  "",
  "## Baseline, per query",
  "",
  "| Query | Results | First results: KB / req / rt | Complete: KB / req / rt |",
  "|---|--:|--:|--:|",
);
for (const q of qs0) {
  L.push(
    `| ${q.query} | ${q.results} | ${kb(q.eager.bytes)} KB / ${q.eager.requests} / ${q.eager.rounds.length} | ` +
      `${kb(q.complete.bytes)} KB / ${q.complete.requests} / ${q.complete.rounds.length} |`,
  );
}

const bad = rows.flatMap(({ v, run }) => mismatches(run).map((q) => `${v.name}: ${q}`));
if (bad.length) L.push("", "## Result mismatches", "", ...bad.map((b) => `- ${b}`));

await writeFile(path.join(here, "RESULTS.md"), `${L.join("\n")}\n`);
console.log(
  `wrote bench/RESULTS.md (${rows.length} variants; overhead H1 ${H1_OVERHEAD} B, H2 ${H2_OVERHEAD} B)` +
    `${bad.length ? `; ${bad.length} mismatches!` : ""}`,
);
