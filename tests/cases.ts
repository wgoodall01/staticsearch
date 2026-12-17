// Test cases shared by every environment (Bun, Node, browser). Each runner
// supplies an Env and registers these with its own test framework.

import { fetchChunks, type GetChunk, Index, type Result, workerStats } from "@staticsearch/web";
import { FILES, generate, RECORDS, VARIANTS } from "./fixture.ts";
import { expectedRow, Reference } from "./reference.ts";

export interface Env {
  /** Base URL of the fixture index, served with Range support. */
  indexUrl: string;
  /** Base URL under which each of VARIANTS is a directory. */
  variantsUrl: string;
  /** The same files from a server that ignores Range. */
  noRangeUrl: string;
  /** Reads the fixture index without HTTP (fs in Node/Bun; fetch in browsers). */
  getChunk: GetChunk;
  /** Forces a garbage collection, where the runtime allows it. */
  gc?: () => Promise<void>;
}

export interface Case {
  name: string;
  run(env: Env): Promise<void>;
}

// ------------------------------------------------------------------ assertions

function stable(v: unknown): string {
  return JSON.stringify(v, (_k, x: unknown) =>
    x && typeof x === "object" && !Array.isArray(x)
      ? Object.fromEntries(Object.entries(x as Record<string, unknown>).sort(([a], [b]) => (a < b ? -1 : 1)))
      : x,
  );
}

export function eq(actual: unknown, expected: unknown, msg: string): void {
  const a = stable(actual);
  const e = stable(expected);
  if (a !== e) throw new Error(`${msg}\n  expected: ${e.slice(0, 2000)}\n  actual:   ${a.slice(0, 2000)}`);
}

export function ok(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(msg);
}

async function rejects(p: Promise<unknown>, test: (e: Error) => boolean, msg: string): Promise<Error> {
  try {
    await p;
  } catch (e) {
    ok(e instanceof Error, `${msg}: rejected with a non-Error ${String(e)}`);
    ok(test(e), `${msg}: wrong error: ${e.name}: ${e.message}`);
    return e;
  }
  throw new Error(`${msg}: expected a rejection`);
}

function throws(f: () => unknown, kind: ErrorConstructor, msg: string): void {
  try {
    f();
  } catch (e) {
    ok(e instanceof kind, `${msg}: wrong error ${String(e)}`);
    return;
  }
  throw new Error(`${msg}: expected a throw`);
}

const isAbort = (e: Error) => e.name === "AbortError";

// ------------------------------------------------------------------ data

const records = generate();
const reference = new Reference(records);
const byId = new Map(records.map((r) => [r.id, r]));

/** Queries chosen to cover tiers, short terms, punctuation, Unicode and misses. */
const QUERIES = [
  "red cross",
  "red",
  "cross",
  "fred",
  "redwood",
  "cros",
  "red cro",
  "zen",
  "foundation",
  "afoundation",
  "boys girls",
  "girls boys",
  "boys & girls club",
  "st jude",
  "salvation arm",
  "habitat humanity",
  "habitat for humanity inc",
  "café",
  "CAFÉ",
  "naïve",
  "über",
  "日本語",
  "日本語 the",
  "the",
  "of the",
  "inc",
  "baptist church",
  "harmony arms",
  "arm",
  "  RED--cross ",
  "library trust",
  "school.",
  "xyzzy",
  "qqq",
  "red cross foundation inc",
  "ab",
  "e e e",
  "",
];

/** Deterministic extra queries: word prefixes and pairs. */
function randomQueries(n: number): string[] {
  let s = 7;
  const r = () => (s = (Math.imul(s, 1103515245) + 12345) >>> 0) / 2 ** 32;
  const words = [
    ...new Set(records.flatMap((x) => (x.name ?? "").toLowerCase().split(/[^\p{L}\p{N}]+/u))),
  ].filter((w) => w.length >= 3);
  const out: string[] = [];
  for (let i = 0; i < n; i++) {
    const k = 1 + Math.floor(r() * 3);
    const terms: string[] = [];
    for (let j = 0; j < k; j++) {
      const w = words[Math.floor(r() * words.length)]!;
      terms.push(r() < 0.5 ? w : w.slice(0, 3 + Math.floor(r() * (w.length - 2))));
    }
    out.push(terms.join(" "));
  }
  return out;
}

function summarize(results: readonly Result[]) {
  return results.map((r) => ({ id: idOf(r), text: r.text, tier: r.tier }));
}

function idOf(r: Result): number {
  return r.row["id"] as number;
}

async function check(index: Index, query: string, limit: number, label: string): Promise<void> {
  const rs = index.query({ query, limit });
  const [eager, complete, more] = await Promise.all([rs.eager, rs.complete, rs.more]);
  const want = reference.search(query);
  eq(
    summarize(complete),
    want.slice(0, limit),
    `${label}: results for ${JSON.stringify(query)} (limit ${limit})`,
  );
  eq(
    eager.map((r) => r.text),
    want.slice(0, limit).map((r) => r.text),
    `${label}: eager texts for ${JSON.stringify(query)}`,
  );
  eq(more, want.length > limit, `${label}: more for ${JSON.stringify(query)}`);
}

// ------------------------------------------------------------------ cases

export const cases: Case[] = [
  {
    name: "info() describes the index",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      const m = await index.info();
      eq(m.format, "staticsearch/2", "format");
      eq(m.docs, reference.docs.length, "document count (rows with empty text are skipped)");
      eq(m.build.skippedRows, RECORDS - reference.docs.length, "skipped rows");
      eq(m.build.inputs, FILES, "input files");
      eq(
        m.columns,
        {
          text: "name",
          eager: ["name", "city", "state"],
          lazy: ["id", "revenue", "score", "active", "founded"],
        },
        "columns",
      );
      ok(
        Object.values(m.files).every((n) => n > 0),
        "file sizes",
      );
      await index.clear();
    },
  },
  {
    name: "results match a brute-force search",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      for (const q of QUERIES) await check(index, q, 20, "fixed");
      for (const q of randomQueries(60)) await check(index, q, 10, "random");
      await index.clear();
    },
  },
  ...Object.entries(VARIANTS).map(([name, args]): Case => ({
    name: `index built with ${args.join(" ")} matches a brute-force search`,
    async run(env) {
      const index = new Index({ baseUrl: `${env.variantsUrl}${name}/` });
      const m = await index.info();
      const store = args.includes("granules") ? "granules" : "parquet";
      eq(m.store.format, store, "docs store");
      eq(
        m.sketch.values,
        args.includes("--sketch-values") ? Number(args[args.indexOf("--sketch-values") + 1]) : 8,
        "sketch values",
      );
      eq(
        m.postingsCodec,
        args.includes("--blob-codec") ? args[args.indexOf("--blob-codec") + 1] : "deflate-raw",
        "postings codec",
      );
      for (const q of QUERIES) await check(index, q, 20, name);
      for (const q of randomQueries(30)) await check(index, q, 10, `${name} random`);
      // Lazy columns read separately from the eager ones, for docids already shown.
      const rs = index.query({ query: "red", limit: 30 });
      const complete = await rs.complete;
      for (const r of complete)
        eq(r.row, expectedRow(byId.get(idOf(r))!, true), `${name}: row of ${idOf(r)}`);
      await index.clear();
    },
  })),
  {
    name: "limits, and growing the limit of the same query",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      for (const limit of [0, 1, 3, 25, 80, 400]) await check(index, "red", limit, "fresh");
      // Same query again with a smaller limit: answered from the kept cursor.
      await check(index, "red", 5, "shrink");
      await check(index, "cross", 2, "grow");
      await check(index, "cross", 30, "grow");
      await check(index, "cross", 31, "grow");
      await index.clear();
    },
  },
  {
    name: "eager rows first, then complete rows",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      const rs = index.query({ query: "red cross", limit: 15 });
      const eager = await rs.eager;
      ok(eager.length > 0, "some results");
      for (const r of eager) {
        eq(r.complete, false, "eager results are incomplete");
        eq(r.row, expectedRow(byId.get(idOfEager(r))!, false), `eager row of ${r.text}`);
      }
      const complete = await rs.complete;
      eq(
        complete.map((r) => r.docid),
        eager.map((r) => r.docid),
        "same results",
      );
      for (const r of complete) {
        eq(r.complete, true, "complete");
        eq(r.row, expectedRow(byId.get(idOf(r))!, true), `complete row of ${r.text}`);
        eq(r.match, ["phrase", "phrase-start", "word-starts", "substring"][r.tier], "match name");
      }
      const stats = await rs.stats;
      ok(stats.lazy.bytes > 0, "lazy columns were fetched separately");
      ok(stats.bytes >= stats.lazy.bytes, "totals include lazy");
      ok(stats.ms.complete >= stats.ms.eager, "timings");
      ok(stats.plan.candidates >= complete.length, "plan candidates");
      await index.clear();
    },
  },
  {
    name: "lazy: false loads every column at once",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      const rs = index.query({ query: "habitat", limit: 10, lazy: false });
      const eager = await rs.eager;
      ok(eager.length > 0, "some results");
      for (const r of eager) {
        eq(r.complete, true, "complete");
        eq(r.row, expectedRow(byId.get(idOf(r))!, true), "full row");
      }
      eq((await rs.stats).lazy.bytes, 0, "no separate lazy step");
      await index.clear();
    },
  },
  {
    name: "getChunk reads the same index",
    async run(env) {
      const calls: { subpath: string; lo?: number; hi?: number }[] = [];
      const index = new Index({
        getChunk: (req) => {
          calls.push({ subpath: req.subpath, ...req.range });
          return env.getChunk(req);
        },
      });
      for (const q of ["red cross", "zen", "st jude", "日本語"]) await check(index, q, 20, "getChunk");
      ok(calls.length > 0, "getChunk was called");
      const files = new Set(calls.map((c) => c.subpath));
      for (const f of [
        "index.json",
        "postings.idx.parquet",
        "postings.bin",
        "postings.sketch.bin",
        "docs.parquet",
      ]) {
        ok(files.has(f), `read ${f}`);
      }
      for (const c of calls) {
        if (c.subpath === "index.json") continue;
        ok(c.lo !== undefined && c.hi !== undefined && c.hi > c.lo, `bounded range: ${JSON.stringify(c)}`);
      }
      await index.clear();
    },
  },
  {
    name: "fetchChunks (the default getChunk) can be wrapped",
    async run(env) {
      const fetched = fetchChunks(env.indexUrl);
      let bytes = 0;
      const index = new Index({
        getChunk: async (req) => {
          const b = await fetched(req);
          bytes += b.byteLength;
          return b;
        },
      });
      for (const q of ["red cross", "zen"]) await check(index, q, 20, "fetchChunks");
      ok(bytes > 0, "bytes counted");
      const rs = index.query({ query: "habitat" });
      await rs.complete;
      const s = await rs.stats;
      ok(s.bytes > 0, "stats count bytes read through getChunk");
      await index.clear();
      await rejects(
        Promise.resolve(fetchChunks(env.noRangeUrl)({ subpath: "postings.bin", range: { lo: 0, hi: 10 } })),
        (e) => /Range support/.test(e.message),
        "fetchChunks refuses a server without Range",
      );
    },
  },
  {
    name: "getChunk may return an ArrayBuffer or a view into a larger buffer",
    async run(env) {
      let n = 0;
      const index = new Index({
        getChunk: async (req) => {
          const bytes = new Uint8Array(await toBuffer(await env.getChunk(req)));
          if (n++ % 2) return bytes.buffer;
          const padded = new Uint8Array(bytes.length + 7);
          padded.set(bytes, 3);
          return padded.subarray(3, 3 + bytes.length);
        },
      });
      await check(index, "red cross", 10, "buffers");
      await index.clear();
    },
  },
  {
    name: "prefetch fetches ahead, and only once",
    async run(env) {
      const cold = new Index({ baseUrl: env.indexUrl });
      const coldStats = await cold.query({ query: "salvation army" }).stats;
      await cold.clear();

      const index = new Index({ baseUrl: env.indexUrl });
      let prefetched = 0;
      for (const prefix of [
        "sal",
        "salv",
        "salva",
        "salvation",
        "salvation ar",
        "salvation arm",
        "salvation army",
      ]) {
        prefetched += (await index.prefetch({ query: prefix })).bytes;
      }
      ok(prefetched > 0, "prefetch fetched something");
      eq((await index.prefetch({ query: "salvation army" })).bytes, 0, "a repeated prefetch is free");
      eq((await index.prefetch({ query: "ab" })).bytes, 0, "an unsearchable prefetch is free");
      const warm = await index.query({ query: "salvation army" }).stats;
      ok(
        warm.bytes - warm.lazy.bytes < coldStats.bytes - coldStats.lazy.bytes,
        `prefetched query costs less (${warm.bytes - warm.lazy.bytes} vs ${coldStats.bytes - coldStats.lazy.bytes} bytes)`,
      );
      await check(index, "salvation army", 20, "after prefetch");
      await index.clear();
    },
  },
  {
    name: "clear() drops cached data; the index stays usable",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      const first = await index.query({ query: "zen" }).stats;
      ok((first.byKind["index.json"]?.requests ?? 0) === 1, "first query loads index.json");
      const again = await index.query({ query: "zen" }).stats;
      eq(again.bytes - again.lazy.bytes, 0, "a repeated query is served from cache");
      await index.clear();
      const after = await index.query({ query: "zen" }).stats;
      ok((after.byKind["index.json"]?.requests ?? 0) === 1, "after clear(), index.json is loaded again");
      await check(index, "zen", 20, "after clear");
      await index.clear();
      await index.clear(); // idempotent
    },
  },
  {
    name: "indexes are independent",
    async run(env) {
      const a = new Index({ baseUrl: env.indexUrl });
      const b = new Index({ getChunk: env.getChunk });
      await Promise.all([check(a, "red", 10, "a"), check(b, "red", 10, "b")]);
      await a.clear();
      const s = await b.query({ query: "red", limit: 10 }).stats;
      eq(s.bytes - s.lazy.bytes, 0, "clearing one index leaves the other's cache");
      await check(a, "cross", 10, "a after clear");
      await b.clear();
    },
  },
  {
    name: "concurrent queries on one index",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      const qs = ["red", "cross", "zen", "club", "red", "boys girls", "the", "trust", "red cross", "cross"];
      await Promise.all(qs.map((q, i) => check(index, q, 5 + i, `concurrent #${i}`)));
      await index.clear();
    },
  },
  {
    name: "abort",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      const pre = new AbortController();
      pre.abort();
      await rejects(index.query({ query: "red", signal: pre.signal }).eager, isAbort, "pre-aborted query");
      await rejects(index.prefetch({ query: "red", signal: pre.signal }), isAbort, "pre-aborted prefetch");

      const mid = new AbortController();
      const rs = index.query({ query: "cross", limit: 50, signal: mid.signal });
      mid.abort();
      await rejects(rs.eager, isAbort, "aborted query: eager");
      await rejects(rs.complete, isAbort, "aborted query: complete");
      await rejects(rs.stats, isAbort, "aborted query: stats");
      await check(index, "cross", 50, "after abort");
      await index.clear();
    },
  },
  {
    name: "errors: no Range support, missing index, failing getChunk",
    async run(env) {
      const noRange = new Index({ baseUrl: env.noRangeUrl });
      await rejects(
        noRange.query({ query: "red" }).eager,
        (e) => /Range/.test(e.message),
        "server without Range",
      );
      await noRange.clear();

      const missing = new Index({ baseUrl: new URL("/nope/", env.indexUrl).href });
      await rejects(missing.info(), (e) => /404/.test(e.message), "missing index");
      await missing.clear();

      const failing = new Index({
        getChunk: () => {
          throw new Error("disk on fire");
        },
      });
      await rejects(
        failing.query({ query: "red" }).eager,
        (e) => /disk on fire/.test(e.message),
        "failing getChunk",
      );
      await failing.clear();

      const short = new Index({
        getChunk: async (req) => (await toBuffer(await env.getChunk(req))).slice(0, 1),
      });
      await rejects(short.query({ query: "red" }).eager, () => true, "getChunk returning the wrong length");
      await short.clear();
    },
  },
  {
    name: "argument validation",
    async run(env) {
      const index = new Index({ baseUrl: env.indexUrl });
      throws(() => index.query({ query: "red", limit: -1 }), RangeError, "negative limit");
      throws(() => index.query({ query: "red", limit: 1.5 }), RangeError, "fractional limit");
      throws(() => new Index({} as never), TypeError, "no baseUrl or getChunk");
      await index.clear();
    },
  },
  {
    name: "a garbage-collected Index releases its worker state",
    async run(env) {
      if (!env.gc) return; // no way to force GC here (browsers)
      const before = workerStats();
      await (async () => {
        const index = new Index({ baseUrl: env.indexUrl });
        await index.query({ query: "red" }).complete;
        // Checked while `index` is still referenced: after this scope it may be collected at any time.
        ok(workerStats().open === before.open + 1, "the index is open in the worker");
      })();
      // Other tests' indexes are cleared (not open), so `open` counts only this one.
      for (let i = 0; i < 50 && workerStats().open > before.open; i++) {
        await env.gc();
        await new Promise((r) => setTimeout(r, 50));
      }
      eq(workerStats().open, before.open, "the finalized index's worker state was cleared");
    },
  },
];

function idOfEager(r: Result): number {
  // Eager rows don't have `id` (it's lazy): find the record by text + columns.
  const rec = records.find(
    (x) => x.name === r.text && x.city === r.row["city"] && x.state === r.row["state"],
  );
  return rec!.id;
}

async function toBuffer(b: Uint8Array | ArrayBuffer): Promise<ArrayBuffer> {
  return b instanceof ArrayBuffer
    ? b
    : (b.buffer.slice(b.byteOffset, b.byteOffset + b.byteLength) as ArrayBuffer);
}
