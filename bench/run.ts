// Run the benchmark queries against each built variant, cold, and record what
// each one reads: bytes, requests, and the request waterfall.
//
//   bun bench/run.ts [variant...] [--client LABEL]
//
// Every query gets a fresh Index (nothing cached), reading the variant's files
// through a getChunk that answers in rounds: requests queue until none has
// arrived for a moment (the worker has nothing left to do but wait), then the
// whole queue is answered at once. A round is one round trip of the waterfall:
// everything in it could be in flight together, and everything in the next
// round needed something from this one. No network is simulated; bench/report.ts
// turns rounds, requests and bytes into estimated times for a few network
// profiles. Writes bench/.results/<variant>.json.

import { closeSync, openSync, readSync } from "node:fs";
import { mkdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "node:util";
import { type ChunkRequest, Index, workerStats } from "@staticsearch/web";
import { QUERIES, type QueryGroup } from "./queries.ts";
import { VARIANTS } from "./variants.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const INDEXES = path.join(here, ".indexes");
export const RESULTS = path.join(here, ".results");

/** A round closes once no request has arrived for this long. */
const QUIET_MS = 4;

/** One round trip of the waterfall. */
export interface Round {
  requests: number;
  bytes: number;
}

/** What one phase of a query read. */
export interface Cost {
  bytes: number;
  requests: number;
  /** Round trips: requests grouped by waterfall depth. `rounds.length` is the depth. */
  rounds: Round[];
  /** Bytes by file. */
  byFile: Record<string, number>;
}

export interface QueryRun {
  query: string;
  group: QueryGroup;
  results: number;
  /** Top results' docids, to check every variant returns the same. */
  docids: number[];
  /** Until the first results (texts + eager columns) are ready. */
  eager: Cost;
  /** Until every column of the results is ready (includes `eager`). */
  complete: Cost;
  /** Bytes until complete by kind of data, as the library counts them ("postings", "docs:text", ...). */
  byKind: Record<string, number>;
}

export interface VariantRun {
  variant: string;
  /** The index variant measured, and the client setting if not the default. */
  index: string;
  client?: string;
  /** Opening the index (index.json, directory, store metadata): paid once per page load. */
  open: Cost;
  queries: QueryRun[];
}

interface Req {
  subpath: string;
  bytes: number;
  round: number;
}

interface Waiting {
  req: Req;
  range: ChunkRequest["range"];
  resolve: (b: Uint8Array) => void;
  reject: (e: unknown) => void;
}

/** A getChunk over local files that answers in rounds, recording every request. */
class Recorder {
  private readonly fds = new Map<string, number>();
  reqs: Req[] = [];
  queue: Waiting[] = [];
  private timer: ReturnType<typeof setTimeout> | null = null;
  /** Rounds answered so far. */
  round = 0;

  constructor(private readonly dir: string) {}

  getChunk = ({ subpath, range }: ChunkRequest): Promise<Uint8Array> =>
    new Promise((resolve, reject) => {
      const req: Req = { subpath, bytes: 0, round: 0 };
      this.reqs.push(req);
      this.queue.push({ req, range, resolve, reject });
      if (this.timer) clearTimeout(this.timer);
      this.timer = setTimeout(() => this.answer(), QUIET_MS);
    });

  private answer(): void {
    this.timer = null;
    const batch = this.queue;
    this.queue = [];
    this.round++;
    for (const w of batch) {
      try {
        w.req.round = this.round;
        const buf = this.read(w.req.subpath, w.range);
        w.req.bytes = buf.length;
        w.resolve(buf);
      } catch (e) {
        w.reject(e);
      }
    }
  }

  private read(subpath: string, { lo = 0, hi }: ChunkRequest["range"]): Uint8Array {
    let fd = this.fds.get(subpath);
    if (fd === undefined) {
      fd = openSync(path.join(this.dir, subpath), "r");
      this.fds.set(subpath, fd);
    }
    if (hi === undefined) {
      // Whole file (index.json): read to the end.
      const parts: Uint8Array[] = [];
      for (let at = lo; ;) {
        const b = new Uint8Array(1 << 16);
        const n = readSync(fd, b, 0, b.length, at);
        if (!n) break;
        parts.push(b.subarray(0, n));
        at += n;
      }
      return Buffer.concat(parts);
    }
    const buf = new Uint8Array(hi - lo);
    for (let o = 0; o < buf.length;) {
      const n = readSync(fd, buf, o, buf.length - o, lo + o);
      if (!n) throw new Error(`${subpath}: short read at ${lo + o}`);
      o += n;
    }
    return buf;
  }

  /** Start a new measurement. */
  mark(): { at: number; round: number } {
    return { at: this.reqs.length, round: this.round };
  }

  /** Cost of the requests since `from`, with rounds counted from it. */
  since(from: { at: number; round: number }): Cost {
    const reqs = this.reqs.slice(from.at).filter((r) => r.round > 0);
    const byFile: Record<string, number> = {};
    const rounds: Round[] = [];
    for (const r of reqs) {
      byFile[r.subpath] = (byFile[r.subpath] ?? 0) + r.bytes;
      const i = r.round - from.round - 1;
      while (rounds.length <= i) rounds.push({ requests: 0, bytes: 0 });
      rounds[i]!.requests++;
      rounds[i]!.bytes += r.bytes;
    }
    return {
      bytes: reqs.reduce((n, r) => n + r.bytes, 0),
      requests: reqs.length,
      rounds,
      byFile,
    };
  }

  reset(): void {
    this.reqs = [];
    this.round = 0;
  }

  close(): void {
    for (const fd of this.fds.values()) closeSync(fd);
  }
}

/** A query should take well under a second here: fail loudly instead of hanging. */
function watchdog<T>(p: Promise<T>, what: string, rec: Recorder, ms = 30_000): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const last = rec.reqs.slice(-5).map((r) => `${r.subpath}@${r.round}`);
      const state = `${rec.reqs.length} requests, ${rec.queue.length} queued, round ${rec.round}, last ${last.join(" ")}`;
      reject(
        new Error(
          `${what}: no answer after ${ms / 1000} s (${state}; worker ${JSON.stringify(workerStats())})`,
        ),
      );
    }, ms);
  });
  return Promise.race([p, timeout]).finally(() => clearTimeout(timer));
}

const kb = (n: number) => `${(n / 1024).toFixed(0)} KB`;

async function runVariant(name: string, client?: string): Promise<VariantRun> {
  const rec = new Recorder(path.join(INDEXES, name));
  let opened: Cost | null = null;
  const queries: QueryRun[] = [];
  try {
    for (const { query, group } of QUERIES) {
      rec.reset();
      const index = new Index({ getChunk: rec.getChunk });
      const start = rec.mark();
      await index.info(); // open: index.json, directory, store metadata
      opened ??= rec.since(start);
      const from = rec.mark();
      const rs = index.query({ query, limit: 20 });
      const eagerResults = await watchdog(rs.eager, `${name}: ${query}: eager`, rec);
      const eager = rec.since(from);
      const results = await watchdog(rs.complete, `${name}: ${query}: complete`, rec);
      const complete = rec.since(from);
      const stats = await watchdog(rs.stats, `${name}: ${query}: stats`, rec);
      if (eagerResults.length !== results.length) throw new Error(`${name}: ${query}: eager/complete differ`);
      queries.push({
        query,
        group,
        results: results.length,
        docids: results.map((r) => r.docid),
        eager,
        complete,
        byKind: Object.fromEntries(Object.entries(stats.byKind).map(([k, v]) => [k, v.bytes])),
      });
      await index.clear();
    }
  } finally {
    rec.close();
  }
  return {
    variant: client ? `${name}@${client}` : name,
    index: name,
    ...(client && { client }),
    open: opened!,
    queries,
  };
}

{
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    // --client LABEL: record results as <variant>@LABEL, for runs with a modified client build.
    options: { client: { type: "string" } },
  });
  const names = positionals.length ? positionals : VARIANTS.map((v) => v.name);
  await mkdir(RESULTS, { recursive: true });
  for (const name of names) {
    const t0 = performance.now();
    const run = await runVariant(name, values.client);
    await writeFile(path.join(RESULTS, `${run.variant}.json`), `${JSON.stringify(run)}\n`);
    const mean = (f: (q: QueryRun) => number) =>
      run.queries.reduce((n, q) => n + f(q), 0) / run.queries.length;
    console.log(
      `${run.variant.padEnd(26)} open ${kb(run.open.bytes)}/${run.open.requests} req/${run.open.rounds.length} rt; ` +
        `first results ${kb(mean((q) => q.eager.bytes))}/${mean((q) => q.eager.requests).toFixed(0)} req/` +
        `${mean((q) => q.eager.rounds.length).toFixed(1)} rt; ` +
        `complete ${kb(mean((q) => q.complete.bytes))}/${mean((q) => q.complete.requests).toFixed(0)} req/` +
        `${mean((q) => q.complete.rounds.length).toFixed(1)} rt (${((performance.now() - t0) / 1000).toFixed(0)}s)`,
    );
  }
}
