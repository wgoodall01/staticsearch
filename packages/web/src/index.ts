/**
 * @staticsearch/web: search a static staticsearch index from a browser, Bun or
 * Node. All work (fetching, decompression, intersection, ranking) runs in a
 * worker; this module is the small main-thread API.
 *
 * @example
 * ```ts
 * import { Index } from "@staticsearch/web";
 *
 * const index = new Index({ baseUrl: "https://cdn.example.com/orgs/" });
 * const results = index.query({ query: "red cross", limit: 10 });
 * for (const r of await results.eager) console.log(r.text);
 * ```
 */

import {
  type ColumnLayout,
  type IndexManifest,
  MATCH_KINDS,
  type MatchKind,
  type MatchTier,
} from "./format.ts";
import type { GetChunk } from "./chunks.ts";
import { type Pool, poolFor, poolStats } from "./pool.ts";
import type { FetchStats, QueryPlan, QueryReply, WireHit } from "./protocol.ts";

export type { ColumnLayout, IndexManifest, MatchKind, MatchTier } from "./format.ts";
export { MATCH_KINDS, MIN_TERM_LENGTH, normalize } from "./format.ts";
export { type ChunkRequest, fetchChunks, type GetChunk } from "./chunks.ts";
export type { FetchStats, PlannedList, QueryPlan } from "./protocol.ts";

/** A row of the source data: column name → value (JSON-compatible). */
export type Row = Record<string, unknown>;

interface CommonOptions {
  /**
   * URL of the worker script. Defaults to `worker.js` next to this module, which
   * works with native ES modules and with bundlers that understand
   * `new URL("./worker.js", import.meta.url)` (Vite, webpack 5, esbuild, Bun).
   */
  workerUrl?: string | URL;
}

/**
 * Read the index over HTTP: files live under `baseUrl` (a directory URL).
 * Equivalent to `{ getChunk: fetchChunks(baseUrl) }`, except that the worker
 * fetches directly instead of asking the main thread.
 */
export interface UrlOptions extends CommonOptions {
  baseUrl: string | URL;
}

/**
 * Read the index through your own function: local files, another transport, or
 * {@link fetchChunks} wrapped to add headers, logging or caching.
 */
export interface ChunkOptions extends CommonOptions {
  getChunk: GetChunk;
}

export type IndexOptions = UrlOptions | ChunkOptions;

export interface QueryOptions {
  /** The search text. Terms of 3+ characters use the index; every term must appear in a result. */
  query: string;
  /** Maximum results. Default 20. */
  limit?: number;
  /**
   * Default true: `eager` resolves as soon as the eager columns are loaded, and the
   * lazy columns load afterwards (`complete`). With false, everything loads in
   * one step, and `eager` and `complete` resolve together with full rows.
   */
  lazy?: boolean;
  /** Abort the query. Its promises reject with an `AbortError` DOMException. */
  signal?: AbortSignal;
}

export interface PrefetchOptions {
  query: string;
  signal?: AbortSignal;
}

/** One search result. */
export interface Result<R = Row> {
  /** Document id: its row number in the index. Stable for a given build. */
  docid: number;
  /** Match quality, 0 (best) to 3. Results are sorted by (tier, docid). */
  tier: MatchTier;
  /** Name of the tier: "phrase", "phrase-start", "word-starts" or "substring". */
  match: MatchKind;
  /** The indexed text. */
  text: string;
  /** The document's columns: only the eager ones until `complete` is true. */
  row: R;
  /** Whether `row` has every column (lazy ones included). */
  complete: boolean;
}

/** What a query cost and how it ran. */
export interface QueryStats extends FetchStats {
  /** Of the totals, what loading the lazy columns cost. */
  lazy: FetchStats;
  /** Milliseconds from `query()` to the eager results and to complete results. */
  ms: { eager: number; complete: number };
  plan: QueryPlan;
}

const DEFAULT_LIMIT = 20;
const ZERO: FetchStats = { requests: 0, bytes: 0, byKind: {} };

function mergeStats(a: FetchStats, b: FetchStats): FetchStats {
  const byKind = structuredClone(a.byKind);
  for (const [k, v] of Object.entries(b.byKind)) {
    const x = (byKind[k] ??= { requests: 0, bytes: 0 });
    x.requests += v.requests;
    x.bytes += v.bytes;
  }
  return { requests: a.requests + b.requests, bytes: a.bytes + b.bytes, byKind };
}

function buildRow(columns: ColumnLayout, hit: WireHit, lazy: Row | undefined): Row {
  const row: Row = {};
  for (const c of columns.eager) row[c] = c === columns.text ? hit.text : (hit.eager[c] ?? null);
  if (lazy) for (const c of columns.lazy) row[c] = lazy[c] ?? null;
  return row;
}

/** Mark a promise as handled (its rejection still reaches anyone awaiting it). */
function quiet<T>(p: Promise<T>): Promise<T> {
  p.catch(() => {});
  return p;
}

/**
 * The results of one query. Results arrive in two steps: `eager` (each row has
 * the index's eager columns, e.g. the name) and then `complete` (every column).
 * Rendering `eager` immediately and filling in from `complete` makes results
 * appear as fast as possible.
 */
export class ResultSet<R extends Row = Row> {
  /** Results with the eager columns. */
  readonly eager: Promise<Result<Partial<R>>[]>;
  /** The same results with every column. */
  readonly complete: Promise<Result<R>[]>;
  /** Whether more results exist beyond `limit` (resolves with `eager`). */
  readonly more: Promise<boolean>;
  /** Cost and plan (resolves with `complete`). */
  readonly stats: Promise<QueryStats>;

  /** @internal Use {@link Index.query}. */
  constructor(
    readonly query: string,
    readonly limit: number,
    run: () => Promise<{ reply: QueryReply; eagerMs: number }>,
    fill: (reply: QueryReply) => Promise<{ rows: Row[] | null; stats: FetchStats; ms: number }>,
  ) {
    const t0 = performance.now();
    const first = quiet(run());
    this.eager = quiet(
      first.then(({ reply }) =>
        reply.hits.map((h) => {
          const complete = h.lazy !== undefined || !reply.columns.lazy.length;
          return {
            docid: h.docid,
            tier: h.tier,
            match: MATCH_KINDS[h.tier],
            text: h.text,
            row: buildRow(reply.columns, h, h.lazy) as Partial<R>,
            complete,
          };
        }),
      ),
    );
    this.more = quiet(first.then(({ reply }) => reply.more));
    const second = quiet(
      first.then(async ({ reply, eagerMs }) => {
        const filled = await fill(reply);
        return { reply, eagerMs, filled, completeMs: performance.now() - t0 };
      }),
    );
    this.complete = quiet(
      second.then(({ reply, filled }) =>
        reply.hits.map((h, i) => ({
          docid: h.docid,
          tier: h.tier,
          match: MATCH_KINDS[h.tier],
          text: h.text,
          row: buildRow(reply.columns, h, h.lazy ?? filled.rows?.[i] ?? {}) as R,
          complete: true,
        })),
      ),
    );
    this.stats = quiet(
      second.then(({ reply, eagerMs, filled, completeMs }) => ({
        ...mergeStats(reply.stats, filled.stats),
        lazy: filled.stats,
        ms: { eager: eagerMs, complete: completeMs },
        plan: reply.plan,
      })),
    );
  }
}

let nextHandle = 1;

/** Symbol.dispose where supported; a registered stand-in elsewhere (never undefined). */
const DISPOSE: typeof Symbol.dispose =
  Symbol.dispose ?? (Symbol.for("Symbol.dispose") as typeof Symbol.dispose);

/**
 * Releases an index's worker state when the Index is garbage-collected. The
 * held value must not reference the Index itself.
 */
const registry = new FinalizationRegistry<{ pool: Pool; handle: number }>(({ pool, handle }) =>
  pool.unregister(handle),
);

/**
 * A search index: a directory of files built by `staticsearch` (the CLI), read
 * over HTTP range requests or through `getChunk`.
 *
 * Constructing an Index is free: nothing is fetched until the first `query`,
 * `prefetch` or `info`. Fetched data stays cached in the worker until
 * {@link Index.clear} (or until the Index is garbage-collected).
 */
export class Index<R extends Row = Row> {
  private readonly pool: Pool;
  private readonly handle = nextHandle++;

  constructor(options: IndexOptions) {
    const workerUrl = options.workerUrl === undefined ? null : new URL(options.workerUrl, baseHref());
    this.pool = poolFor(workerUrl);
    if ("getChunk" in options && typeof options.getChunk === "function") {
      this.pool.register(this.handle, { getChunk: options.getChunk, baseUrl: null });
    } else if ("baseUrl" in options && options.baseUrl !== undefined) {
      let url: URL;
      try {
        url = new URL(options.baseUrl, baseHref());
      } catch {
        throw new TypeError(
          `staticsearch: baseUrl ${JSON.stringify(String(options.baseUrl))} must be an absolute URL outside browsers`,
        );
      }
      if (!url.pathname.endsWith("/")) url.pathname += "/";
      this.pool.register(this.handle, { getChunk: null, baseUrl: url.href });
    } else {
      throw new TypeError("staticsearch: new Index() needs { baseUrl } or { getChunk }");
    }
    registry.register(this, { pool: this.pool, handle: this.handle }, this);
  }

  /** The index's metadata (index.json): document count, columns, sizes, build info. */
  info(): Promise<IndexManifest> {
    return this.pool.call("info", { handle: this.handle });
  }

  /**
   * Fetch ahead what a query will need (sketches, then the posting lists the
   * planner picks), without running it. Call it as the user types: the final
   * query then finds most of its data in memory. Resolves with what this call
   * fetched (zero when everything was cached).
   */
  prefetch({ query, signal }: PrefetchOptions): Promise<FetchStats> {
    return this.pool.call("prefetch", { handle: this.handle, query }, signal);
  }

  /**
   * Search. Results are every document whose normalized text contains every
   * query term, best first: by match tier, then shortest text. Asking again for
   * the same query with a larger `limit` continues the previous search.
   */
  query({ query, limit = DEFAULT_LIMIT, lazy = true, signal }: QueryOptions): ResultSet<R> {
    if (typeof query !== "string") throw new TypeError("staticsearch: query must be a string");
    if (!Number.isInteger(limit) || limit < 0)
      throw new RangeError("staticsearch: limit must be an integer ≥ 0");
    const t0 = performance.now();
    return new ResultSet<R>(
      query,
      limit,
      async () => {
        const reply = await this.pool.call(
          "query",
          { handle: this.handle, query, limit, includeLazy: !lazy },
          signal,
        );
        return { reply, eagerMs: performance.now() - t0 };
      },
      async (reply) => {
        if (!lazy || !reply.columns.lazy.length || !reply.hits.length)
          return { rows: null, stats: ZERO, ms: 0 };
        const docids = reply.hits.map((h) => h.docid);
        const r = await this.pool.call("rows", { handle: this.handle, docids }, signal);
        return { rows: r.rows, stats: r.stats, ms: r.ms };
      },
    );
  }

  /**
   * Drop everything cached for this index in the worker (posting lists, granules,
   * the last query's cursor). The Index stays usable and refetches what it needs.
   * Called automatically when the Index is garbage-collected.
   */
  clear(): Promise<void> {
    return this.pool.clear(this.handle);
  }

  /** `using index = new Index(...)` clears the index at the end of the scope. */
  [DISPOSE](): void {
    void this.clear();
  }
}

/**
 * Diagnostics: how many Index objects are alive, how many have state in a
 * worker, calls in flight, and running workers. Useful to check that indexes
 * are released (by {@link Index.clear} or garbage collection).
 */
export function workerStats(): { indexes: number; open: number; pending: number; workers: number } {
  return poolStats();
}

function baseHref(): string | undefined {
  const loc = (globalThis as { location?: { href?: string } }).location;
  return typeof loc?.href === "string" ? loc.href : undefined;
}
