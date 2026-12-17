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
 * const { results } = await index.query({ query: "red cross", limit: 10 });
 * for (const r of results) console.log(r.text, r.row);
 * ```
 */

import { type IndexManifest, MATCH_KINDS, type MatchKind, type MatchTier } from "./format.ts";
import type { GetChunk } from "./chunks.ts";
import { type Pool, poolFor, poolStats } from "./pool.ts";
import type { FetchStats, QueryPlan } from "./protocol.ts";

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
  /** The document's stored columns, by name. */
  row: R;
}

/** What a query cost and how it ran. */
export interface QueryStats extends FetchStats {
  /** Milliseconds from `query()` to its results. */
  ms: number;
  plan: QueryPlan;
}

/** The results of one query. */
export interface QueryResult<R = Row> {
  query: string;
  limit: number;
  /** Best first: by match tier, then shortest text. */
  results: Result<R>[];
  /** Whether more results exist beyond `limit`. */
  more: boolean;
  stats: QueryStats;
}

const DEFAULT_LIMIT = 20;

let nextHandle = 1;

/** One index's state, from {@link Index.stats}. */
export interface IndexStats {
  /** Unique to this Index for the life of the page or process; see {@link workerStats}'s `openIndexes`. */
  id: number;
  /** Whether the index has state (opened index, cached data) in a worker. */
  open: boolean;
  /** Calls in flight for this index (queries, prefetches, info). */
  pending: number;
}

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

  /** Diagnostics for this index: its id, whether it's open in a worker, and calls in flight. */
  stats(): IndexStats {
    return { id: this.handle, ...this.pool.handleStats(this.handle) };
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
   * query term, best first: by match tier, then shortest text, each with its
   * whole row. Asking again for the same query with a larger `limit` continues
   * the previous search. Throws synchronously on an invalid `limit`.
   */
  query({ query, limit = DEFAULT_LIMIT, signal }: QueryOptions): Promise<QueryResult<R>> {
    if (typeof query !== "string") throw new TypeError("staticsearch: query must be a string");
    if (!Number.isInteger(limit) || limit < 0)
      throw new RangeError("staticsearch: limit must be an integer ≥ 0");
    const t0 = performance.now();
    return this.pool.call("query", { handle: this.handle, query, limit }, signal).then((reply) => ({
      query,
      limit,
      results: reply.hits.map((h) => ({
        docid: h.docid,
        tier: h.tier,
        match: MATCH_KINDS[h.tier],
        text: h.text,
        row: h.row as R,
      })),
      more: reply.more,
      stats: { ...reply.stats, ms: performance.now() - t0, plan: reply.plan },
    }));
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
 * worker (and their {@link IndexStats.id}s), calls in flight, and running
 * workers. Useful to check that indexes are released (by {@link Index.clear}
 * or garbage collection).
 */
export function workerStats(): {
  indexes: number;
  open: number;
  openIndexes: number[];
  pending: number;
  workers: number;
} {
  return poolStats();
}

function baseHref(): string | undefined {
  const loc = (globalThis as { location?: { href?: string } }).location;
  return typeof loc?.href === "string" ? loc.href : undefined;
}
