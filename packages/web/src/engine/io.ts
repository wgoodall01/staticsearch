// Byte I/O for the engine: reading index files through a GetChunk, caching
// what was read, and counting it.

import { asBytes, type GetChunk } from "../chunks.ts";
import type { FetchStats } from "../protocol.ts";

/** Counts the requests and bytes one operation caused, by kind of data. */
export class Meter {
  requests = 0;
  bytes = 0;
  readonly byKind: Record<string, { requests: number; bytes: number }> = {};

  /** Count `bytes` of `kind`, fetched in `requests` requests (0 when they rode along on another read's). */
  add(kind: string, bytes: number, requests = 1): void {
    this.requests += requests;
    this.bytes += bytes;
    const k = (this.byKind[kind] ??= { requests: 0, bytes: 0 });
    k.requests += requests;
    k.bytes += bytes;
  }

  snapshot(): FetchStats {
    return { requests: this.requests, bytes: this.bytes, byKind: structuredClone(this.byKind) };
  }
}

export class AbortError extends Error {
  override name = "AbortError";
  constructor(message = "The operation was aborted.") {
    super(message);
  }
}

/** Cancellation flag for one operation, set when the caller aborts it. */
export class CancelToken {
  aborted = false;
  throwIfAborted(): void {
    if (this.aborted) throw new AbortError();
  }
}

/** Per-operation context threaded through every read. */
export interface Ctx {
  meter: Meter;
  cancel: CancelToken;
}

export function newCtx(): Ctx {
  return { meter: new Meter(), cancel: new CancelToken() };
}

interface Span {
  lo: number;
  hi: number;
  bytes: Promise<Uint8Array>;
}

interface PendingRead {
  lo: number;
  hi: number;
  ctx: Ctx;
  kind: string;
  resolve(b: Uint8Array): void;
  reject(e: unknown): void;
}

/**
 * Reads of one file issued together are merged when the gap between them is at
 * most this many bytes: fetching a small gap costs less than another request's
 * headers (see bench/README.md).
 */
export const COALESCE_GAP = 1024;

/**
 * One file of the index, read by byte range through a cache: a slice contained
 * in any range fetched before (or in flight) is answered from memory. Reads
 * issued in the same task are batched: sorted, and merged into one request
 * when close together (COALESCE_GAP). Bytes are charged to the meter of the
 * operation that fetched them, so data a prefetch already loaded costs a later
 * query nothing.
 */
export class RangeFile {
  private spans: Span[] = [];
  private pending: PendingRead[] = [];

  constructor(
    private readonly getChunk: GetChunk,
    readonly subpath: string,
    readonly size: number,
  ) {}

  slice(lo: number, hi: number, ctx: Ctx, kind: string): Promise<Uint8Array> {
    if (lo < 0 || hi > this.size || lo > hi) {
      return Promise.reject(
        new RangeError(`${this.subpath}: bad range [${lo}, ${hi}) of ${this.size} bytes`),
      );
    }
    // Recent spans first: they're the likeliest hits.
    for (let i = this.spans.length - 1; i >= 0; i--) {
      const s = this.spans[i]!;
      if (lo >= s.lo && hi <= s.hi) return s.bytes.then((b) => b.subarray(lo - s.lo, hi - s.lo));
    }
    return new Promise((resolve, reject) => {
      // Flush after the current task: by then every read this step of the
      // operation issues (across its promise continuations) is queued.
      if (!this.pending.length) setTimeout(() => this.flush(), 0);
      this.pending.push({ lo, hi, ctx, kind, resolve, reject });
    });
  }

  private flush(): void {
    const reads = this.pending.sort((a, b) => a.lo - b.lo || b.hi - a.hi);
    this.pending = [];
    for (let i = 0; i < reads.length;) {
      const first = reads[i]!;
      let hi = first.hi;
      let j = i + 1;
      while (j < reads.length && reads[j]!.lo <= hi + COALESCE_GAP) hi = Math.max(hi, reads[j++]!.hi);
      this.fetch(first.lo, hi, reads.slice(i, j));
      i = j;
    }
  }

  /**
   * One request for [lo, hi), answering `reads`. It's charged when issued (so a
   * speculative read still in flight when its operation reports is counted): each
   * read pays for the bytes it adds beyond those before it (reads are sorted by
   * start), the first also for the request and the gaps.
   */
  private fetch(lo: number, hi: number, reads: PendingRead[]): void {
    let covered = reads[0]!.hi;
    const adds = reads.map((r, i) => {
      if (i === 0) return 0;
      const n = Math.max(0, r.hi - Math.max(r.lo, covered));
      covered = Math.max(covered, r.hi);
      return n;
    });
    const others = adds.reduce((x, y) => x + y, 0);
    reads.forEach((r, i) => r.ctx.meter.add(r.kind, i === 0 ? hi - lo - others : adds[i]!, i === 0 ? 1 : 0));
    const bytes = Promise.resolve()
      .then(() => this.getChunk({ subpath: this.subpath, range: { lo, hi } }))
      .then((data) => {
        const b = asBytes(data);
        if (b.byteLength !== hi - lo) {
          throw new Error(`${this.subpath}: asked for ${hi - lo} bytes at ${lo}, got ${b.byteLength}`);
        }
        return b;
      });
    const span = { lo, hi, bytes };
    this.spans.push(span);
    // Never cache a failure: the next read retries.
    bytes.catch(() => {
      this.spans = this.spans.filter((s) => s !== span);
    });
    for (const r of reads) bytes.then((b) => r.resolve(b.subarray(r.lo - lo, r.hi - lo)), r.reject);
  }
}

/** A cache of promises by key that forgets rejected entries. */
export function memo<K, V>(map: Map<K, Promise<V>>, key: K, make: () => Promise<V>): Promise<V> {
  let p = map.get(key);
  if (!p) {
    p = make();
    map.set(key, p);
    p.catch(() => {
      if (map.get(key) === p) map.delete(key);
    });
  }
  return p;
}
