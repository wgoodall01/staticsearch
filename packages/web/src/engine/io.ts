// Byte I/O for the engine: where bytes come from (HTTP range requests, or the
// caller's getChunk over RPC), how they're cached, and how they're counted.

import type { FetchStats } from "../protocol.ts";

/** Counts the requests and bytes one operation caused, by kind of data. */
export class Meter {
  requests = 0;
  bytes = 0;
  readonly byKind: Record<string, { requests: number; bytes: number }> = {};

  add(kind: string, bytes: number): void {
    this.requests++;
    this.bytes += bytes;
    const k = (this.byKind[kind] ??= { requests: 0, bytes: 0 });
    k.requests++;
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

/**
 * Where the index's bytes come from. `lo` is inclusive, `hi` exclusive; both
 * omitted means the whole file.
 */
export interface ChunkSource {
  read(subpath: string, lo?: number, hi?: number): Promise<Uint8Array>;
}

/** Fetches files under a base URL, with HTTP Range requests for byte ranges. */
export class HttpSource implements ChunkSource {
  readonly base: string;
  constructor(baseUrl: string) {
    this.base = baseUrl.endsWith("/") ? baseUrl : `${baseUrl}/`;
  }

  async read(subpath: string, lo?: number, hi?: number): Promise<Uint8Array> {
    const url = new URL(subpath, this.base).href;
    const ranged = lo !== undefined || hi !== undefined;
    const headers: Record<string, string> = {};
    if (ranged) headers["Range"] = `bytes=${lo ?? 0}-${hi === undefined ? "" : hi - 1}`;
    const res = await fetch(url, { headers });
    if (!res.ok) throw new Error(`staticsearch: GET ${url} failed: HTTP ${res.status}`);
    if (ranged && res.status !== 206) {
      // A server that ignores Range would send the whole file, which for docs.parquet
      // is the entire dataset: refuse rather than download it.
      await res.body?.cancel();
      throw new Error(
        `staticsearch: ${url} must be served with HTTP Range support (expected 206, got ${res.status})`,
      );
    }
    return new Uint8Array(await res.arrayBuffer());
  }
}

/** Inflate one deflate-raw stream with the platform's DecompressionStream. */
export async function inflateRaw(bytes: Uint8Array): Promise<Uint8Array> {
  const stream = new Blob([bytes as Uint8Array<ArrayBuffer>])
    .stream()
    .pipeThrough(new DecompressionStream("deflate-raw"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

interface Span {
  lo: number;
  hi: number;
  bytes: Promise<Uint8Array>;
}

/**
 * One file of the index, read by byte range through a cache: a slice contained
 * in any range fetched before (or in flight) is answered from memory. Bytes are
 * charged to the meter of the operation that actually fetched them, so data a
 * prefetch already loaded costs a later query nothing.
 */
export class RangeFile {
  private spans: Span[] = [];

  constructor(
    private readonly source: ChunkSource,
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
    const bytes = this.source.read(this.subpath, lo, hi).then((b) => {
      if (b.byteLength !== hi - lo) {
        throw new Error(`${this.subpath}: asked for ${hi - lo} bytes at ${lo}, got ${b.byteLength}`);
      }
      ctx.meter.add(kind, b.byteLength);
      return b;
    });
    const span = { lo, hi, bytes };
    this.spans.push(span);
    // Never cache a failure: the next read retries.
    bytes.catch(() => {
      this.spans = this.spans.filter((s) => s !== span);
    });
    return bytes;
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
