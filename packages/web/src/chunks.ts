// How the engine gets bytes: one function, GetChunk. Everything the engine
// reads goes through it. `fetchChunks` is the default implementation (HTTP Range
// requests); callers can supply their own.

/** A byte range of one index file: `lo` inclusive, `hi` exclusive; omitted means file start / end. */
export interface ChunkRequest {
  /** Path of the file relative to the index prefix, e.g. "postings.bin". */
  subpath: string;
  range: { lo?: number; hi?: number };
}

/** Supplies index bytes. Must return exactly the requested bytes. */
export type GetChunk = (
  request: ChunkRequest,
) => Promise<Uint8Array | ArrayBuffer> | Uint8Array | ArrayBuffer;

/**
 * The default GetChunk: `fetch` each file under `baseUrl` (a directory URL),
 * with an HTTP Range header for byte ranges. `init` is passed to every fetch
 * (headers, credentials, ...); its Range header is overridden.
 *
 * Ranged requests default to `cache: "no-store"`. Chrome's HTTP cache lets one
 * request per URL proceed at a time, so concurrent ranges of one file (the
 * engine reads many) would wait for each other, one round trip each; and the
 * engine keeps what it reads in memory anyway. `init.cache` overrides this.
 *
 * A server that ignores Range would send whole files (for docs, the entire
 * dataset), so a non-206 reply to a ranged request is an error.
 */
export function fetchChunks(baseUrl: string | URL, init: RequestInit = {}): GetChunk {
  const base = new URL(baseUrl);
  if (!base.pathname.endsWith("/")) base.pathname += "/";
  return async ({ subpath, range: { lo, hi } }) => {
    const url = new URL(subpath, base).href;
    const ranged = lo !== undefined || hi !== undefined;
    const headers = new Headers(init.headers);
    if (ranged) headers.set("Range", `bytes=${lo ?? 0}-${hi === undefined ? "" : hi - 1}`);
    const res = await fetch(url, { ...(ranged && { cache: "no-store" as const }), ...init, headers });
    if (!res.ok) throw new Error(`staticsearch: GET ${url} failed: HTTP ${res.status}`);
    if (ranged && res.status !== 206) {
      await res.body?.cancel();
      throw new Error(
        `staticsearch: ${url} must be served with HTTP Range support (expected 206, got ${res.status})`,
      );
    }
    return new Uint8Array(await res.arrayBuffer());
  };
}

/** A GetChunk result as a Uint8Array (no copy when it already is one). */
export function asBytes(data: Uint8Array | ArrayBuffer): Uint8Array {
  return data instanceof Uint8Array ? data : new Uint8Array(data);
}
