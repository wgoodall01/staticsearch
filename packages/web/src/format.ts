/**
 * The on-disk index format, shared by the builder (`@staticsearch/cli`) and the
 * search engine. Everything here must behave identically on both sides: the
 * builder tokenizes and hashes documents with these functions, and the engine
 * tokenizes queries and checks names with the same ones.
 *
 * An index is a directory (a URL prefix, once deployed):
 *
 *   index.json            {@link IndexManifest}: counts, file sizes, codecs,
 *                         columns, sketch parameters, build info.
 *   postings.idx.parquet  (trigram STRING, byte_offset INT32|INT64), sorted by
 *                         trigram, plus a final sentinel row (trigram NULL,
 *                         byte_offset = size of postings.bin). Row N's posting
 *                         list is postings.bin bytes [offset N, offset N+1).
 *   postings.bin          every posting list, concatenated. Each list is its own
 *                         compressed stream ({@link IndexManifest.postingsCodec})
 *                         of delta-varint docids.
 *   postings.sketch.bin   fixed stride: row N's bottom-k sketch, the k smallest
 *                         fmix32(docid) hashes of its list (uint32 LE, ascending,
 *                         padded with 0xFFFFFFFF). Absent when k = 0.
 *   documents             one of two stores ({@link IndexManifest.store}):
 *     docs.parquet        row number == docid: the indexed text, plus the other
 *                         columns packed as JSON. Small pages and an offset
 *                         index, so reading a row costs one page.
 *     docs[.S].bin        granules: docids [g·n, (g+1)·n) as one compressed JSON
 *     docs.idx            array per store S; docs.idx has every granule's byte
 *                         offset in every store (uint LE, one more row than
 *                         there are granules).
 */

/**
 * Version tag written to and checked in index.json. staticsearch/2 added the
 * docs store, blob codec and optional sketches to the manifest.
 */
export const FORMAT = "staticsearch/2";

/** Shortest term (in code points) that has trigrams, so can use the index. */
export const MIN_TERM_LENGTH = 3;

/** Compression of the blobs the index stores itself: posting lists, granules. */
export type BlobCodec = "deflate-raw" | "zstd";
export const BLOB_CODECS: readonly BlobCodec[] = ["deflate-raw", "zstd"];

/** The contents of `index.json`. */
export interface IndexManifest {
  format: typeof FORMAT;
  /** Number of documents. */
  docs: number;
  /** Number of distinct trigrams (= posting lists). */
  trigrams: number;
  /** Total number of postings over all lists. */
  postings: number;
  /** Size in bytes of every file of the index, by path relative to the prefix. */
  files: Record<string, number>;
  /** Compression of each posting list in postings.bin. */
  postingsCodec: BlobCodec;
  /** Where documents are stored. */
  store: DocsStoreLayout;
  sketch: SketchParams;
  tokenizer: {
    normalize: string;
    pad: string;
  };
  columns: ColumnLayout;
  build: {
    tool: string;
    seconds: number;
    at: string;
    inputs: number;
    skippedRows: number;
  };
}

export type DocsStoreLayout = ParquetStoreLayout | GranuleStoreLayout;

/** Documents in docs.parquet: columns `text`, `eager` (JSON), `lazy` (JSON). */
export interface ParquetStoreLayout {
  format: "parquet";
  file: "docs.parquet";
  /** Where the footer (metadata + 8-byte trailer) starts, and its length. */
  footer: { offset: number; length: number };
}

/**
 * Documents in granules of `granuleSize` consecutive docids, each one compressed
 * JSON array. `layout` "rows" keeps whole documents together (one store, "rows":
 * an array of row objects); "columns" splits them into stores "text" (array of
 * strings), "eager" and "lazy" (arrays of objects), so verifying a candidate
 * reads only texts.
 */
export interface GranuleStoreLayout {
  format: "granules";
  granuleSize: number;
  codec: BlobCodec;
  layout: "rows" | "columns";
  /**
   * Granule offsets, shared by the stores: row g holds granule g's byte offset in
   * each store's data file, in `stores` order, as `offsetBytes`-wide unsigned LE
   * integers; one more row than there are granules. One read finds a granule in
   * every store.
   */
  index: string;
  offsetBytes: 4 | 8;
  stores: GranuleStore[];
}

export type GranuleStoreName = "rows" | "text" | "eager" | "lazy";

export interface GranuleStore {
  name: GranuleStoreName;
  /** The granules, concatenated. */
  data: string;
  /** A dictionary the granules were compressed with. */
  dictionary?: GranuleDictionary;
}

/**
 * A compression dictionary, as the start of a `codec` stream whose content is
 * the dictionary and which ends at a flush. Every granule's bytes continue that
 * stream: decompress prefix + granule, then drop the first `bytes` bytes. This
 * needs no dictionary support from the decoder. For deflate-raw the prefix is
 * the dictionary itself in stored (uncompressed) blocks; for zstd it's the
 * encoder's output, since zstd blocks can depend on how earlier ones were coded.
 */
export interface GranuleDictionary {
  /** Dictionary length, uncompressed. */
  bytes: number;
  /** The stream prefix, base64. */
  prefix: string;
}

export interface SketchParams {
  /** Hashes per sketch (k). 0: no sketches (the planner fetches only each term's rarest list). */
  values: number;
  bytesPerValue: 4;
  /** Bytes per sketch: row N's sketch is bytes [N·stride, (N+1)·stride). */
  stride: number;
  /** Padding value when a list has fewer than k docids. */
  empty: number;
  hash: "murmur3-fmix32(docid)";
}

/**
 * Which source columns a search returns. Source column names are the input's;
 * the stores have fixed column names.
 */
export interface ColumnLayout {
  /** The indexed (searchable) source column. Stored as the STRING column `text`. */
  text: string;
  /**
   * Source columns returned with the first results, in order. Always starts with
   * `text`. The others are packed into the JSON column `eager`.
   */
  eager: string[];
  /** Source columns loaded after the first results, packed into the JSON column `lazy`. */
  lazy: string[];
}

/** docs.parquet column names. */
export const DOCS_COLUMNS = { text: "text", eager: "eager", lazy: "lazy" } as const;

/** Text normalization: lowercase, every run of non-letters/digits → one space, trimmed. */
export function normalize(s: string): string {
  return s
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, " ")
    .trim();
}

/** Distinct query terms of a normalized string. */
export function termsOf(normalized: string): string[] {
  return [...new Set(normalized.split(" ").filter(Boolean))];
}

/** Code-point length of a string. */
export function codePointLength(s: string): number {
  let n = 0;
  for (const _ of s) n++;
  return n;
}

/**
 * Distinct code-point trigrams of a string, in order of first appearance.
 * Documents are indexed by the trigrams of `" " + normalize(text) + " "`, so word
 * boundaries are trigrams too (" cr" = a word starting "cr").
 */
export function trigrams(s: string): string[] {
  const cps = Array.from(s);
  const out = new Set<string>();
  for (let i = 0; i + 3 <= cps.length; i++) out.add(cps[i]! + cps[i + 1]! + cps[i + 2]!);
  return [...out];
}

/** The padded form of a normalized string that documents are indexed by. */
export function padded(normalized: string): string {
  return ` ${normalized} `;
}

/** murmur3's 32-bit finalizer: the docid hash used by sketches. */
export function fmix32(h: number): number {
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  h ^= h >>> 16;
  return h >>> 0;
}

/** The k smallest fmix32 hashes of some docids, ascending. */
export function bottomK(ids: Iterable<number>, k: number): number[] {
  const out: number[] = [];
  for (const id of ids) {
    const h = fmix32(id);
    if (out.length === k && h >= out[k - 1]!) continue;
    let i = out.length < k ? out.length : k - 1;
    while (i > 0 && out[i - 1]! > h) {
      out[i] = out[i - 1]!;
      i--;
    }
    out[i] = h;
  }
  return out;
}

/** LEB128 varints of the gaps of a sorted docid list (the first gap is from 0). */
export function encodeDeltaVarint(ids: ArrayLike<number>): Uint8Array {
  const out = new Uint8Array(ids.length * 5);
  let o = 0;
  let prev = 0;
  for (let i = 0; i < ids.length; i++) {
    const id = ids[i]!;
    let d = id - prev;
    prev = id;
    while (d >= 0x80) {
      out[o++] = (d & 0x7f) | 0x80;
      d >>>= 7;
    }
    out[o++] = d;
  }
  return out.subarray(0, o);
}

/** Inverse of {@link encodeDeltaVarint}. */
export function decodeDeltaVarint(bytes: Uint8Array): Uint32Array {
  // Every varint is at least one byte, so the byte count bounds the id count.
  const out = new Uint32Array(bytes.length);
  let n = 0;
  let prev = 0;
  for (let i = 0; i < bytes.length;) {
    let d = 0;
    let shift = 0;
    let b: number;
    do {
      if (i >= bytes.length) throw new Error("truncated varint in posting list");
      b = bytes[i++]!;
      d += (b & 0x7f) * 2 ** shift;
      shift += 7;
    } while (b & 0x80);
    prev += d;
    out[n++] = prev;
  }
  return out.subarray(0, n);
}

// ------------------------------------------------------------------ match tiers

/**
 * How well a document matches a query, best first. Every result contains every
 * query term as a substring of its normalized text; tiers rank how. With the
 * padded text p = " " + normalize(text) + " " and normalized query q:
 *
 *   0 "phrase"        p contains " q "      (the whole query, as whole words)
 *   1 "phrase-start"  p contains " q"       (the last word may be unfinished)
 *   2 "word-starts"   every term starts a word, in any order
 *   3 "substring"     anything else
 */
export const MATCH_KINDS = ["phrase", "phrase-start", "word-starts", "substring"] as const;
export type MatchKind = (typeof MATCH_KINDS)[number];
export type MatchTier = 0 | 1 | 2 | 3;
export const LAST_TIER: MatchTier = 3;

/** Whether normalized text matches (contains every term). */
export function matches(norm: string, terms: readonly string[]): boolean {
  return terms.every((t) => norm.includes(t));
}

/** Exact tier of a matching normalized text. */
export function tierOf(norm: string, qn: string, terms: readonly string[]): MatchTier {
  const p = padded(norm);
  if (p.includes(` ${qn} `)) return 0;
  if (p.includes(` ${qn}`)) return 1;
  if (terms.every((t) => p.includes(` ${t}`))) return 2;
  return 3;
}

/**
 * The boundary trigrams (those containing a space) each tier needs, with
 * `level`: the worst tier that still needs it. A document whose padded text
 * lacks a level-L trigram can't rank better than tier L + 1.
 */
export function boundaryTrigrams(qn: string, terms: readonly string[]): { tri: string; level: MatchTier }[] {
  const level = new Map<string, MatchTier>();
  const need = (s: string, L: MatchTier) => {
    for (const t of trigrams(s)) {
      if (!t.includes(" ")) continue;
      const cur = level.get(t);
      if (cur === undefined || cur < L) level.set(t, L);
    }
  };
  need(` ${qn} `, 0);
  need(` ${qn}`, 1);
  for (const t of terms) need(` ${t}`, 2);
  return [...level].map(([tri, L]) => ({ tri, level: L }));
}

// ------------------------------------------------------------------ JSON packing

/**
 * How the builder turns a Parquet value into JSON for the packed `eager`/`lazy`
 * columns: bigint → number when it is a safe integer, otherwise a decimal
 * string; Date → ISO 8601 string; bytes → base64 string; NaN/±Infinity → null.
 */
export function toJsonValue(v: unknown): unknown {
  if (v === null || v === undefined) return null;
  if (typeof v === "bigint") {
    return v >= BigInt(Number.MIN_SAFE_INTEGER) && v <= BigInt(Number.MAX_SAFE_INTEGER)
      ? Number(v)
      : v.toString();
  }
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  if (v instanceof Date) return Number.isNaN(v.getTime()) ? null : v.toISOString();
  if (v instanceof Uint8Array) return toBase64(v);
  if (Array.isArray(v)) return v.map(toJsonValue);
  if (typeof v === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, x] of Object.entries(v)) out[k] = toJsonValue(x);
    return out;
  }
  return v;
}

/** Deflate stored blocks holding `raw`: a deflate-raw stream prefix whose content is `raw`, not final. */
export function storedDeflate(raw: Uint8Array): Uint8Array {
  const blocks = Math.max(1, Math.ceil(raw.length / 0xffff));
  const out = new Uint8Array(raw.length + 5 * blocks);
  let o = 0;
  for (let b = 0; b < blocks; b++) {
    const chunk = raw.subarray(b * 0xffff, (b + 1) * 0xffff);
    out[o++] = 0; // BFINAL = 0, BTYPE = 00 (stored), padded to the byte
    out[o++] = chunk.length & 0xff;
    out[o++] = chunk.length >> 8;
    out[o++] = ~chunk.length & 0xff;
    out[o++] = (~chunk.length >> 8) & 0xff;
    out.set(chunk, o);
    o += chunk.length;
  }
  return out;
}

/** Standard base64 of bytes (both platforms: no Buffer). */
export function toBase64(bytes: Uint8Array): string {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s);
}

export function fromBase64(s: string): Uint8Array {
  const bin = atob(s);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}
