/**
 * The on-disk index format, shared by the builder (`@staticsearch/cli`) and the
 * search engine. Everything here must behave identically on both sides: the
 * builder tokenizes and hashes documents with these functions, and the engine
 * tokenizes queries and checks names with the same ones.
 *
 * An index is a directory (a URL prefix, once deployed) with five files:
 *
 *   index.json            {@link IndexManifest}: counts, file sizes, columns,
 *                         sketch parameters, build info.
 *   postings.idx.parquet  (trigram STRING, byte_offset INT32|INT64), sorted by
 *                         trigram, plus a final sentinel row (trigram NULL,
 *                         byte_offset = size of postings.bin). Row N's posting
 *                         list is postings.bin bytes [offset N, offset N+1).
 *   postings.bin          every posting list, concatenated. Each list is its own
 *                         deflate-raw stream of delta-varint docids.
 *   postings.sketch.bin   fixed stride: row N's bottom-k sketch, the k smallest
 *                         fmix32(docid) hashes of its list (uint32 LE, ascending,
 *                         padded with 0xFFFFFFFF).
 *   docs.parquet          one row per document, row number == docid: the indexed
 *                         text, plus the other columns packed as JSON. Small pages
 *                         and an offset index, so reading a row costs one page.
 */

/** Version tag written to and checked in index.json. */
export const FORMAT = "staticsearch/1";

/** Shortest term (in code points) that has trigrams, so can use the index. */
export const MIN_TERM_LENGTH = 3;

/** The contents of `index.json`. */
export interface IndexManifest {
  format: typeof FORMAT;
  /** Number of documents (= rows of docs.parquet). */
  docs: number;
  /** Number of distinct trigrams (= posting lists). */
  trigrams: number;
  /** Total number of postings over all lists. */
  postings: number;
  /** Size in bytes of every file of the index, by path relative to the prefix. */
  files: Record<IndexFile, number>;
  /** Where docs.parquet's footer (metadata + 8-byte trailer) starts and its length. */
  docsFooter: { offset: number; length: number };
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

export type IndexFile = "docs.parquet" | "postings.bin" | "postings.idx.parquet" | "postings.sketch.bin";

export const INDEX_FILES: readonly IndexFile[] = [
  "docs.parquet",
  "postings.bin",
  "postings.idx.parquet",
  "postings.sketch.bin",
];

export interface SketchParams {
  /** Hashes per sketch (k). */
  values: number;
  bytesPerValue: 4;
  /** Bytes per sketch: row N's sketch is bytes [N·stride, (N+1)·stride). */
  stride: number;
  /** Padding value when a list has fewer than k docids. */
  empty: number;
  hash: "murmur3-fmix32(docid)";
}

/**
 * Which source columns a search returns, and where docs.parquet stores them.
 * Source column names are the input's; docs.parquet has fixed column names.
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
  for (let i = 0; i < bytes.length; ) {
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
  if (v instanceof Uint8Array) return base64(v);
  if (Array.isArray(v)) return v.map(toJsonValue);
  if (typeof v === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, x] of Object.entries(v)) out[k] = toJsonValue(x);
    return out;
  }
  return v;
}

function base64(bytes: Uint8Array): string {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s);
}
