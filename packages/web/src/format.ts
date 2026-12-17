/**
 * The on-disk index format, shared by the builder (`@staticsearch/cli`) and the
 * search engine. Everything here must behave identically on both sides: the
 * builder tokenizes and hashes documents with these functions, and the engine
 * tokenizes queries and checks names with the same ones.
 *
 * An index is a directory (a URL prefix, once deployed). Everything compressed
 * is a zstd frame.
 *
 *   index.json            {@link IndexManifest}: counts, file sizes, columns,
 *                         sketch parameters, build info.
 *   postings.dir          the postings directory: every trigram, sorted, and
 *                         the size of its posting list, as one zstd frame (see
 *                         {@link encodeDirectory}). Row N's posting list
 *                         follows row N-1's in postings.bin.
 *   postings.bin          every posting list, concatenated: each one zstd frame
 *                         of delta-varint docids.
 *   postings.sketch.bin   fixed stride: row N's bottom-k sketch, the k smallest
 *                         fmix32(docid) hashes of its list (uint32 LE, ascending,
 *                         padded with 0xFFFFFFFF).
 *   docs.bin              the documents in granules: docids [g·n, (g+1)·n) as
 *                         one zstd frame of a JSON array of row objects.
 *   docs.idx              every granule's byte offset in docs.bin (uint LE, one
 *                         more than there are granules).
 */

/**
 * Version tag written to and checked in index.json. staticsearch/3 replaces
 * staticsearch/2's postings.idx.parquet with postings.dir, and lists columns as
 * { text, stored }.
 */
export const FORMAT = "staticsearch/3";

/** Shortest term (in code points) that has trigrams, so can use the index. */
export const MIN_TERM_LENGTH = 3;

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
  /** How documents are stored in docs.bin. */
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

/**
 * docs.bin holds granules of `granuleSize` consecutive docids, each a zstd frame
 * of a JSON array of row objects: the {@link ColumnLayout.stored} columns by
 * name, in that order. docs.idx holds each granule's byte offset
 * in docs.bin as an `offsetBytes`-wide unsigned LE integer, plus the end.
 */
export interface DocsStoreLayout {
  granuleSize: number;
  offsetBytes: 4 | 8;
}

export interface SketchParams {
  /** Hashes per sketch (k), at least 1. */
  values: number;
  bytesPerValue: 4;
  /** Bytes per sketch: row N's sketch is bytes [N·stride, (N+1)·stride). */
  stride: number;
  /** Padding value when a list has fewer than k docids. */
  empty: number;
  hash: "murmur3-fmix32(docid)";
}

/** Which input columns the index stores, by name. */
export interface ColumnLayout {
  /** The indexed (searchable) column. */
  text: string;
  /** Every column a result's row has, in order: `text` first. */
  stored: string[];
}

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

// ------------------------------------------------------------------ postings directory

/** The postings directory: trigram N's posting list is postings.bin bytes [offsets[N], offsets[N+1]). */
export interface Directory {
  /** Sorted by UTF-16 code units. */
  trigrams: string[];
  /** One more than there are trigrams; the last is postings.bin's size. */
  offsets: Float64Array;
}

/**
 * The directory's bytes, before zstd: LEB128 varints in columns, which compress
 * better than rows. Trigrams are front-coded in UTF-16 code units (never
 * splitting a surrogate pair), so the suffixes decode as one UTF-8 string.
 *
 *   n                      trigram count
 *   shared × n             code units of trigram N shared with trigram N-1
 *   suffixLength × n       code units of trigram N after those
 *   suffixBytes            byte length of the next field
 *   suffixes               the suffixes, concatenated, as UTF-8
 *   size × n               trigram N's posting list size in bytes
 */
export function encodeDirectory(tris: readonly string[], sizes: ArrayLike<number>): Uint8Array {
  const shared: number[] = [];
  const suffixes: string[] = [];
  let prev = "";
  for (const t of tris) {
    let k = 0;
    while (k < t.length && k < prev.length && t.charCodeAt(k) === prev.charCodeAt(k)) k++;
    if (k > 0 && isHighSurrogate(t.charCodeAt(k - 1))) k--; // keep pairs whole
    shared.push(k);
    suffixes.push(t.slice(k));
    prev = t;
  }
  const text = new TextEncoder().encode(suffixes.join(""));
  const w = new VarintWriter();
  w.put(tris.length);
  for (const x of shared) w.put(x);
  for (const x of suffixes) w.put(x.length);
  w.put(text.length);
  w.bytes(text);
  for (let i = 0; i < sizes.length; i++) w.put(sizes[i]!);
  return w.finish();
}

/** Inverse of {@link encodeDirectory}. */
export function decodeDirectory(bytes: Uint8Array): Directory {
  const r = new VarintReader(bytes);
  const n = r.get();
  const shared = r.array(n);
  const suffixLength = r.array(n);
  const textBytes = r.get();
  const textAt = r.skip(textBytes);
  const text = new TextDecoder().decode(bytes.subarray(textAt, textAt + textBytes));
  const tris: string[] = [];
  let prev = "";
  for (let i = 0, at = 0; i < n; i++) {
    if (shared[i]! > prev.length) throw new Error("corrupt postings directory");
    prev = prev.slice(0, shared[i]!) + text.slice(at, at + suffixLength[i]!);
    at += suffixLength[i]!;
    tris.push(prev);
  }
  const offsets = new Float64Array(n + 1);
  for (let i = 0; i < n; i++) offsets[i + 1] = offsets[i]! + r.get();
  if (!r.done()) throw new Error("corrupt postings directory: trailing bytes");
  return { trigrams: tris, offsets };
}

function isHighSurrogate(c: number): boolean {
  return c >= 0xd800 && c <= 0xdbff;
}

class VarintWriter {
  private buf = new Uint8Array(1 << 16);
  private o = 0;

  private room(n: number): void {
    if (this.o + n <= this.buf.length) return;
    const next = new Uint8Array(Math.max(this.buf.length * 2, this.o + n));
    next.set(this.buf.subarray(0, this.o));
    this.buf = next;
  }

  put(v: number): void {
    if (!Number.isSafeInteger(v) || v < 0) throw new RangeError(`varint out of range: ${v}`);
    this.room(8);
    while (v >= 0x80) {
      this.buf[this.o++] = (v % 0x80) | 0x80;
      v = Math.floor(v / 0x80);
    }
    this.buf[this.o++] = v;
  }

  bytes(b: Uint8Array): void {
    this.room(b.length);
    this.buf.set(b, this.o);
    this.o += b.length;
  }

  finish(): Uint8Array {
    return this.buf.slice(0, this.o);
  }
}

class VarintReader {
  private i = 0;
  constructor(private readonly b: Uint8Array) {}

  get(): number {
    let v = 0;
    let scale = 1;
    let x: number;
    do {
      if (this.i >= this.b.length) throw new Error("corrupt postings directory: truncated");
      x = this.b[this.i++]!;
      v += (x & 0x7f) * scale;
      scale *= 0x80;
    } while (x & 0x80);
    return v;
  }

  array(n: number): number[] {
    const out: number[] = [];
    for (let k = 0; k < n; k++) out.push(this.get());
    return out;
  }

  /** Skip n raw bytes; returns where they start. */
  skip(n: number): number {
    const at = this.i;
    if (at + n > this.b.length) throw new Error("corrupt postings directory: truncated");
    this.i += n;
    return at;
  }

  done(): boolean {
    return this.i === this.b.length;
  }
}

// ------------------------------------------------------------------ posting lists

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
 * How the builder turns an input value into JSON for a stored row: bigint → number when it is a safe integer, otherwise a decimal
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

/** Standard base64 of bytes (both platforms: no Buffer). */
export function toBase64(bytes: Uint8Array): string {
  let s = "";
  for (let i = 0; i < bytes.length; i += 0x8000) s += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(s);
}
