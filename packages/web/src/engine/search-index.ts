// The trigram index: posting lists, sketches, and the query planner.
//
// A query is an AND of terms; a document matches if every term is a substring
// of its normalized text. Posting lists of the terms' trigrams narrow the
// documents down to candidates, whose texts are then verified (a text with all
// of a term's trigrams doesn't necessarily contain the term). Results rank by
// (match tier, docid); docids are assigned in order of normalized text length,
// so within a tier the shortest texts come first. See cursor.ts.
//
// The planner decides which posting lists to fetch. Sketches (k hashes per list)
// estimate how much two lists overlap without fetching either, so a list is only
// fetched when the verification work it's expected to save costs more bytes
// than the list itself. An index built without sketches (k = 0) fetches each
// term's smallest list and leaves tier lists to the cursor's adaptive step.

import { parquetRead } from "hyparquet";
import { asBytes, type GetChunk } from "../chunks.ts";
import {
  boundaryTrigrams,
  decodeDeltaVarint,
  FORMAT,
  fmix32,
  type IndexManifest,
  MIN_TERM_LENGTH,
  normalize,
  termsOf,
  trigrams,
} from "../format.ts";
import type { PlannedList, QueryPlan } from "../protocol.ts";
import { decompress, parquetCompressors as compressors } from "./codec.ts";
import { Cursor, type TierFilter } from "./cursor.ts";
import { type Ctx, memo, RangeFile } from "./io.ts";
import { type DocsStore, openStore } from "./store.ts";

/**
 * Planner cost model. CHECK_BYTES: about what verifying one candidate costs when
 * candidates are scattered (≈ one docs page each). RESULTS: how many matches a
 * typical page of results needs. A list is worth fetching if the checks it saves
 * cost more than its bytes.
 */
export const CHECK_BYTES = 3 * 1024;
export const RESULTS = 20;
/** At most this many tier lists are planned up front (the walk may add more). */
const MAX_TIER_LISTS = 3;
/**
 * Sketches are read in aligned chunks of this many bytes (at least one sketch),
 * and cached. A query's trigrams are rarely neighbors in sorted order, so a
 * bigger chunk costs bytes without saving requests: one sketch per read.
 */
const SKETCH_READ_BYTES = 0;

interface DirEntry {
  row: number;
  offset: number;
  length: number;
}

interface Candidate {
  tri: string;
  bytes: number;
  keep?: number;
  saves?: number;
}

interface TermPlan {
  term: string;
  all: Candidate[];
  anchor: Candidate;
  partner?: Candidate;
  use: Candidate[];
}

export interface Prepared {
  qn: string;
  terms: string[];
  /** Terms long enough to have trigrams. */
  indexed: string[];
}

export function prepare(query: string): Prepared {
  const qn = normalize(query);
  const terms = termsOf(qn);
  return { qn, terms, indexed: terms.filter((t) => Array.from(t).length >= MIN_TERM_LENGTH) };
}

export class SearchIndex {
  private readonly lists = new Map<string, Promise<Uint32Array>>();
  private readonly sketches = new Map<string, Promise<number[]>>();

  private constructor(
    readonly manifest: IndexManifest,
    private readonly directory: Map<string, DirEntry>,
    private readonly postings: RangeFile,
    private readonly sketchFile: RangeFile | null,
    readonly docs: DocsStore,
  ) {}

  /** Load the index's metadata: index.json, the postings directory and what the docs store needs. */
  static async open(getChunk: GetChunk, ctx: Ctx): Promise<SearchIndex> {
    const json = asBytes(await getChunk({ subpath: "index.json", range: {} }));
    ctx.meter.add("index.json", json.byteLength);
    const manifest = JSON.parse(new TextDecoder().decode(json)) as IndexManifest;
    if (manifest.format !== FORMAT) {
      throw new Error(
        `staticsearch: index.json has format ${JSON.stringify(manifest.format)}, expected "${FORMAT}"`,
      );
    }
    const file = (name: string) => {
      const size = manifest.files[name];
      if (size === undefined) throw new Error(`staticsearch: index.json lists no file "${name}"`);
      return new RangeFile(getChunk, name, size);
    };
    const idxFile = file("postings.idx.parquet");
    const [directory, docs] = await Promise.all([
      idxFile.slice(0, idxFile.size, ctx, "postings directory").then(readDirectory),
      openStore(manifest.store, manifest.columns, manifest.docs, file, ctx),
    ]);
    const sketches = manifest.sketch.values > 0 ? file("postings.sketch.bin") : null;
    return new SearchIndex(manifest, directory, file("postings.bin"), sketches, docs);
  }

  /** Whether the index has posting-list sketches. */
  get sketched(): boolean {
    return this.sketchFile !== null;
  }

  has(tri: string): boolean {
    return this.directory.has(tri);
  }

  bytesOf(tri: string): number | undefined {
    return this.directory.get(tri)?.length;
  }

  isCached(tri: string): boolean {
    return this.lists.has(tri);
  }

  /** One trigram's posting list (cached, including while in flight). */
  postingList(tri: string, ctx: Ctx): Promise<Uint32Array> {
    return memo(this.lists, tri, async () => {
      const e = this.directory.get(tri);
      if (!e) throw new Error(`no posting list for ${JSON.stringify(tri)}`);
      const bytes = await this.postings.slice(e.offset, e.offset + e.length, ctx, "postings");
      return decodeDeltaVarint(await decompress(this.manifest.postingsCodec, bytes));
    });
  }

  /** One trigram's sketch: its k smallest docid hashes, ascending. */
  sketch(tri: string, ctx: Ctx): Promise<number[]> {
    const sketchFile = this.sketchFile;
    if (!sketchFile) return Promise.resolve([]);
    return memo(this.sketches, tri, async () => {
      const e = this.directory.get(tri);
      if (!e) throw new Error(`no sketch for ${JSON.stringify(tri)}`);
      const { stride, values, empty } = this.manifest.sketch;
      const chunk = Math.max(stride, SKETCH_READ_BYTES);
      const start = e.row * stride;
      const end = start + stride;
      const bytes = new Uint8Array(stride);
      const reads: Promise<void>[] = [];
      for (let c = Math.floor(start / chunk); c * chunk < end; c++) {
        const at = c * chunk;
        const chunkEnd = Math.min(at + chunk, sketchFile.size);
        reads.push(
          sketchFile.slice(at, chunkEnd, ctx, "sketches").then((buf) => {
            const lo = Math.max(start, at);
            const hi = Math.min(end, chunkEnd);
            bytes.set(buf.subarray(lo - at, hi - at), lo - start);
          }),
        );
      }
      await Promise.all(reads);
      const view = new DataView(bytes.buffer);
      const out: number[] = [];
      for (let i = 0; i < values; i++) {
        const h = view.getUint32(i * 4, true);
        if (h !== empty) out.push(h);
      }
      return out;
    });
  }

  // ---------------------------------------------------------------- estimates

  /**
   * Estimated fraction of list A's docids also in list C, from their sketches
   * (bottom-k / KMV): the k smallest hashes of A ∪ C sample the union uniformly,
   * so the share present in both estimates the Jaccard similarity J, and list
   * sizes (≈ compressed bytes) turn J into containment |A∩C|/|A|.
   */
  private estimateKeep(a: string, c: string, sa: number[], sc: number[]): number {
    const k = this.manifest.sketch.values;
    if (sa.length < k && sc.length < k) {
      // Both lists fully known: exact.
      const C = new Set(sc);
      return sa.length ? sa.filter((h) => C.has(h)).length / sa.length : 0;
    }
    const J = jaccard(sa, sc, k);
    const ratio = this.bytesOf(c)! / this.bytesOf(a)!;
    return Math.min(1, (J / (1 + J)) * (1 + ratio));
  }

  /** Cardinality of a set from its sketch (exact if the sketch isn't full). */
  private cardinality(sk: number[]): number {
    const k = this.manifest.sketch.values;
    return sk.length < k ? sk.length : ((k - 1) * 2 ** 32) / (sk[k - 1]! + 1);
  }

  /**
   * Estimated fraction of set C (sketch sc, size nc) also in B (sketch sb).
   * Uninformative (→ 1) when C is much smaller than B: their samples rarely
   * meet, and the cursor's adaptive step decides instead.
   */
  private containment(sc: number[], nc: number, sb: number[]): number {
    const k = this.manifest.sketch.values;
    if (!nc) return 0;
    if (sc.length < k && sb.length < k) {
      const B = new Set(sb);
      return sc.filter((h) => B.has(h)).length / sc.length;
    }
    const J = jaccard(sc, sb, k);
    return Math.min(1, (J / (1 + J)) * (1 + this.cardinality(sb) / nc));
  }

  // ---------------------------------------------------------------- planning

  /**
   * Which posting lists the terms need. Every term's anchor (its smallest list)
   * is fetched: skipping a whole term lets through texts lacking it, which are
   * shorter and so crowd the front of the ranking. A term's partner is the
   * trigram whose sketch predicts the smallest overlap with the anchor (ties
   * within 25% → fewer bytes), fetched only if the checks it saves outweigh its
   * bytes. Skipping a list never loses results; it only lets more false
   * positives through to verification.
   */
  private async planTerms(p: Prepared, ctx: Ctx): Promise<{ plan: TermPlan[]; missing: string | null }> {
    const plan: TermPlan[] = [];
    for (const term of p.indexed) {
      const all: Candidate[] = [];
      for (const tri of trigrams(term)) {
        const bytes = this.bytesOf(tri);
        if (bytes === undefined) return { plan: [], missing: tri };
        all.push({ tri, bytes });
      }
      all.sort((a, b) => a.bytes - b.bytes);
      plan.push({ term, all, anchor: all[0]!, use: [all[0]!] });
    }
    if (!this.sketched) return { plan, missing: null };
    const tris = [...new Set(plan.flatMap((t) => t.all.map((c) => c.tri)))];
    const sk = new Map(
      await Promise.all(tris.map(async (tri) => [tri, await this.sketch(tri, ctx)] as const)),
    );
    ctx.cancel.throwIfAborted();
    for (const t of plan) {
      const others = t.all.slice(1);
      if (!others.length) continue;
      for (const c of others)
        c.keep = this.estimateKeep(t.anchor.tri, c.tri, sk.get(t.anchor.tri)!, sk.get(c.tri)!);
      const best = Math.min(...others.map((c) => c.keep!));
      const pick = others.filter((c) => c.keep! <= best * 1.25 + 1e-9).sort((a, b) => a.bytes - b.bytes)[0]!;
      pick.saves = CHECK_BYTES * RESULTS * (1 / Math.max(pick.keep!, 1e-3) - 1);
      t.partner = pick;
      if (pick.saves > pick.bytes) t.use.push(pick);
    }
    return { plan, missing: null };
  }

  /**
   * Which tier (boundary) lists to fetch for ranking `candidates`. Any subset
   * gives exact results; a list only lets the cursor skip texts that can't
   * reach a tier. Expected checks to find RESULTS matches at a tier the list
   * needs: without it ≈ min(|C|, RESULTS / keep); with it ≈ min(RESULTS, |C|·keep).
   * Fetch if the difference × CHECK_BYTES beats its bytes. A boundary trigram no
   * document has is free: it rules out its tier for everyone.
   */
  private async planTiers(p: Prepared, candidates: Uint32Array, ctx: Ctx): Promise<TierFilter[]> {
    const filters: TierFilter[] = boundaryTrigrams(p.qn, p.terms).map(({ tri, level }) => {
      const bytes = this.bytesOf(tri);
      return bytes === undefined
        ? { tri, level, bytes: 0, missing: true }
        : { tri, level, bytes, missing: false };
    });
    if (!this.sketched) return filters;
    const nc = candidates.length;
    const sc = bottomKOfDocids(candidates, this.manifest.sketch.values);
    await Promise.all(
      filters
        .filter((f) => !f.missing)
        .map(async (f) => {
          f.keep = this.containment(sc, nc, await this.sketch(f.tri, ctx));
          f.saves =
            CHECK_BYTES *
            Math.max(0, Math.min(nc, RESULTS / Math.max(f.keep, 1e-3)) - Math.min(RESULTS, nc * f.keep));
        }),
    );
    ctx.cancel.throwIfAborted();
    const worth = filters
      .filter((f) => !f.missing && f.saves! > f.bytes)
      .sort((a, b) => b.saves! - b.bytes - (a.saves! - a.bytes));
    for (const f of worth.slice(0, MAX_TIER_LISTS)) f.use = "planned";
    return filters;
  }

  /**
   * Fetch ahead of a search what `query` will need: the sketches of all its
   * trigrams, the posting lists the planner picks, and the tier lists for the
   * resulting candidates. Cheap to call on every keystroke: what's cached or in
   * flight isn't fetched again.
   */
  async prefetch(query: string, ctx: Ctx): Promise<void> {
    const p = prepare(query);
    if (!p.indexed.length) return;
    const content = p.indexed.flatMap(trigrams);
    const boundary = boundaryTrigrams(p.qn, p.terms).map((f) => f.tri);
    if (this.sketched) {
      await Promise.all(
        [...new Set([...content, ...boundary])].filter((t) => this.has(t)).map((t) => this.sketch(t, ctx)),
      );
    }
    const { plan, missing } = await this.planTerms(p, ctx);
    if (missing) return;
    const lists = await Promise.all(plan.flatMap((t) => t.use).map((c) => this.postingList(c.tri, ctx)));
    ctx.cancel.throwIfAborted();
    const filters = await this.planTiers(p, intersect(lists), ctx);
    await Promise.all(filters.filter((f) => f.use).map((f) => this.postingList(f.tri, ctx)));
  }

  /** Plan and run the index part of a query; returns a cursor over the ranked results. */
  async search(query: string, ctx: Ctx): Promise<{ plan: QueryPlan; cursor: Cursor }> {
    const p = prepare(query);
    const plan: QueryPlan = {
      terms: p.terms,
      searchable: p.indexed.length > 0,
      missingTrigram: null,
      lists: [],
      candidates: 0,
      checked: 0,
    };
    const empty = () => ({ plan, cursor: new Cursor(this, p, new Uint32Array(0), []) });
    if (!plan.searchable) return empty();
    // The tier step needs the boundary trigrams' sketches: start them now, in
    // the same round trip as the term trigrams' sketches.
    if (this.sketched) {
      for (const f of boundaryTrigrams(p.qn, p.terms)) {
        if (this.has(f.tri)) this.sketch(f.tri, ctx).catch(() => {});
      }
    }
    const { plan: terms, missing } = await this.planTerms(p, ctx);
    if (missing) {
      plan.missingTrigram = missing;
      return empty();
    }
    const use = terms.flatMap((t) =>
      t.use.map((c, i) => ({ c, role: i === 0 ? "anchor" : "partner" }) as const),
    );
    for (const { c, role } of use)
      plan.lists.push({ trigram: c.tri, bytes: c.bytes, role, cached: this.isCached(c.tri) });
    const lists = await Promise.all(use.map(({ c }) => this.postingList(c.tri, ctx)));
    ctx.cancel.throwIfAborted();
    const candidates = intersect(lists);
    plan.candidates = candidates.length;

    const filters = await this.planTiers(p, candidates, ctx);
    await Promise.all(
      filters
        .filter((f) => f.use)
        .map(async (f) => {
          f.cached = this.isCached(f.tri);
          f.list = await this.postingList(f.tri, ctx);
        }),
    );
    ctx.cancel.throwIfAborted();
    return { plan, cursor: new Cursor(this, p, candidates, filters) };
  }

  /** Planned-list entries for the tier filters a cursor used. */
  static tierLists(filters: readonly TierFilter[]): PlannedList[] {
    return filters
      .filter((f) => f.use)
      .map((f) => ({
        trigram: f.tri,
        bytes: f.bytes,
        role: "tier",
        cached: f.cached ?? false,
        reason: f.use!,
      }));
  }
}

/** Parse postings.idx.parquet: (trigram, byte_offset) rows plus a final sentinel. */
async function readDirectory(bytes: Uint8Array): Promise<Map<string, DirEntry>> {
  const file = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
  const cols: Record<string, unknown[]> = { trigram: [], byte_offset: [] };
  await parquetRead({
    file,
    compressors,
    columns: ["trigram", "byte_offset"],
    onChunk: ({ columnName, columnData }) => {
      const out = cols[columnName]!;
      const data = columnData as ArrayLike<unknown>;
      for (let i = 0; i < data.length; i++) out.push(data[i]);
    },
  });
  const tri = cols["trigram"]!;
  const off = cols["byte_offset"]!.map(Number);
  const dir = new Map<string, DirEntry>();
  for (let i = 0; i + 1 < tri.length; i++) {
    dir.set(tri[i] as string, { row: i, offset: off[i]!, length: off[i + 1]! - off[i]! });
  }
  return dir;
}

function jaccard(a: number[], b: number[], k: number): number {
  const A = new Set(a);
  const B = new Set(b);
  const union = [...new Set([...a, ...b])].sort((x, y) => x - y).slice(0, k);
  // Smoothed (+½ shared, +1 sample): with k samples, "none shared" is weak evidence.
  return (union.filter((h) => A.has(h) && B.has(h)).length + 0.5) / (union.length + 1);
}

function bottomKOfDocids(ids: Uint32Array, k: number): number[] {
  const out: number[] = [];
  for (let n = 0; n < ids.length; n++) {
    const h = fmix32(ids[n]!);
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

function lowerBound(arr: Uint32Array, x: number, lo: number): number {
  let hi = arr.length;
  while (lo < hi) {
    const m = (lo + hi) >>> 1;
    if (arr[m]! < x) lo = m + 1;
    else hi = m;
  }
  return lo;
}

/** Intersect sorted docid lists, smallest first, binary-searching the bigger ones. */
export function intersect(lists: readonly Uint32Array[]): Uint32Array {
  if (!lists.length) return new Uint32Array(0);
  const sorted = [...lists].sort((a, b) => a.length - b.length);
  let out = sorted[0]!.slice();
  for (const other of sorted.slice(1)) {
    let n = 0;
    let lo = 0;
    for (let i = 0; i < out.length; i++) {
      const x = out[i]!;
      lo = lowerBound(other, x, lo);
      if (lo >= other.length) break;
      if (other[lo] === x) out[n++] = x;
    }
    out = out.subarray(0, n);
    if (!n) break;
  }
  return out;
}
