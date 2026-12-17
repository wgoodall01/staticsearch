// Results in (tier, docid) order, a page at a time.
//
// Each candidate starts with an optimistic tier from the tier lists fetched so
// far: missing a level-L boundary trigram means it can't beat tier L + 1, so the
// optimistic tier is a lower bound on its exact tier. Unchecked candidates are
// taken in (optimistic tier, docid) order and their texts verified in batches; a
// match gets its exact tier and waits in `ready` until no unchecked candidate
// could rank above it. So the first n results are exactly the top n, without
// verifying every candidate.
//
// Adaptive step: if most texts checked at the current tier turn out worse than
// it, and those texts show that an unfetched tier list would have ruled them
// out, the walk fetches that list (when it's cheaper than the checks it saves)
// and re-tiers what's left.

import { LAST_TIER, type MatchTier, matches, normalize, padded, tierOf } from "../format.ts";
import type { Ctx } from "./io.ts";
import { CHECK_BYTES, type Prepared, type SearchIndex } from "./search-index.ts";

export interface TierFilter {
  tri: string;
  /** Tiers ≤ level need this trigram. */
  level: MatchTier;
  bytes: number;
  /** No document has this trigram. */
  missing: boolean;
  keep?: number;
  saves?: number;
  use?: "planned" | "adaptive";
  cached?: boolean;
  list?: Uint32Array;
}

export interface CursorHit {
  docid: number;
  tier: MatchTier;
  text: string;
}

const TIER_COUNT = LAST_TIER + 1;
/** Adaptive-step limits: at most this many fetches per cursor, after this many checks at a tier. */
const MAX_REFINES = 2;
const MIN_SAMPLE = 16;

export class Cursor {
  /** Optimistic tier per candidate. */
  private readonly ot: Uint8Array;
  /** Whether each candidate's text has been checked. */
  private readonly done: Uint8Array;
  /** Per tier: unchecked candidate indexes in docid order, and the next position. */
  private buckets: number[][] = [];
  private pos: number[] = [];
  /** Per tier: verified hits waiting to be returned, in docid order. */
  private readonly ready: CursorHit[][] = Array.from({ length: TIER_COUNT }, () => []);
  private stats: { n: number; good: number; misses: string[] }[] = [];
  private refines = 0;
  /** Candidate texts checked so far. */
  checked = 0;

  constructor(
    private readonly ix: SearchIndex,
    private readonly p: Prepared,
    private readonly candidates: Uint32Array,
    readonly filters: TierFilter[],
  ) {
    this.ot = new Uint8Array(candidates.length);
    this.done = new Uint8Array(candidates.length);
    for (const f of filters) {
      if (f.missing) this.apply(new Uint32Array(0), f.level);
      else if (f.list) this.apply(f.list, f.level);
    }
    this.rebucket();
    this.resetStats();
  }

  get exhausted(): boolean {
    return !this.minUnchecked() && !this.minReady();
  }

  /** Demote every candidate not in a level-L list to at least tier L + 1. */
  private apply(list: Uint32Array, L: MatchTier): void {
    const { candidates, ot } = this;
    let j = 0;
    for (let i = 0; i < candidates.length; i++) {
      const d = candidates[i]!;
      while (j < list.length && list[j]! < d) j++;
      if (j >= list.length || list[j] !== d) ot[i] = Math.max(ot[i]!, L + 1);
    }
  }

  private rebucket(): void {
    this.buckets = Array.from({ length: TIER_COUNT }, () => []);
    for (let i = 0; i < this.candidates.length; i++) if (!this.done[i]) this.buckets[this.ot[i]!]!.push(i);
    this.pos = this.buckets.map(() => 0);
  }

  private resetStats(): void {
    this.stats = Array.from({ length: TIER_COUNT }, () => ({ n: 0, good: 0, misses: [] }));
  }

  private minUnchecked(): { T: number; docid: number } | null {
    for (let T = 0; T < TIER_COUNT; T++) {
      const b = this.buckets[T]!;
      if (this.pos[T]! < b.length) return { T, docid: this.candidates[b[this.pos[T]!]!]! };
    }
    return null;
  }

  private minReady(): { T: number; docid: number } | null {
    for (let T = 0; T < TIER_COUNT; T++) {
      const r = this.ready[T]!;
      if (r.length) return { T, docid: r[0]!.docid };
    }
    return null;
  }

  /** The next k unchecked candidates, best optimistic tier first. */
  private take(k: number): number[] {
    const out: number[] = [];
    for (let T = 0; T < TIER_COUNT && out.length < k; T++) {
      const b = this.buckets[T]!;
      while (this.pos[T]! < b.length && out.length < k) out.push(b[this.pos[T]!++]!);
    }
    return out;
  }

  /** Adaptive step at tier T. Returns true if it fetched a list. */
  private async refine(T: number, need: number, ctx: Ctx): Promise<boolean> {
    const s = this.stats[T]!;
    // The first texts checked are the shortest, where run-together words
    // ("AFOUNDATION") are most common, so precision starts out low: ask for a
    // real sample, smooth it, and want the fetch to save twice its bytes.
    if (this.refines >= MAX_REFINES || s.n < MIN_SAMPLE) return false;
    const prec = (s.good + 1) / (s.n + 2);
    if (prec > 0.6 || !s.misses.length) return false;
    const left = this.buckets[T]!.length - this.pos[T]!;
    const wasted = Math.min(left, need / Math.max(prec, 0.02)) * (1 - prec);
    let best: { f: TierFilter; gain: number } | null = null;
    for (const f of this.filters) {
      if (f.list || f.missing || f.level < T) continue;
      const ruledOut = s.misses.filter((m) => !m.includes(f.tri)).length / s.misses.length;
      const gain = ruledOut * wasted * CHECK_BYTES - 2 * f.bytes;
      if (gain > 0 && (!best || gain > best.gain)) best = { f, gain };
    }
    if (!best) return false;
    this.refines++;
    const { f } = best;
    f.use = "adaptive";
    f.cached = this.ix.isCached(f.tri);
    f.list = await this.ix.postingList(f.tri, ctx);
    this.apply(f.list, f.level);
    this.rebucket();
    this.resetStats();
    return true;
  }

  /** The next (up to) n results. */
  async page(n: number, ctx: Ctx): Promise<CursorHit[]> {
    const { qn, terms } = this.p;
    const hits: CursorHit[] = [];
    while (hits.length < n) {
      ctx.cancel.throwIfAborted();
      const u = this.minUnchecked();
      const r = this.minReady();
      if (r && (!u || r.T < u.T || (r.T === u.T && r.docid < u.docid))) {
        hits.push(this.ready[r.T]!.shift()!);
        continue;
      }
      if (!u) break;
      if (await this.refine(u.T, n - hits.length, ctx)) continue;
      // What's still needed, plus a little slack for false positives.
      const batch = this.take(n - hits.length + 4);
      const texts = await this.ix.readColumn(
        "text",
        batch.map((i) => this.candidates[i]!),
        ctx,
      );
      for (const i of batch) {
        this.done[i] = 1;
        this.checked++;
        const docid = this.candidates[i]!;
        const text = String(texts.get(docid) ?? "");
        const norm = normalize(text);
        const match = matches(norm, terms);
        const tier = match ? tierOf(norm, qn, terms) : null;
        const s = this.stats[this.ot[i]!]!;
        s.n++;
        if (tier === this.ot[i]) s.good++;
        else if (s.misses.length < 64) s.misses.push(padded(norm));
        if (tier === null) continue;
        const list = this.ready[tier]!;
        let at = list.length;
        while (at > 0 && list[at - 1]!.docid > docid) at--;
        list.splice(at, 0, { docid, tier, text });
      }
    }
    return hits;
  }
}
