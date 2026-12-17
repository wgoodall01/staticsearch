// A brute-force implementation of the search semantics, to check the index
// against: every record is examined, no trigrams, no planner.

import {
  codePointLength,
  MIN_TERM_LENGTH,
  matches,
  normalize,
  tierOf,
  toJsonValue,
} from "@staticsearch/web/format";
import { EAGER_COLUMNS, type FixtureRecord, LAZY_COLUMNS } from "./fixture.ts";

export interface Expected {
  id: number;
  text: string;
  tier: number;
}

export class Reference {
  /** Records with searchable text, in docid order. */
  readonly docs: FixtureRecord[];

  constructor(records: readonly FixtureRecord[]) {
    const kept = records.map((rec, i) => ({ rec, i, norm: normalize(rec.name ?? "") })).filter((x) => x.norm);
    kept.sort(
      (a, b) =>
        codePointLength(a.norm) - codePointLength(b.norm) ||
        (a.rec.name! < b.rec.name! ? -1 : a.rec.name! > b.rec.name! ? 1 : 0) ||
        a.i - b.i,
    );
    this.docs = kept.map((x) => x.rec);
  }

  /** Every match of `query`, best first. */
  search(query: string): Expected[] {
    const qn = normalize(query);
    const terms = [...new Set(qn.split(" ").filter(Boolean))];
    if (!terms.some((t) => Array.from(t).length >= MIN_TERM_LENGTH)) return [];
    const out: (Expected & { docid: number })[] = [];
    this.docs.forEach((rec, docid) => {
      const norm = normalize(rec.name!);
      if (matches(norm, terms))
        out.push({ id: rec.id, text: rec.name!, tier: tierOf(norm, qn, terms), docid });
    });
    out.sort((a, b) => a.tier - b.tier || a.docid - b.docid);
    return out.map(({ id, text, tier }) => ({ id, text, tier }));
  }
}

/** The row a search should return for a record (JSON-packed values). */
export function expectedRow(rec: FixtureRecord, complete: boolean): Record<string, unknown> {
  const row: Record<string, unknown> = {};
  const all = rec as unknown as Record<string, unknown>;
  for (const c of EAGER_COLUMNS) row[c] = toJsonValue(all[c]);
  if (complete) for (const c of LAZY_COLUMNS) row[c] = toJsonValue(all[c]);
  return row;
}
