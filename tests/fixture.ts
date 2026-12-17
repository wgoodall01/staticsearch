// The synthetic test dataset: 10,000 deterministic records, generated the same
// way in every environment (the browser tests regenerate it rather than load it).

export const RECORDS = 10_000;
/** The fixture is written as this many Parquet files (the CLI reads them by glob). */
export const FILES = 3;

export interface FixtureRecord {
  id: number;
  name: string | null;
  city: string;
  state: string;
  revenue: bigint;
  score: number;
  active: boolean;
  founded: Date;
  /** Excluded from the index by the build (tests --exclude). */
  secret: string;
}

/** CLI options the fixture index is built with. */
export const BUILD_ARGS = [
  "--text",
  "name",
  "--eager",
  "city,state",
  "--exclude",
  "secret",
  "--row-group-size",
  "2048",
  "--page-size",
  "4096",
];

/**
 * More indexes of the same records, built with BUILD_ARGS plus these options:
 * every other document store, codec and sketch setting. Each must return the
 * same results as the default index. Odd granule sizes make granules straddle
 * the .idx read chunks.
 */
export const VARIANTS: Record<string, string[]> = {
  "granules-rows": ["--store", "granules", "--granule-size", "64"],
  "granules-rows-dictionary": ["--store", "granules", "--granule-size", "64", "--dictionary-size", "4096"],
  "granules-columns-zstd": [
    "--store",
    "granules",
    "--granule-layout",
    "columns",
    "--granule-size",
    "50",
    "--blob-codec",
    "zstd",
    "--zstd-level",
    "19",
    "--dictionary-size",
    "8192",
  ],
  "no-sketches": ["--sketch-values", "0"],
  "sketch-4-snappy-zstd": ["--sketch-values", "4", "--codec", "snappy", "--blob-codec", "zstd"],
};

export const EAGER_COLUMNS = ["name", "city", "state"];
export const LAZY_COLUMNS = ["id", "revenue", "score", "active", "founded"];

// Words chosen to exercise ranking: shared prefixes/suffixes ("red", "fred",
// "redwood"), run-together words ("afoundation"), short words, Unicode.
const WORDS = [
  "red",
  "cross",
  "crossing",
  "redwood",
  "fred",
  "american",
  "national",
  "habitat",
  "humanity",
  "for",
  "of",
  "the",
  "church",
  "baptist",
  "zen",
  "foundation",
  "afoundation",
  "club",
  "boys",
  "girls",
  "st",
  "jude",
  "salvation",
  "army",
  "arms",
  "harmony",
  "café",
  "naïve",
  "über",
  "日本語",
  "sea",
  "school",
  "friends",
  "library",
  "animal",
  "rescue",
  "community",
  "center",
  "first",
  "united",
  "methodist",
  "society",
  "association",
  "trust",
  "youth",
  "sports",
  "league",
  "garden",
  "historical",
  "music",
];
const SEPARATORS = [" ", " ", " ", " ", "-", " & ", ", ", ". ", " / "];
const SUFFIXES = ["", "", "", "", " INC", " INC.", " LLC", " TRUST", " FOUNDATION", " (THE)"];
const CITIES = ["Springfield", "Riverside", "Fairview", "Madison", "Georgetown", "Salem", "Clinton"];
const STATES = ["CA", "NY", "TX", "WA", "OH", "MA", "GA"];

/** mulberry32: a small deterministic PRNG. */
function rng(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function pick<T>(r: () => number, xs: readonly T[]): T {
  return xs[Math.floor(r() * xs.length)]!;
}

function caseOf(r: () => number, s: string): string {
  const x = r();
  return x < 0.6 ? s.toUpperCase() : x < 0.9 ? s.replace(/^\p{L}/u, (c) => c.toUpperCase()) : s;
}

export function generate(): FixtureRecord[] {
  const r = rng(20261217);
  const out: FixtureRecord[] = [];
  for (let id = 0; id < RECORDS; id++) {
    let name: string | null;
    const x = r();
    if (x < 0.005) name = null;
    else if (x < 0.01) name = pick(r, ["", "  ", "---", "&"]);
    else if (x < 0.02 && out.length) name = out[Math.floor(r() * out.length)]!.name; // duplicate
    else {
      const n = 1 + Math.floor(r() * r() * 6);
      const words: string[] = [];
      for (let i = 0; i < n; i++) words.push(caseOf(r, pick(r, WORDS)));
      name = words.reduce((s, w, i) => (i ? s + pick(r, SEPARATORS) + w : w), "") + pick(r, SUFFIXES);
    }
    const big = r() < 0.01;
    out.push({
      id,
      name,
      city: pick(r, CITIES),
      state: pick(r, STATES),
      revenue: big ? 2n ** 60n + BigInt(id) : BigInt(Math.floor(r() * 1e9)),
      score: Math.round(r() * 1e6) / 1e3,
      active: r() < 0.7,
      founded: new Date(
        Date.UTC(1900 + Math.floor(r() * 120), Math.floor(r() * 12), 1 + Math.floor(r() * 28)),
      ),
      secret: `s${id}`,
    });
  }
  return out;
}
