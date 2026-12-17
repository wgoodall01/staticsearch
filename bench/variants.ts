// The index variants the benchmark builds: the CLI's defaults, and each tuning
// option moved away from them. Every variant indexes the same data with the
// same columns, so results must match the baseline's exactly.

export interface Variant {
  name: string;
  study: "baseline" | "sketches" | "granule size" | "zstd level";
  description: string;
  /** CLI options besides input, --out and BASE_ARGS. */
  args: string[];
}

/** The quickstart's columns: search NAME, show CITY and STATE first. */
export const BASE_ARGS = ["--text", "NAME", "--eager", "CITY,STATE"];

export const VARIANTS: Variant[] = [
  {
    name: "baseline",
    study: "baseline",
    description: "defaults: 32-row granules, zstd 9, 8-value sketches",
    args: [],
  },
  ...[4, 16].map((k): Variant => ({
    name: `sketch-${k}`,
    study: "sketches",
    description: `${k}-value sketches`,
    args: ["--sketch-values", String(k)],
  })),
  ...[16, 64, 128].map((n): Variant => ({
    name: `granules-${n}`,
    study: "granule size",
    description: `${n}-row granules`,
    args: ["--granule-size", String(n)],
  })),
  {
    name: "zstd-19",
    study: "zstd level",
    description: "zstd 19",
    args: ["--zstd-level", "19"],
  },
];
