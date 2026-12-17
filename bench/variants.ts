// Index builds the benchmark compares. Each is the CLI's defaults plus `args`,
// over the same input, with the same column layout (BASE_ARGS).

export const BASE_ARGS = ["--text", "NAME", "--eager", "CITY,STATE"];

export interface Variant {
  name: string;
  /** Which comparison it belongs to. */
  study: "baseline" | "sketches" | "docs store" | "granule size" | "dictionary" | "codecs" | "zstd level";
  description: string;
  args: string[];
}

export const VARIANTS: Variant[] = [
  {
    name: "baseline",
    study: "baseline",
    description: "defaults: docs.parquet (zstd 9), deflate-raw posting lists, 8-value sketches",
    args: [],
  },

  { name: "sketch-0", study: "sketches", description: "no sketches", args: ["--sketch-values", "0"] },
  { name: "sketch-4", study: "sketches", description: "4-value sketches", args: ["--sketch-values", "4"] },
  { name: "sketch-12", study: "sketches", description: "12-value sketches", args: ["--sketch-values", "12"] },

  {
    name: "granules-rows-128",
    study: "docs store",
    description: "granules of 128 whole rows, deflate-raw",
    args: ["--store", "granules", "--granule-size", "128"],
  },
  {
    name: "granules-columns-128",
    study: "docs store",
    description: "granules of 128, text / eager / lazy stored apart, deflate-raw",
    args: ["--store", "granules", "--granule-layout", "columns", "--granule-size", "128"],
  },

  ...[32, 64, 256].map((n): Variant => ({
    name: `granules-columns-${n}`,
    study: "granule size",
    description: `granules of ${n}, text / eager / lazy stored apart, deflate-raw`,
    args: ["--store", "granules", "--granule-layout", "columns", "--granule-size", String(n)],
  })),
  {
    name: "granules-rows-32",
    study: "granule size",
    description: "granules of 32 whole rows, deflate-raw",
    args: ["--store", "granules", "--granule-size", "32"],
  },

  {
    name: "granules-rows-128-dict",
    study: "dictionary",
    description: "granules of 128 rows, deflate-raw, 32 KB dictionary",
    args: ["--store", "granules", "--dictionary-size", "32768"],
  },
  {
    name: "granules-columns-128-dict",
    study: "dictionary",
    description: "granules of 128, columns apart, deflate-raw, 32 KB dictionary per store",
    args: ["--store", "granules", "--granule-layout", "columns", "--dictionary-size", "32768"],
  },
  {
    name: "granules-columns-32-dict",
    study: "dictionary",
    description: "granules of 32, columns apart, deflate-raw, 32 KB dictionary per store",
    args: [
      "--store",
      "granules",
      "--granule-layout",
      "columns",
      "--granule-size",
      "32",
      "--dictionary-size",
      "32768",
    ],
  },
  {
    name: "zstd-granules-rows-128-dict",
    study: "dictionary",
    description: "granules of 128 rows, zstd 9, 32 KB dictionary",
    args: ["--store", "granules", "--blob-codec", "zstd", "--dictionary-size", "32768"],
  },
  {
    name: "zstd-granules-rows-128-dict-112k",
    study: "dictionary",
    description: "granules of 128 rows, zstd 9, 112 KB dictionary",
    args: ["--store", "granules", "--blob-codec", "zstd", "--dictionary-size", "114688"],
  },
  {
    name: "zstd-granules-columns-128-dict",
    study: "dictionary",
    description: "granules of 128, columns apart, zstd 9, 32 KB dictionary per store",
    args: [
      "--store",
      "granules",
      "--granule-layout",
      "columns",
      "--blob-codec",
      "zstd",
      "--dictionary-size",
      "32768",
    ],
  },

  {
    name: "deflate-only",
    study: "codecs",
    description:
      "no zstd anywhere: granules of 128 rows and posting lists deflate-raw, directory uncompressed",
    args: ["--store", "granules", "--granule-size", "128", "--codec", "uncompressed"],
  },
  {
    name: "zstd-only",
    study: "codecs",
    description: "no deflate-raw anywhere: docs.parquet and posting lists zstd 9",
    args: ["--blob-codec", "zstd"],
  },
  {
    name: "zstd-only-granules",
    study: "codecs",
    description: "granules of 128 rows and posting lists, zstd 9",
    args: ["--store", "granules", "--granule-size", "128", "--blob-codec", "zstd"],
  },

  {
    name: "zstd-19",
    study: "zstd level",
    description: "docs.parquet at zstd 19",
    args: ["--zstd-level", "19"],
  },
  {
    name: "zstd-22",
    study: "zstd level",
    description: "docs.parquet at zstd 22",
    args: ["--zstd-level", "22"],
  },
  {
    name: "zstd-only-granules-19",
    study: "zstd level",
    description: "granules of 128 rows and posting lists, zstd 19",
    args: ["--store", "granules", "--granule-size", "128", "--blob-codec", "zstd", "--zstd-level", "19"],
  },
];
