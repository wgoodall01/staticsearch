// Build a staticsearch index from Parquet files. See @staticsearch/web/format
// for the files this writes.
//
//   1. Read the text column of every input row; drop rows whose normalized text
//      is empty; assign docids in order of (normalized length, text, input order).
//      Shorter texts are more specific matches, so docid order is relevance order
//      within a match tier.
//   2. Postings: the distinct trigrams of " " + normalize(text) + " " for every
//      document, as one compressed list per trigram, plus a sketch per list.
//   3. Docs: every other kept column, serialized as JSON into a scratch file in
//      input order, then written in docid order to the docs store: docs.parquet,
//      or granules (runs of consecutive docids, each one compressed JSON array).

import { closeSync, openSync, readSync, writeSync } from "node:fs";
import { mkdir, mkdtemp, open, rename, rm, stat, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createZstdCompress, deflateRawSync, constants as zc, zstdCompressSync } from "node:zlib";
import {
  BLOB_CODECS,
  type BlobCodec,
  bottomK,
  type ColumnLayout,
  codePointLength,
  DOCS_COLUMNS,
  encodeDeltaVarint,
  type DocsStoreLayout,
  FORMAT,
  type GranuleStore,
  type GranuleStoreLayout,
  type GranuleStoreName,
  type IndexManifest,
  normalize,
  padded,
  storedDeflate,
  toBase64,
  toJsonValue,
  trigrams,
} from "@staticsearch/web/format";
import { fileWriter, ParquetWriter, parquetWriteBuffer, schemaFromColumnData } from "hyparquet-writer";
import { type InputColumn, openInputs, readRowGroups, resolveInputs } from "./input.ts";

/** Compression of the Parquet files (docs.parquet, the postings directory). */
export type Codec = "zstd" | "snappy" | "uncompressed";
export const CODECS: readonly Codec[] = ["zstd", "snappy", "uncompressed"];

export type StoreFormat = "parquet" | "granules";
export const STORE_FORMATS: readonly StoreFormat[] = ["parquet", "granules"];
export type GranuleLayout = GranuleStoreLayout["layout"];
export const GRANULE_LAYOUTS: readonly GranuleLayout[] = ["rows", "columns"];
export { BLOB_CODECS, type BlobCodec };

export interface BuildOptions {
  /** Input Parquet files: paths or glob patterns. */
  inputs: string[];
  /** Output directory (created if missing). */
  out: string;
  /** The column to index. */
  text: string;
  /** Columns returned with the first results, besides the text column. */
  eager?: string[];
  /** Columns loaded after the first results. Default: every other column. */
  lazy?: string[];
  /** Columns to leave out of the index entirely. */
  exclude?: string[];
  /** Where documents are stored: docs.parquet, or granules of consecutive docids. */
  store?: StoreFormat;
  /** Rows per docs.parquet row group. */
  rowGroupSize?: number;
  /** Target uncompressed docs.parquet page size, in bytes. */
  pageSize?: number;
  /** Documents per granule (granule store). */
  granuleSize?: number;
  /** Granule store: whole rows together, or text / eager / lazy in separate stores. */
  granuleLayout?: GranuleLayout;
  /**
   * Granule store: train a compression dictionary of this many bytes per store
   * (0: none). At most 32768 with deflate-raw, whose window is 32 KB.
   */
  dictionarySize?: number;
  /** Compression for the Parquet files. */
  codec?: Codec;
  /** Compression for posting lists and granules. */
  blobCodec?: BlobCodec;
  /** zstd compression level (1–22) wherever zstd is used. */
  zstdLevel?: number;
  /** Hashes per posting-list sketch; 0 for no sketches. */
  sketchValues?: number;
  /** Progress messages (default: none). */
  log?: (message: string) => void;
}

export const DEFAULTS = {
  store: "parquet" as StoreFormat,
  rowGroupSize: 16384,
  pageSize: 16384,
  granuleSize: 128,
  granuleLayout: "rows" as GranuleLayout,
  dictionarySize: 0,
  codec: "zstd" as Codec,
  blobCodec: "deflate-raw" as BlobCodec,
  zstdLevel: 9,
  sketchValues: 8,
};

/** The postings directory is read whole at startup: compress it at least this hard. */
const DIRECTORY_ZSTD_LEVEL = 19;

const SKETCH_EMPTY = 0xffffffff;
const TOOL = "@staticsearch/cli";

/** Build an index; returns its manifest (also written to `out/index.json`). */
export async function buildIndex(options: BuildOptions): Promise<IndexManifest> {
  const t0 = performance.now();
  const log = options.log ?? (() => {});
  const rowGroupSize = positiveInt("rowGroupSize", options.rowGroupSize ?? DEFAULTS.rowGroupSize);
  const pageSize = positiveInt("pageSize", options.pageSize ?? DEFAULTS.pageSize);
  const granuleSize = positiveInt("granuleSize", options.granuleSize ?? DEFAULTS.granuleSize);
  const dictionarySize = options.dictionarySize ?? DEFAULTS.dictionarySize;
  if (!Number.isInteger(dictionarySize) || dictionarySize < 0)
    throw new Error(`dictionarySize must be a non-negative integer (got ${dictionarySize})`);
  const sketchValues = options.sketchValues ?? DEFAULTS.sketchValues;
  if (!Number.isInteger(sketchValues) || sketchValues < 0 || sketchValues > 64)
    throw new Error(`sketchValues must be an integer from 0 to 64 (got ${sketchValues})`);
  const zstdLevel = options.zstdLevel ?? DEFAULTS.zstdLevel;
  if (!Number.isInteger(zstdLevel) || zstdLevel < 1 || zstdLevel > 22)
    throw new Error(`zstdLevel must be an integer from 1 to 22 (got ${zstdLevel})`);
  const codec = oneOf("codec", options.codec ?? DEFAULTS.codec, CODECS);
  const blobCodec = oneOf("blobCodec", options.blobCodec ?? DEFAULTS.blobCodec, BLOB_CODECS);
  const store = oneOf("store", options.store ?? DEFAULTS.store, STORE_FORMATS);
  if (dictionarySize > 0 && (options.store ?? DEFAULTS.store) !== "granules")
    throw new Error("a dictionary is only used by the granule store (store: granules)");
  if (dictionarySize > 32768 && (options.blobCodec ?? DEFAULTS.blobCodec) === "deflate-raw")
    throw new Error(`deflate-raw can use at most a 32768-byte dictionary (got ${dictionarySize})`);
  const granuleLayout = oneOf(
    "granuleLayout",
    options.granuleLayout ?? DEFAULTS.granuleLayout,
    GRANULE_LAYOUTS,
  );

  const paths = await resolveInputs(options.inputs);
  const { files, columns } = await openInputs(paths);
  const layout = planColumns(columns, options);
  const totalRows = files.reduce((n, f) => n + f.rows, 0);
  log(`${files.length} input file${files.length === 1 ? "" : "s"}, ${totalRows.toLocaleString()} rows`);
  log(`text: ${layout.text}; eager: ${layout.eager.join(", ")}; lazy: ${layout.lazy.join(", ") || "(none)"}`);

  await mkdir(options.out, { recursive: true });
  const work = await mkdtemp(path.join(os.tmpdir(), "staticsearch-"));
  try {
    // ---- 1. texts and docid order
    const texts: string[] = [];
    const normLength: number[] = [];
    const keep: boolean[] = [];
    for (const f of files) {
      for await (const { rows } of readRowGroups(f, [layout.text])) {
        for (const [v] of rows) {
          if (v !== null && v !== undefined && typeof v !== "string") {
            throw new Error(`${f.path}: column ${layout.text} must be a string column (found ${typeof v})`);
          }
          const text = v ?? "";
          const n = normalize(text);
          texts.push(text);
          normLength.push(codePointLength(n));
          keep.push(n.length > 0);
        }
      }
    }
    const kept: number[] = [];
    for (let i = 0; i < texts.length; i++) if (keep[i]) kept.push(i);
    const order = Uint32Array.from(kept).sort(
      (a, b) => normLength[a]! - normLength[b]! || compareStrings(texts[a]!, texts[b]!) || a - b,
    );
    const docs = order.length;
    const skippedRows = texts.length - docs;
    if (!docs) throw new Error(`no row has a non-empty ${layout.text}`);
    log(
      `${docs.toLocaleString()} documents${skippedRows ? ` (${skippedRows.toLocaleString()} rows with empty text skipped)` : ""}`,
    );

    // ---- 2. postings
    // Every file is written as <name>.tmp and renamed once all are complete;
    // index.json goes last, so a reader never sees a half-built index.
    const written: string[] = [];
    const tmp = (name: string) => {
      written.push(name);
      return path.join(options.out, `${name}.tmp`);
    };
    const postings = writePostings(
      texts,
      order,
      { k: sketchValues, codec, blobCodec, zstdLevel },
      {
        bin: tmp("postings.bin"),
        sketch: sketchValues > 0 ? tmp("postings.sketch.bin") : null,
        idx: tmp("postings.idx.parquet"),
      },
    );
    log(`${postings.trigrams.toLocaleString()} trigrams, ${postings.postings.toLocaleString()} postings`);

    // ---- 3. docs
    const fields = await spillFields(files, layout, texts.length, path.join(work, "rows.bin"));
    let storeLayout: DocsStoreLayout;
    try {
      if (store === "parquet") {
        await writeParquetDocs(texts, order, fields, {
          out: tmp("docs.parquet"),
          rowGroupSize,
          pageSize,
          codec,
          zstdLevel,
        });
        storeLayout = { format: "parquet", file: "docs.parquet", footer: { offset: 0, length: 0 } };
      } else {
        storeLayout = await writeGranules(texts, order, fields, layout, tmp, {
          granuleSize,
          layout: granuleLayout,
          codec: blobCodec,
          zstdLevel,
          dictionarySize,
        });
      }
    } finally {
      fields.close();
    }

    // ---- manifest
    const sizes: Record<string, number> = {};
    for (const name of written) {
      await rename(path.join(options.out, `${name}.tmp`), path.join(options.out, name));
      sizes[name] = (await stat(path.join(options.out, name))).size;
    }
    if (storeLayout.format === "parquet") {
      storeLayout.footer = await parquetFooter(path.join(options.out, storeLayout.file));
    }
    const manifest: IndexManifest = {
      format: FORMAT,
      docs,
      trigrams: postings.trigrams,
      postings: postings.postings,
      files: sizes,
      postingsCodec: blobCodec,
      store: storeLayout,
      sketch: {
        values: sketchValues,
        bytesPerValue: 4,
        stride: sketchValues * 4,
        empty: SKETCH_EMPTY,
        hash: "murmur3-fmix32(docid)",
      },
      tokenizer: { normalize: "lowercase; runs of non-letters/digits -> one space; trim", pad: " " },
      columns: layout,
      build: {
        tool: TOOL,
        seconds: Math.round((performance.now() - t0) / 100) / 10,
        at: new Date().toISOString(),
        inputs: files.length,
        skippedRows,
      },
    };
    await writeFile(path.join(options.out, "index.json"), `${JSON.stringify(manifest, null, 2)}\n`);
    return manifest;
  } finally {
    await rm(work, { recursive: true, force: true });
  }
}

function oneOf<T extends string>(name: string, v: T, allowed: readonly T[]): T {
  if (!allowed.includes(v))
    throw new Error(`${name} must be one of ${allowed.join(", ")} (got ${JSON.stringify(v)})`);
  return v;
}

function positiveInt(name: string, v: number): number {
  if (!Number.isInteger(v) || v <= 0) throw new Error(`${name} must be a positive integer (got ${v})`);
  return v;
}

/** Code-unit order: deterministic and locale-independent. */
function compareStrings(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Decide which input columns go where. */
export function planColumns(
  columns: readonly InputColumn[],
  { text, eager = [], lazy, exclude = [] }: Pick<BuildOptions, "text" | "eager" | "lazy" | "exclude">,
): ColumnLayout {
  const names = columns.map((c) => c.name);
  const check = (what: string, list: readonly string[]) => {
    for (const c of list) {
      if (!names.includes(c))
        throw new Error(
          `${what} column ${JSON.stringify(c)} is not in the input (columns: ${names.join(", ")})`,
        );
    }
  };
  check("text", [text]);
  check("eager", eager);
  check("lazy", lazy ?? []);
  check("excluded", exclude);
  const textCol = columns.find((c) => c.name === text)!;
  if (!/^BYTE_ARRAY\/(STRING|UTF8)$/.test(textCol.type)) {
    throw new Error(`text column ${text} must be a string column (it is ${textCol.type})`);
  }
  if (exclude.includes(text)) throw new Error(`the text column ${text} can't be excluded`);
  const eagerCols = [text, ...eager.filter((c) => c !== text && !exclude.includes(c))];
  const lazyCols = (lazy ?? names).filter((c) => !eagerCols.includes(c) && !exclude.includes(c));
  const dupes = (lazy ?? []).filter((c) => eager.includes(c));
  if (dupes.length) throw new Error(`columns can't be both eager and lazy: ${dupes.join(", ")}`);
  return { text, eager: [...new Set(eagerCols)], lazy: [...new Set(lazyCols)] };
}

/** hyparquet-writer compression settings for a Parquet codec. */
function compressorsFor(codec: Codec, level: number) {
  return codec === "zstd"
    ? {
        codec: "ZSTD" as const,
        compressors: {
          ZSTD: (input: Uint8Array) =>
            new Uint8Array(zstdCompressSync(input, { params: { [zc.ZSTD_c_compressionLevel]: level } })),
        },
      }
    : { codec: codec === "snappy" ? ("SNAPPY" as const) : ("UNCOMPRESSED" as const), compressors: {} };
}

/** Compress one blob (posting list, granule). */
function compressBlob(codec: BlobCodec, level: number, input: Uint8Array): Uint8Array {
  return codec === "zstd"
    ? zstdCompressSync(input, { params: { [zc.ZSTD_c_compressionLevel]: level } })
    : deflateRawSync(input, { level: 9, memLevel: 9 });
}

// ------------------------------------------------------------------ postings

function writePostings(
  texts: readonly string[],
  order: Uint32Array,
  opts: { k: number; codec: Codec; blobCodec: BlobCodec; zstdLevel: number },
  out: { bin: string; sketch: string | null; idx: string },
): { trigrams: number; postings: number } {
  const { k } = opts;
  // Two passes over the documents: count each trigram's postings, then fill one
  // flat array (CSR layout). Docids are visited in order, so lists come out sorted.
  const ids = new Map<string, number>();
  const counts: number[] = [];
  const docTrigrams = (d: number) => trigrams(padded(normalize(texts[order[d]!]!)));
  for (let d = 0; d < order.length; d++) {
    for (const t of docTrigrams(d)) {
      let id = ids.get(t);
      if (id === undefined) {
        id = counts.length;
        ids.set(t, id);
        counts.push(0);
      }
      counts[id]!++;
    }
  }
  const start = new Float64Array(counts.length + 1);
  for (let i = 0; i < counts.length; i++) start[i + 1] = start[i]! + counts[i]!;
  const total = start[counts.length]!;
  const flat = new Uint32Array(total);
  const fill = Float64Array.from(start.subarray(0, counts.length));
  for (let d = 0; d < order.length; d++) for (const t of docTrigrams(d)) flat[fill[ids.get(t)!]!++] = d;

  const sorted = [...ids.keys()].sort(compareStrings);
  const sketch = new DataView(new ArrayBuffer(sorted.length * k * 4));
  const offsets: number[] = [];
  const fd = openSync(out.bin, "w");
  let offset = 0;
  try {
    sorted.forEach((tri, row) => {
      const id = ids.get(tri)!;
      const list = flat.subarray(start[id]!, start[id + 1]!);
      const blob = compressBlob(opts.blobCodec, opts.zstdLevel, encodeDeltaVarint(list));
      writeSync(fd, blob);
      offsets.push(offset);
      offset += blob.length;
      const hashes = bottomK(list, k);
      for (let i = 0; i < k; i++) sketch.setUint32((row * k + i) * 4, hashes[i] ?? SKETCH_EMPTY, true);
    });
  } finally {
    closeSync(fd);
  }
  offsets.push(offset);
  if (out.sketch) writeFileSyncAll(out.sketch, new Uint8Array(sketch.buffer));

  // The directory: (trigram, byte_offset) + a sentinel row closing the last list.
  // Loaded whole at startup, so it gets delta encodings (sorted strings share
  // prefixes; offsets increase) and the strongest compression: ~2.5x smaller.
  const wide = offset >= 2 ** 31;
  const delta = { encoding: "DELTA_BINARY_PACKED", nullable: false } as const;
  const idx = parquetWriteBuffer({
    ...compressorsFor(opts.codec, Math.max(opts.zstdLevel, DIRECTORY_ZSTD_LEVEL)),
    columnData: [
      {
        name: "trigram",
        data: [...sorted, null],
        type: "STRING",
        nullable: true,
        encoding: "DELTA_BYTE_ARRAY",
      },
      wide
        ? { name: "byte_offset", data: BigInt64Array.from(offsets, BigInt), type: "INT64", ...delta }
        : { name: "byte_offset", data: Int32Array.from(offsets), type: "INT32", ...delta },
    ],
    rowGroupSize: offsets.length,
    statistics: false,
  });
  writeFileSyncAll(out.idx, new Uint8Array(idx));
  return { trigrams: sorted.length, postings: total };
}

function writeFileSyncAll(file: string, bytes: Uint8Array): void {
  const fd = openSync(file, "w");
  try {
    for (let o = 0; o < bytes.length;) o += writeSync(fd, bytes, o);
  } finally {
    closeSync(fd);
  }
}

// ------------------------------------------------------------------ docs

/** JSON object of `cols`, taking values from `row` starting at index `from`. */
function packJson(cols: readonly string[], row: readonly unknown[], from: number): string {
  const o: Record<string, unknown> = {};
  for (let i = 0; i < cols.length; i++) o[cols[i]!] = toJsonValue(row[from + i]);
  return JSON.stringify(o);
}

/** A docs.parquet string column: plain-encoded (no dictionary page to fetch), no statistics. */
function docsColumn(name: string, data: string[]) {
  return { name, data, type: "STRING", nullable: false, encoding: "PLAIN", statistics: false } as const;
}

/** Each source row's packed eager and lazy columns (JSON objects), by input row number. */
interface Fields {
  eagerCols: readonly string[];
  lazyCols: readonly string[];
  eager(src: number): string;
  lazy(src: number): string;
  close(): void;
}

/**
 * Pack each input row's eager and lazy columns as JSON into a scratch file, in
 * input order: docid order is a permutation of it, so it can't be streamed.
 */
async function spillFields(
  files: Awaited<ReturnType<typeof openInputs>>["files"],
  layout: ColumnLayout,
  n: number,
  spillPath: string,
): Promise<Fields> {
  const eagerCols = layout.eager.slice(1);
  const lazyCols = layout.lazy;
  const packed = [...eagerCols, ...lazyCols];
  const enc = new TextEncoder();
  const dec = new TextDecoder();
  const at = new Float64Array(n);
  const eagerLen = new Uint32Array(n);
  const lazyLen = new Uint32Array(n);
  if (packed.length) {
    const fd = openSync(spillPath, "w");
    let buf = new Uint8Array(1 << 22);
    let used = 0;
    let written = 0;
    const flush = () => {
      for (let o = 0; o < used;) o += writeSync(fd, buf, o, used - o);
      written += used;
      used = 0;
    };
    const put = (s: string): number => {
      const need = s.length * 3;
      if (used + need > buf.length) {
        flush();
        if (need > buf.length) buf = new Uint8Array(need);
      }
      const { written: w } = enc.encodeInto(s, buf.subarray(used));
      used += w;
      return w;
    };
    let src = 0;
    try {
      for (const f of files) {
        for await (const { rows } of readRowGroups(f, packed)) {
          for (const row of rows) {
            at[src] = written + used;
            if (eagerCols.length) eagerLen[src] = put(packJson(eagerCols, row, 0));
            if (lazyCols.length) lazyLen[src] = put(packJson(lazyCols, row, eagerCols.length));
            src++;
          }
        }
      }
      flush();
    } finally {
      closeSync(fd);
    }
  }
  const spill = packed.length ? openSync(spillPath, "r") : null;
  const read = (pos: number, len: number) => {
    if (!len) return "{}";
    const b = new Uint8Array(len);
    for (let o = 0; o < len;) {
      const r = readSync(spill!, b, o, len - o, pos + o);
      if (!r) throw new Error("scratch file truncated");
      o += r;
    }
    return dec.decode(b);
  };
  return {
    eagerCols,
    lazyCols,
    eager: (src) => read(at[src]!, eagerLen[src]!),
    lazy: (src) => read(at[src]! + eagerLen[src]!, lazyLen[src]!),
    close: () => {
      if (spill !== null) closeSync(spill);
    },
  };
}

/** docs.parquet in docid order, a row group at a time. */
async function writeParquetDocs(
  texts: readonly string[],
  order: Uint32Array,
  fields: Fields,
  opts: { out: string; rowGroupSize: number; pageSize: number; codec: Codec; zstdLevel: number },
): Promise<void> {
  const writer = fileWriter(opts.out);
  let pw: ParquetWriter | null = null;
  for (let g = 0; g < order.length; g += opts.rowGroupSize) {
    const ids = order.subarray(g, Math.min(order.length, g + opts.rowGroupSize));
    const columnData = [
      docsColumn(
        DOCS_COLUMNS.text,
        Array.from(ids, (s) => texts[s]!),
      ),
    ];
    if (fields.eagerCols.length) {
      columnData.push(docsColumn(DOCS_COLUMNS.eager, Array.from(ids, fields.eager)));
    }
    if (fields.lazyCols.length) {
      columnData.push(docsColumn(DOCS_COLUMNS.lazy, Array.from(ids, fields.lazy)));
    }
    pw ??= new ParquetWriter({
      writer,
      schema: schemaFromColumnData({ columnData }),
      ...compressorsFor(opts.codec, opts.zstdLevel),
      statistics: false,
      offsetIndex: "always",
      createdBy: TOOL,
    });
    await pw.write({ columnData, rowGroupSize: ids.length, pageSize: opts.pageSize });
  }
  await pw!.finish();
}

/** The members of a JSON object's text, without braces ("" for "{}"). */
function members(json: string): string {
  return json.slice(1, -1);
}

/**
 * Granule stores in docid order. "rows": one store of row objects (text column
 * first, then eager, then lazy). "columns": a store of texts, and one each of
 * eager and lazy objects when there are such columns. One docs.idx holds every
 * granule's offset in every store.
 */
async function writeGranules(
  texts: readonly string[],
  order: Uint32Array,
  fields: Fields,
  layout: ColumnLayout,
  tmp: (name: string) => string,
  opts: {
    granuleSize: number;
    layout: GranuleLayout;
    codec: BlobCodec;
    zstdLevel: number;
    dictionarySize: number;
  },
): Promise<GranuleStoreLayout> {
  const textKey = JSON.stringify(layout.text);
  const rowJson = (s: number) => {
    const parts = [`${textKey}:${JSON.stringify(texts[s]!)}`];
    if (fields.eagerCols.length) parts.push(members(fields.eager(s)));
    if (fields.lazyCols.length) parts.push(members(fields.lazy(s)));
    return `{${parts.filter(Boolean).join(",")}}`;
  };
  const value: Partial<Record<GranuleStoreName, (s: number) => string>> =
    opts.layout === "rows"
      ? { rows: rowJson }
      : {
          text: (s) => JSON.stringify(texts[s]!),
          ...(fields.eagerCols.length && { eager: fields.eager }),
          ...(fields.lazyCols.length && { lazy: fields.lazy }),
        };
  const granules = Math.ceil(order.length / opts.granuleSize);
  const enc = new TextEncoder();
  const stores: GranuleStore[] = [];
  const offsets: number[][] = [];
  for (const [name, json] of Object.entries(value) as [GranuleStoreName, (s: number) => string][]) {
    const granule = (g: number) => {
      const ids = order.subarray(g * opts.granuleSize, Math.min(order.length, (g + 1) * opts.granuleSize));
      return enc.encode(`[${Array.from(ids, json).join(",")}]`);
    };
    const data = name === "rows" ? "docs.bin" : `docs.${name}.bin`;
    const dict =
      opts.dictionarySize > 0
        ? trainDictionary(sampleGranules(granules, opts.dictionarySize, granule), opts.dictionarySize)
        : null;
    const compressor = await granuleCompressor(opts.codec, opts.zstdLevel, dict);
    const offs: number[] = [0];
    const fd = openSync(tmp(data), "w");
    let offset = 0;
    try {
      for (let g = 0; g < granules; g++) {
        const blob = await compressor.compress(granule(g));
        for (let o = 0; o < blob.length;) o += writeSync(fd, blob, o);
        offset += blob.length;
        offs.push(offset);
      }
    } finally {
      closeSync(fd);
    }
    stores.push({
      name,
      data,
      ...(dict && { dictionary: { bytes: dict.length, prefix: toBase64(compressor.prefix!) } }),
    });
    offsets.push(offs);
  }
  const offsetBytes = offsets.some((o) => o[o.length - 1]! >= 2 ** 32) ? 8 : 4;
  const index = "docs.idx";
  const view = new DataView(new ArrayBuffer((granules + 1) * stores.length * offsetBytes));
  for (let g = 0; g <= granules; g++) {
    offsets.forEach((offs, i) => {
      const at = (g * stores.length + i) * offsetBytes;
      if (offsetBytes === 8) view.setBigUint64(at, BigInt(offs[g]!), true);
      else view.setUint32(at, offs[g]!, true);
    });
  }
  writeFileSyncAll(tmp(index), new Uint8Array(view.buffer));
  return {
    format: "granules",
    granuleSize: opts.granuleSize,
    codec: opts.codec,
    layout: opts.layout,
    index,
    offsetBytes,
    stores,
  };
}

/** About 100× the dictionary's size of granules, spread over the whole store, for training. */
function sampleGranules(
  granules: number,
  dictionarySize: number,
  granule: (g: number) => Uint8Array,
): Uint8Array[] {
  const want = Math.min(100 * dictionarySize, 16 << 20);
  const first = granule(0).length || 1;
  const step = Math.max(1, Math.floor(granules / Math.max(1, Math.ceil(want / first))));
  const out: Uint8Array[] = [];
  let bytes = 0;
  for (let g = 0; g < granules && bytes < want; g += step) {
    const b = granule(g);
    out.push(b);
    bytes += b.length;
  }
  return out;
}

/**
 * Train a raw-content dictionary: a simplified COVER (Liu et al., the algorithm
 * behind `zstd --train`). Every 8-byte substring (d-mer) is scored by how many
 * samples contain it. The samples are cut into one epoch per 256-byte segment
 * the dictionary holds; from each epoch the segment with the highest total
 * score is taken, and its d-mers' scores are zeroed so later segments cover
 * other content. The best segments go last, nearest the data that uses them.
 */
export function trainDictionary(samples: readonly Uint8Array[], size: number): Uint8Array {
  const D = 8;
  const K = 256;
  const TABLE = 1 << 22;
  const all = new Uint8Array(samples.reduce((n, s) => n + s.length, 0));
  const sampleOf = new Uint32Array(all.length);
  let o = 0;
  samples.forEach((s, i) => {
    all.set(s, o);
    sampleOf.fill(i, o, o + s.length);
    o += s.length;
  });
  if (all.length <= size) return all;
  // Hash of the d-mer starting at each position (into a table of counts).
  const n = all.length - D + 1;
  const hash = new Uint32Array(n);
  for (let i = 0; i < n; i++) {
    let h = 0x811c9dc5;
    for (let j = 0; j < D; j++) h = Math.imul(h ^ all[i + j]!, 0x01000193);
    hash[i] = (h >>> 0) & (TABLE - 1);
  }
  // Document frequency: in how many samples each d-mer appears.
  const freq = new Uint32Array(TABLE);
  const seenIn = new Int32Array(TABLE).fill(-1);
  for (let i = 0; i < n; i++) {
    const h = hash[i]!;
    if (seenIn[h] !== sampleOf[i]) {
      seenIn[h] = sampleOf[i]!;
      freq[h]!++;
    }
  }
  const segments: { score: number; at: number }[] = [];
  const epochs = Math.ceil(size / K);
  const epochLen = Math.floor(n / epochs);
  const W = K - D + 1; // d-mers per segment
  if (epochLen < K) return all.subarray(all.length - size);
  for (let e = 0; e < epochs; e++) {
    const lo = e * epochLen;
    const hi = Math.min(n, lo + epochLen) - W;
    let score = 0;
    for (let i = lo; i < lo + W; i++) score += freq[hash[i]!]!;
    let best = { score, at: lo };
    for (let i = lo + 1; i <= hi; i++) {
      score += freq[hash[i + W - 1]!]! - freq[hash[i - 1]!]!;
      if (score > best.score) best = { score, at: i };
    }
    if (best.score === 0) continue;
    segments.push(best);
    for (let i = best.at; i < best.at + W; i++) freq[hash[i]!] = 0;
  }
  segments.sort((a, b) => a.score - b.score);
  const dict = new Uint8Array(segments.length * K);
  segments.forEach((s, i) => dict.set(all.subarray(s.at, s.at + K), i * K));
  return dict.subarray(Math.max(0, dict.length - size));
}

interface GranuleCompressor {
  compress(granule: Uint8Array): Promise<Uint8Array>;
  /** With a dictionary: the stream prefix every granule continues (see GranuleDictionary). */
  prefix: Uint8Array | null;
}

/**
 * Compress granules, with or without a dictionary. With one, each granule is
 * compressed as the continuation of a stream that starts with the dictionary,
 * and only the continuation is stored. deflate-raw: a preset dictionary (zlib
 * `dictionary`), after stored blocks holding the dictionary. zstd: the
 * dictionary is compressed and flushed, then the granule; the flushed part is
 * the same every time (checked) and stored once.
 */
async function granuleCompressor(
  codec: BlobCodec,
  level: number,
  dict: Uint8Array | null,
): Promise<GranuleCompressor> {
  if (!dict) return { compress: async (g) => compressBlob(codec, level, g), prefix: null };
  if (codec === "deflate-raw") {
    return {
      compress: async (g) => deflateRawSync(g, { level: 9, memLevel: 9, dictionary: dict }),
      prefix: storedDeflate(dict),
    };
  }
  const withPrefix = (g: Uint8Array) =>
    new Promise<{ all: Uint8Array; prefix: number }>((resolve, reject) => {
      const z = createZstdCompress({ params: { [zc.ZSTD_c_compressionLevel]: level } });
      const out: Buffer[] = [];
      let prefix = 0;
      z.on("data", (c: Buffer) => out.push(c));
      z.on("error", reject);
      z.on("end", () => resolve({ all: Buffer.concat(out), prefix }));
      z.write(dict);
      z.flush(zc.ZSTD_e_flush, () => {
        prefix = out.reduce((s, b) => s + b.length, 0);
        z.end(g);
      });
    });
  const first = await withPrefix(new Uint8Array(0));
  const prefix = first.all.subarray(0, first.prefix);
  return {
    prefix,
    compress: async (g) => {
      const r = await withPrefix(g);
      if (r.prefix !== prefix.length || Buffer.compare(r.all.subarray(0, r.prefix), prefix) !== 0) {
        throw new Error("zstd dictionary prefix differs between granules");
      }
      return r.all.subarray(r.prefix);
    },
  };
}
/** Location of a Parquet file's footer: metadata + length + magic. */
async function parquetFooter(file: string): Promise<{ offset: number; length: number }> {
  const fh = await open(file, "r");
  try {
    const { size } = await fh.stat();
    const tail = new Uint8Array(8);
    await fh.read(tail, 0, 8, size - 8);
    if (new TextDecoder().decode(tail.subarray(4)) !== "PAR1") throw new Error(`${file}: not a Parquet file`);
    const length = new DataView(tail.buffer).getUint32(0, true) + 8;
    return { offset: size - length, length };
  } finally {
    await fh.close();
  }
}
