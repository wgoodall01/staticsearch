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
//      input order, then written to docs.parquet in docid order.

import { closeSync, openSync, readSync, writeSync } from "node:fs";
import { mkdir, mkdtemp, open, rename, rm, stat, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { deflateRawSync, constants as zc, zstdCompressSync } from "node:zlib";
import {
  bottomK,
  type ColumnLayout,
  codePointLength,
  DOCS_COLUMNS,
  encodeDeltaVarint,
  FORMAT,
  type IndexFile,
  type IndexManifest,
  normalize,
  padded,
  toJsonValue,
  trigrams,
} from "@staticsearch/web/format";
import { fileWriter, ParquetWriter, parquetWriteBuffer, schemaFromColumnData } from "hyparquet-writer";
import { type InputColumn, openInputs, readRowGroups, resolveInputs } from "./input.ts";

export type Codec = "zstd" | "snappy" | "uncompressed";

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
  /** Rows per docs.parquet row group. */
  rowGroupSize?: number;
  /** Target uncompressed docs.parquet page size, in bytes. */
  pageSize?: number;
  /** Compression for the Parquet files. */
  codec?: Codec;
  /** Hashes per posting-list sketch. */
  sketchValues?: number;
  /** Progress messages (default: none). */
  log?: (message: string) => void;
}

export const DEFAULTS = {
  rowGroupSize: 16384,
  pageSize: 16384,
  codec: "zstd" as Codec,
  sketchValues: 8,
};

const SKETCH_EMPTY = 0xffffffff;
const TOOL = "@staticsearch/cli";

/** Build an index; returns its manifest (also written to `out/index.json`). */
export async function buildIndex(options: BuildOptions): Promise<IndexManifest> {
  const t0 = performance.now();
  const log = options.log ?? (() => {});
  const rowGroupSize = positiveInt("rowGroupSize", options.rowGroupSize ?? DEFAULTS.rowGroupSize);
  const pageSize = positiveInt("pageSize", options.pageSize ?? DEFAULTS.pageSize);
  const sketchValues = positiveInt("sketchValues", options.sketchValues ?? DEFAULTS.sketchValues);
  const codec = options.codec ?? DEFAULTS.codec;
  if (!["zstd", "snappy", "uncompressed"].includes(codec))
    throw new Error(`unknown codec ${JSON.stringify(codec)}`);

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
    const tmp = (name: IndexFile) => path.join(options.out, `${name}.tmp`);
    const postings = writePostings(texts, order, sketchValues, codec, {
      bin: tmp("postings.bin"),
      sketch: tmp("postings.sketch.bin"),
      idx: tmp("postings.idx.parquet"),
    });
    log(`${postings.trigrams.toLocaleString()} trigrams, ${postings.postings.toLocaleString()} postings`);

    // ---- 3. docs
    await writeDocs(files, layout, texts, order, {
      spill: path.join(work, "rows.bin"),
      out: tmp("docs.parquet"),
      rowGroupSize,
      pageSize,
      codec,
    });

    // ---- manifest
    const sizes = {} as Record<IndexFile, number>;
    for (const name of [
      "docs.parquet",
      "postings.bin",
      "postings.idx.parquet",
      "postings.sketch.bin",
    ] as const) {
      await rename(tmp(name), path.join(options.out, name));
      sizes[name] = (await stat(path.join(options.out, name))).size;
    }
    const manifest: IndexManifest = {
      format: FORMAT,
      docs,
      trigrams: postings.trigrams,
      postings: postings.postings,
      files: sizes,
      docsFooter: await parquetFooter(path.join(options.out, "docs.parquet")),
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

function compressorsFor(codec: Codec, level = 9) {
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

// ------------------------------------------------------------------ postings

function writePostings(
  texts: readonly string[],
  order: Uint32Array,
  k: number,
  codec: Codec,
  out: { bin: string; sketch: string; idx: string },
): { trigrams: number; postings: number } {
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
      const blob = deflateRawSync(encodeDeltaVarint(list), { level: 9, memLevel: 9 });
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
  writeFileSyncAll(out.sketch, new Uint8Array(sketch.buffer));

  // The directory: (trigram, byte_offset) + a sentinel row closing the last list.
  // Loaded whole at startup, so it gets delta encodings (sorted strings share
  // prefixes; offsets increase) and the strongest compression: ~2.5x smaller.
  const wide = offset >= 2 ** 31;
  const delta = { encoding: "DELTA_BINARY_PACKED", nullable: false } as const;
  const idx = parquetWriteBuffer({
    ...compressorsFor(codec, 19),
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

async function writeDocs(
  files: Awaited<ReturnType<typeof openInputs>>["files"],
  layout: ColumnLayout,
  texts: readonly string[],
  order: Uint32Array,
  opts: { spill: string; out: string; rowGroupSize: number; pageSize: number; codec: Codec },
): Promise<void> {
  const eagerCols = layout.eager.slice(1);
  const lazyCols = layout.lazy;
  const packed = [...eagerCols, ...lazyCols];
  const enc = new TextEncoder();
  const dec = new TextDecoder();

  // Pass over the inputs: pack each row's columns as JSON into a scratch file,
  // in input order (docid order is a permutation of it, so it can't be streamed).
  const n = texts.length;
  const at = new Float64Array(n);
  const eagerLen = new Uint32Array(n);
  const lazyLen = new Uint32Array(n);
  if (packed.length) {
    const fd = openSync(opts.spill, "w");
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

  // Write docs.parquet in docid order, a row group at a time.
  const spill = packed.length ? openSync(opts.spill, "r") : null;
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
  const writer = fileWriter(opts.out);
  let pw: ParquetWriter | null = null;
  try {
    for (let g = 0; g < order.length; g += opts.rowGroupSize) {
      const ids = order.subarray(g, Math.min(order.length, g + opts.rowGroupSize));
      const columnData = [
        docsColumn(
          DOCS_COLUMNS.text,
          Array.from(ids, (s) => texts[s]!),
        ),
      ];
      if (eagerCols.length)
        columnData.push(
          docsColumn(
            DOCS_COLUMNS.eager,
            Array.from(ids, (s) => read(at[s]!, eagerLen[s]!)),
          ),
        );
      if (lazyCols.length) {
        columnData.push(
          docsColumn(
            DOCS_COLUMNS.lazy,
            Array.from(ids, (s) => read(at[s]! + eagerLen[s]!, lazyLen[s]!)),
          ),
        );
      }
      pw ??= new ParquetWriter({
        writer,
        schema: schemaFromColumnData({ columnData }),
        ...compressorsFor(opts.codec),
        statistics: false,
        offsetIndex: "always",
        createdBy: TOOL,
      });
      await pw.write({ columnData, rowGroupSize: ids.length, pageSize: opts.pageSize });
    }
    await pw!.finish();
  } finally {
    if (spill !== null) closeSync(spill);
  }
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
