// Build a staticsearch index from Parquet files. See @staticsearch/web/format
// for the files this writes.
//
//   1. Read the text column of every input row; drop rows whose normalized text
//      is empty; assign docids in order of (normalized length, text, input order).
//      Shorter texts are more specific matches, so docid order is relevance order
//      within a match tier.
//   2. Postings: the distinct trigrams of " " + normalize(text) + " " for every
//      document, as one zstd frame per trigram, plus a sketch per list.
//   3. Docs: every other kept column, serialized as JSON into a scratch file in
//      input order, then written in docid order as granules (runs of
//      consecutive docids, each a zstd frame of a JSON array of rows).

import { closeSync, openSync, readSync, writeSync } from "node:fs";
import { mkdir, mkdtemp, rename, rm, stat, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { constants as zc, zstdCompressSync } from "node:zlib";
import {
  bottomK,
  type ColumnLayout,
  codePointLength,
  encodeDeltaVarint,
  type DocsStoreLayout,
  FORMAT,
  type IndexManifest,
  normalize,
  padded,
  toJsonValue,
  trigrams,
} from "@staticsearch/web/format";
import { parquetWriteBuffer } from "hyparquet-writer";
import { type InputColumn, openInputs, readRowGroups, resolveInputs } from "./input.ts";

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
  /** Documents per granule of docs.bin. */
  granuleSize?: number;
  /** zstd compression level (1–22) of posting lists and granules. */
  zstdLevel?: number;
  /** Hashes per posting-list sketch (1–64). */
  sketchValues?: number;
  /** Progress messages (default: none). */
  log?: (message: string) => void;
}

export const DEFAULTS = {
  granuleSize: 32,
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
  const granuleSize = positiveInt("granuleSize", options.granuleSize ?? DEFAULTS.granuleSize);
  const sketchValues = options.sketchValues ?? DEFAULTS.sketchValues;
  if (!Number.isInteger(sketchValues) || sketchValues < 1 || sketchValues > 64)
    throw new Error(`sketchValues must be an integer from 1 to 64 (got ${sketchValues})`);
  const zstdLevel = options.zstdLevel ?? DEFAULTS.zstdLevel;
  if (!Number.isInteger(zstdLevel) || zstdLevel < 1 || zstdLevel > 22)
    throw new Error(`zstdLevel must be an integer from 1 to 22 (got ${zstdLevel})`);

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
      { k: sketchValues, zstdLevel },
      { bin: tmp("postings.bin"), sketch: tmp("postings.sketch.bin"), idx: tmp("postings.idx.parquet") },
    );
    log(`${postings.trigrams.toLocaleString()} trigrams, ${postings.postings.toLocaleString()} postings`);

    // ---- 3. docs
    const fields = await spillFields(files, layout, texts.length, path.join(work, "rows.bin"));
    let storeLayout: DocsStoreLayout;
    try {
      storeLayout = writeDocs(
        texts,
        order,
        fields,
        layout,
        { granuleSize, zstdLevel },
        {
          bin: tmp("docs.bin"),
          idx: tmp("docs.idx"),
        },
      );
    } finally {
      fields.close();
    }

    // ---- manifest
    const sizes: Record<string, number> = {};
    for (const name of written) {
      await rename(path.join(options.out, `${name}.tmp`), path.join(options.out, name));
      sizes[name] = (await stat(path.join(options.out, name))).size;
    }
    const manifest: IndexManifest = {
      format: FORMAT,
      docs,
      trigrams: postings.trigrams,
      postings: postings.postings,
      files: sizes,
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

/** One zstd frame. */
function zstd(input: Uint8Array, level: number): Uint8Array {
  return zstdCompressSync(input, { params: { [zc.ZSTD_c_compressionLevel]: level } });
}

// ------------------------------------------------------------------ postings

function writePostings(
  texts: readonly string[],
  order: Uint32Array,
  opts: { k: number; zstdLevel: number },
  out: { bin: string; sketch: string; idx: string },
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
      const blob = zstd(encodeDeltaVarint(list), opts.zstdLevel);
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
    codec: "ZSTD",
    compressors: { ZSTD: (input: Uint8Array) => zstd(input, Math.max(opts.zstdLevel, DIRECTORY_ZSTD_LEVEL)) },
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

/**
 * Each input row's columns other than the text (eager, then lazy), as the
 * members of a JSON object without its braces ("" for none), by input row number.
 */
interface Fields {
  members(src: number): string;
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
  const packed = [...layout.eager.slice(1), ...layout.lazy];
  const enc = new TextEncoder();
  const dec = new TextDecoder();
  const at = new Float64Array(n);
  const len = new Uint32Array(n);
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
            const o: Record<string, unknown> = {};
            packed.forEach((c, i) => (o[c] = toJsonValue(row[i])));
            len[src] = put(JSON.stringify(o).slice(1, -1));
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
  return {
    members: (src) => {
      const b = new Uint8Array(len[src]!);
      for (let o = 0; o < b.length;) {
        const r = readSync(spill!, b, o, b.length - o, at[src]! + o);
        if (!r) throw new Error("scratch file truncated");
        o += r;
      }
      return dec.decode(b);
    },
    close: () => {
      if (spill !== null) closeSync(spill);
    },
  };
}

/** docs.bin (granules of rows in docid order) and docs.idx (their offsets). */
function writeDocs(
  texts: readonly string[],
  order: Uint32Array,
  fields: Fields,
  layout: ColumnLayout,
  opts: { granuleSize: number; zstdLevel: number },
  out: { bin: string; idx: string },
): DocsStoreLayout {
  const textKey = JSON.stringify(layout.text);
  const row = (s: number) => {
    const rest = fields.members(s);
    return `{${textKey}:${JSON.stringify(texts[s]!)}${rest ? `,${rest}` : ""}}`;
  };
  const granules = Math.ceil(order.length / opts.granuleSize);
  const enc = new TextEncoder();
  const offsets = [0];
  const fd = openSync(out.bin, "w");
  let offset = 0;
  try {
    for (let g = 0; g < granules; g++) {
      const ids = order.subarray(g * opts.granuleSize, Math.min(order.length, (g + 1) * opts.granuleSize));
      const blob = zstd(enc.encode(`[${Array.from(ids, row).join(",")}]`), opts.zstdLevel);
      for (let o = 0; o < blob.length;) o += writeSync(fd, blob, o);
      offset += blob.length;
      offsets.push(offset);
    }
  } finally {
    closeSync(fd);
  }
  const offsetBytes = offset >= 2 ** 32 ? 8 : 4;
  const view = new DataView(new ArrayBuffer(offsets.length * offsetBytes));
  offsets.forEach((o, g) => {
    if (offsetBytes === 8) view.setBigUint64(g * 8, BigInt(o), true);
    else view.setUint32(g * 4, o, true);
  });
  writeFileSyncAll(out.idx, new Uint8Array(view.buffer));
  return { granuleSize: opts.granuleSize, offsetBytes };
}
