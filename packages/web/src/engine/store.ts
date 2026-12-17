// Document stores: where a docid's text and returned columns are read from.
// Two formats (see format.ts): docs.parquet, read a page at a time, and
// granules, read a granule (a run of consecutive docids) at a time.

import {
  type ColumnLayout,
  fromBase64,
  type GranuleStoreLayout,
  type GranuleStoreName,
  type ParquetStoreLayout,
} from "../format.ts";
import { decompress } from "./codec.ts";
import { DocsFile } from "./docs.ts";
import { type Ctx, memo, type RangeFile } from "./io.ts";

/** The returned columns other than the indexed text. */
export type FieldPart = "eager" | "lazy";

export interface DocsStore {
  /** Indexed text of each docid. */
  texts(docids: readonly number[], ctx: Ctx): Promise<Map<number, string>>;
  /** The eager (other than text) or lazy columns of each docid, by source column name. */
  fields(part: FieldPart, docids: readonly number[], ctx: Ctx): Promise<Map<number, Record<string, unknown>>>;
}

type OpenFile = (subpath: string) => RangeFile;

/** Open the store `layout` describes; reads what it needs up front (for Parquet, the footer). */
export async function openStore(
  layout: ParquetStoreLayout | GranuleStoreLayout,
  columns: ColumnLayout,
  docs: number,
  file: OpenFile,
  ctx: Ctx,
): Promise<DocsStore> {
  switch (layout.format) {
    case "parquet": {
      const parquet = await DocsFile.open(file(layout.file), layout.footer, ctx);
      if (parquet.numRows !== docs) {
        throw new Error(`staticsearch: docs.parquet has ${parquet.numRows} rows, index.json says ${docs}`);
      }
      return new ParquetStore(parquet);
    }
    case "granules":
      return new GranuleStore(layout, columns, docs, file);
    default:
      throw new Error(
        `staticsearch: unknown docs store ${JSON.stringify((layout as { format: unknown }).format)}`,
      );
  }
}

function parseJson(v: unknown): Record<string, unknown> {
  if (typeof v !== "string" || !v) return {};
  return JSON.parse(v) as Record<string, unknown>;
}

class ParquetStore implements DocsStore {
  constructor(private readonly file: DocsFile) {}

  async texts(docids: readonly number[], ctx: Ctx): Promise<Map<number, string>> {
    const values = await this.file.read("text", docids, ctx);
    return new Map(docids.map((d) => [d, String(values.get(d) ?? "")]));
  }

  async fields(part: FieldPart, docids: readonly number[], ctx: Ctx) {
    const values = await this.file.read(part, docids, ctx);
    return new Map(docids.map((d) => [d, parseJson(values.get(d))]));
  }
}

/** docs.idx is read in aligned chunks of this size, and cached. */
const IDX_CHUNK = 1024;

/** docs.idx: every granule's offset in every store. */
class GranuleIndex {
  private readonly chunks = new Map<number, Promise<Uint8Array>>();
  /** Bytes per row: one offset per store. */
  private readonly row: number;

  constructor(
    private readonly layout: GranuleStoreLayout,
    private readonly file: RangeFile,
  ) {
    this.row = layout.offsetBytes * layout.stores.length;
  }

  /** Byte offsets [lo, hi) of granule g in store number `store`. */
  async span(g: number, store: number, ctx: Ctx): Promise<[number, number]> {
    const at = g * this.row;
    const end = at + 2 * this.row;
    const bytes = new Uint8Array(2 * this.row);
    const reads: Promise<void>[] = [];
    for (let c = Math.floor(at / IDX_CHUNK); c * IDX_CHUNK < end; c++) {
      const cAt = c * IDX_CHUNK;
      const cEnd = Math.min(cAt + IDX_CHUNK, this.file.size);
      reads.push(
        memo(this.chunks, c, () => this.file.slice(cAt, cEnd, ctx, "docs:index")).then((buf) => {
          const lo = Math.max(at, cAt);
          const hi = Math.min(end, cEnd);
          bytes.set(buf.subarray(lo - cAt, hi - cAt), lo - at);
        }),
      );
    }
    await Promise.all(reads);
    const view = new DataView(bytes.buffer);
    const w = this.layout.offsetBytes;
    const get = (o: number) => (w === 4 ? view.getUint32(o, true) : Number(view.getBigUint64(o, true)));
    return [get(store * w), get(this.row + store * w)];
  }
}

/** One store's granules. */
class Granules {
  private readonly granules = new Map<number, Promise<unknown[]>>();
  private readonly kind: string;
  private readonly prefix: Uint8Array | null;

  constructor(
    private readonly layout: GranuleStoreLayout,
    private readonly index: GranuleIndex,
    /** This store's position in `layout.stores` (and in docs.idx rows). */
    private readonly position: number,
    private readonly data: RangeFile,
  ) {
    const store = layout.stores[position]!;
    this.kind = `docs:${store.name}`;
    this.prefix = store.dictionary ? fromBase64(store.dictionary.prefix) : null;
  }

  /** The decoded values of granule g: one per docid in it. */
  granule(g: number, ctx: Ctx): Promise<unknown[]> {
    return memo(this.granules, g, async () => {
      const [lo, hi] = await this.index.span(g, this.position, ctx);
      const blob = await this.data.slice(lo, hi, ctx, this.kind);
      let raw: Uint8Array;
      if (this.prefix) {
        // The granule continues a stream that starts with the dictionary.
        const joined = new Uint8Array(this.prefix.length + blob.length);
        joined.set(this.prefix);
        joined.set(blob, this.prefix.length);
        raw = (await decompress(this.layout.codec, joined)).subarray(
          this.layout.stores[this.position]!.dictionary!.bytes,
        );
      } else {
        raw = await decompress(this.layout.codec, blob);
      }
      const values = JSON.parse(new TextDecoder().decode(raw)) as unknown;
      if (!Array.isArray(values))
        throw new Error(`staticsearch: ${this.data.subpath} granule ${g} is not an array`);
      return values;
    });
  }

  /** One value per docid. */
  async read(docids: readonly number[], docs: number, ctx: Ctx): Promise<Map<number, unknown>> {
    const n = this.layout.granuleSize;
    const out = new Map<number, unknown>();
    const byGranule = new Map<number, number[]>();
    for (const d of docids) {
      if (!Number.isInteger(d) || d < 0 || d >= docs) throw new RangeError(`docid ${d} out of range`);
      const g = Math.floor(d / n);
      const list = byGranule.get(g);
      if (list) list.push(d);
      else byGranule.set(g, [d]);
    }
    await Promise.all(
      [...byGranule].map(async ([g, ids]) => {
        const values = await this.granule(g, ctx);
        for (const d of ids) out.set(d, values[d - g * n]);
      }),
    );
    ctx.cancel.throwIfAborted();
    return out;
  }
}

class GranuleStore implements DocsStore {
  private readonly stores: Partial<Record<GranuleStoreName, Granules>> = {};

  constructor(
    private readonly layout: GranuleStoreLayout,
    private readonly columns: ColumnLayout,
    private readonly docs: number,
    file: OpenFile,
  ) {
    const index = new GranuleIndex(layout, file(layout.index));
    layout.stores.forEach((st, i) => {
      this.stores[st.name] = new Granules(layout, index, i, file(st.data));
    });
  }

  private store(name: GranuleStoreName): Granules {
    const s = this.stores[name];
    if (!s) throw new Error(`staticsearch: index has no granule store "${name}"`);
    return s;
  }

  async texts(docids: readonly number[], ctx: Ctx): Promise<Map<number, string>> {
    if (this.layout.layout === "rows") {
      const rows = await this.store("rows").read(docids, this.docs, ctx);
      const key = this.columns.text;
      return new Map(docids.map((d) => [d, String((rows.get(d) as Record<string, unknown>)[key] ?? "")]));
    }
    const values = await this.store("text").read(docids, this.docs, ctx);
    return new Map(docids.map((d) => [d, String(values.get(d) ?? "")]));
  }

  async fields(part: FieldPart, docids: readonly number[], ctx: Ctx) {
    if (this.layout.layout === "rows") {
      const rows = await this.store("rows").read(docids, this.docs, ctx);
      const cols = part === "eager" ? this.columns.eager.slice(1) : this.columns.lazy;
      return new Map(
        docids.map((d) => {
          const row = rows.get(d) as Record<string, unknown>;
          return [d, Object.fromEntries(cols.map((c) => [c, row[c] ?? null]))] as const;
        }),
      );
    }
    const values = await this.store(part).read(docids, this.docs, ctx);
    return new Map(docids.map((d) => [d, (values.get(d) as Record<string, unknown> | undefined) ?? {}]));
  }
}
