// The document store: docs.bin, granules of consecutive docids (each a zstd
// frame of a JSON array of row objects), and docs.idx, their byte offsets.
// See format.ts.

import type { ColumnLayout, DocsStoreLayout } from "../format.ts";
import { decompress } from "./codec.ts";
import { type Ctx, memo, type RangeFile } from "./io.ts";

/** docs.idx is read in aligned chunks of this size, and cached. */
const IDX_CHUNK = 1024;

export class DocsStore {
  private readonly idxChunks = new Map<number, Promise<Uint8Array>>();
  private readonly granules = new Map<number, Promise<Record<string, unknown>[]>>();

  constructor(
    private readonly layout: DocsStoreLayout,
    private readonly columns: ColumnLayout,
    private readonly docs: number,
    private readonly idx: RangeFile,
    private readonly data: RangeFile,
  ) {}

  /** Indexed text of each docid. */
  async texts(docids: readonly number[], ctx: Ctx): Promise<Map<number, string>> {
    const rows = await this.stored(docids, ctx);
    const key = this.columns.text;
    return new Map(docids.map((d) => [d, String(rows.get(d)![key] ?? "")]));
  }

  /** Each docid's row: every stored column, by name, in order (missing ones null). */
  async rows(docids: readonly number[], ctx: Ctx): Promise<Map<number, Record<string, unknown>>> {
    const rows = await this.stored(docids, ctx);
    const cols = this.columns.stored;
    return new Map(
      docids.map((d) => {
        const r = rows.get(d)!;
        return [d, Object.fromEntries(cols.map((c) => [c, r[c] ?? null]))];
      }),
    );
  }

  /** Each docid's row object as docs.bin stores it, a granule at a time. */
  private async stored(docids: readonly number[], ctx: Ctx): Promise<Map<number, Record<string, unknown>>> {
    const n = this.layout.granuleSize;
    const out = new Map<number, Record<string, unknown>>();
    const byGranule = new Map<number, number[]>();
    for (const d of docids) {
      if (!Number.isInteger(d) || d < 0 || d >= this.docs) throw new RangeError(`docid ${d} out of range`);
      const g = Math.floor(d / n);
      const list = byGranule.get(g);
      if (list) list.push(d);
      else byGranule.set(g, [d]);
    }
    await Promise.all(
      [...byGranule].map(async ([g, ids]) => {
        const rows = await this.granule(g, ctx);
        for (const d of ids) out.set(d, rows[d - g * n]!);
      }),
    );
    ctx.cancel.throwIfAborted();
    return out;
  }

  /** Granule g's rows. */
  private granule(g: number, ctx: Ctx): Promise<Record<string, unknown>[]> {
    return memo(this.granules, g, async () => {
      const [lo, hi] = await this.span(g, ctx);
      const raw = decompress(await this.data.slice(lo, hi, ctx, "docs"));
      const rows = JSON.parse(new TextDecoder().decode(raw)) as unknown;
      if (!Array.isArray(rows)) throw new Error(`staticsearch: docs.bin granule ${g} is not an array`);
      return rows as Record<string, unknown>[];
    });
  }

  /** Byte offsets [lo, hi) of granule g in docs.bin: entries g and g + 1 of docs.idx. */
  private async span(g: number, ctx: Ctx): Promise<[number, number]> {
    const w = this.layout.offsetBytes;
    const at = g * w;
    const end = at + 2 * w;
    const bytes = new Uint8Array(2 * w);
    const reads: Promise<void>[] = [];
    for (let c = Math.floor(at / IDX_CHUNK); c * IDX_CHUNK < end; c++) {
      const cAt = c * IDX_CHUNK;
      const cEnd = Math.min(cAt + IDX_CHUNK, this.idx.size);
      reads.push(
        memo(this.idxChunks, c, () => this.idx.slice(cAt, cEnd, ctx, "docs index")).then((buf) => {
          const lo = Math.max(at, cAt);
          const hi = Math.min(end, cEnd);
          bytes.set(buf.subarray(lo - cAt, hi - cAt), lo - at);
        }),
      );
    }
    await Promise.all(reads);
    const view = new DataView(bytes.buffer);
    const get = (o: number) => (w === 4 ? view.getUint32(o, true) : Number(view.getBigUint64(o, true)));
    return [get(0), get(w)];
  }
}
