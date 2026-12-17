// docs.parquet: one row per document, row number == docid. Rows are read one
// Parquet page at a time: a docid → (row group, page) lookup through the column
// chunk's offset index, then one range request for that page.

import { decompress as zstd } from "fzstd";
import { type FileMetaData, parquetMetadata, parquetRead, readOffsetIndex } from "hyparquet";
import { type Ctx, memo, type RangeFile } from "./io.ts";

/** Decompressors for hyparquet: SNAPPY is built in; ZSTD via fzstd. */
export const compressors = {
  ZSTD: (input: Uint8Array, outputLength: number) => zstd(input, new Uint8Array(outputLength)),
};

type PageLocation = ReturnType<typeof readOffsetIndex>["page_locations"][number];

interface Group {
  start: number;
  rows: number;
}

interface PageDir {
  /** First row (docid) of each page, then the end of the row group. */
  starts: number[];
  locations: PageLocation[];
}

interface Page {
  start: number;
  values: unknown[];
}

export class DocsFile {
  private readonly groups: Group[] = [];
  private readonly pageDirs = new Map<string, Promise<PageDir>>();
  private readonly pages = new Map<string, Promise<Page>>();

  private constructor(
    private readonly file: RangeFile,
    readonly metadata: FileMetaData,
  ) {
    let row = 0;
    for (const rg of metadata.row_groups) {
      const rows = Number(rg.num_rows);
      this.groups.push({ start: row, rows });
      row += rows;
    }
  }

  /** Read the footer (its location is in index.json, so one request). */
  static async open(
    file: RangeFile,
    footer: { offset: number; length: number },
    ctx: Ctx,
  ): Promise<DocsFile> {
    const bytes = await file.slice(footer.offset, footer.offset + footer.length, ctx, "docs:footer");
    return new DocsFile(file, parquetMetadata(bytes));
  }

  get numRows(): number {
    return Number(this.metadata.num_rows);
  }

  private groupOf(docid: number): number {
    let lo = 0;
    let hi = this.groups.length - 1;
    while (lo < hi) {
      const m = (lo + hi + 1) >> 1;
      if (this.groups[m]!.start <= docid) lo = m;
      else hi = m - 1;
    }
    return lo;
  }

  private chunk(column: string, rg: number) {
    const chunk = this.metadata.row_groups[rg]!.columns.find(
      (c) => c.meta_data?.path_in_schema[0] === column,
    );
    if (!chunk) throw new Error(`docs.parquet has no column "${column}"`);
    return chunk;
  }

  /** The page directory of one column chunk, from its offset index. */
  private pageDir(column: string, rg: number, ctx: Ctx): Promise<PageDir> {
    return memo(this.pageDirs, `${column}/${rg}`, async () => {
      const chunk = this.chunk(column, rg);
      if (chunk.offset_index_offset === undefined || chunk.offset_index_length === undefined) {
        throw new Error(`docs.parquet column "${column}" has no offset index`);
      }
      const off = Number(chunk.offset_index_offset);
      const bytes = await this.file.slice(off, off + chunk.offset_index_length, ctx, "docs:offset index");
      const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      const { page_locations: locations } = readOffsetIndex({ view, offset: 0 });
      const g = this.groups[rg]!;
      const starts = locations.map((l) => g.start + Number(l.first_row_index));
      starts.push(g.start + g.rows);
      return { starts, locations };
    });
  }

  /** Decoded values of one page of one column. */
  private page(column: string, rg: number, pageNo: number, ctx: Ctx): Promise<Page> {
    return memo(this.pages, `${column}/${rg}/${pageNo}`, async () => {
      const { starts, locations } = await this.pageDir(column, rg, ctx);
      const start = starts[pageNo]!;
      const end = starts[pageNo + 1]!;
      // Hand hyparquet the page locations so it doesn't re-read the offset index.
      const pageLocationsByGroup: Record<string, PageLocation[]>[] = this.groups.map(() => ({}));
      pageLocationsByGroup[rg]![column] = locations;
      const kind = `docs:${column}`;
      const asyncBuffer = {
        byteLength: this.file.size,
        slice: async (a: number, b?: number) => {
          const u8 = await this.file.slice(a, b ?? this.file.size, ctx, kind);
          return u8.buffer.slice(u8.byteOffset, u8.byteOffset + u8.byteLength) as ArrayBuffer;
        },
      };
      const values = await new Promise<unknown[]>((resolve, reject) => {
        parquetRead({
          file: asyncBuffer,
          metadata: this.metadata,
          compressors,
          columns: [column],
          rowStart: start,
          rowEnd: end,
          ...({ pageLocationsByGroup } as object),
          onComplete: (rows: unknown[][]) => resolve(rows.map((r) => r[0])),
        }).catch(reject);
      });
      if (values.length !== end - start) {
        throw new Error(
          `docs.parquet: page ${column}/${rg}/${pageNo} decoded ${values.length} of ${end - start} rows`,
        );
      }
      return { start, values };
    });
  }

  /** One column's values for some docids, touching only the pages that hold them. */
  async read(column: string, docids: readonly number[], ctx: Ctx): Promise<Map<number, unknown>> {
    const out = new Map<number, unknown>();
    await Promise.all(
      docids.map(async (id) => {
        if (id < 0 || id >= this.numRows) throw new RangeError(`docid ${id} out of range`);
        const rg = this.groupOf(id);
        const { starts } = await this.pageDir(column, rg, ctx);
        let lo = 0;
        let hi = starts.length - 2;
        while (lo < hi) {
          const m = (lo + hi + 1) >> 1;
          if (starts[m]! <= id) lo = m;
          else hi = m - 1;
        }
        const page = await this.page(column, rg, lo, ctx);
        out.set(id, page.values[id - page.start]);
      }),
    );
    ctx.cancel.throwIfAborted();
    return out;
  }
}
