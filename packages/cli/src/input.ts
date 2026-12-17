// Reading the input: a set of Parquet files with one schema.

import { stat } from "node:fs/promises";
import path from "node:path";
import {
  type AsyncBuffer,
  asyncBufferFromFile,
  type FileMetaData,
  parquetMetadataAsync,
  parquetRead,
  parquetSchema,
} from "hyparquet";
import { compressors } from "hyparquet-compressors";
import { glob } from "tinyglobby";

export interface InputFile {
  path: string;
  file: AsyncBuffer;
  metadata: FileMetaData;
  rows: number;
}

export interface InputColumn {
  name: string;
  /** Physical/logical type, for messages and schema comparison. */
  type: string;
}

/** Expand each pattern (a path or a glob) into files, sorted, without duplicates. */
export async function resolveInputs(patterns: readonly string[]): Promise<string[]> {
  const out = new Set<string>();
  for (const pattern of patterns) {
    const exact = await stat(pattern).catch(() => null);
    if (exact?.isFile()) {
      out.add(path.resolve(pattern));
      continue;
    }
    const found = await glob(pattern, { absolute: true, onlyFiles: true, expandDirectories: false });
    if (!found.length) throw new Error(`no files match ${JSON.stringify(pattern)}`);
    for (const f of found.sort()) out.add(f);
  }
  return [...out];
}

function describe(el: { type?: string; converted_type?: string; logical_type?: { type: string } }): string {
  return [el.type ?? "GROUP", el.logical_type?.type ?? el.converted_type].filter(Boolean).join("/");
}

/** Open every file and check they share one schema (top-level column names and types). */
export async function openInputs(
  paths: readonly string[],
): Promise<{ files: InputFile[]; columns: InputColumn[] }> {
  if (!paths.length) throw new Error("no input files");
  const files: InputFile[] = [];
  let columns: InputColumn[] | null = null;
  for (const p of paths) {
    const file = await asyncBufferFromFile(p);
    let metadata: FileMetaData;
    try {
      metadata = await parquetMetadataAsync(file);
    } catch (e) {
      throw new Error(`${p}: not a readable Parquet file (${e instanceof Error ? e.message : String(e)})`, {
        cause: e,
      });
    }
    const cols = parquetSchema(metadata).children.map((c) => ({
      name: c.element.name,
      type: describe(c.element),
    }));
    if (!columns) columns = cols;
    else {
      const a = JSON.stringify(columns);
      const b = JSON.stringify(cols);
      if (a !== b) {
        throw new Error(
          `${p}: schema differs from ${files[0]!.path}\n  expected: ${columns.map((c) => `${c.name}:${c.type}`).join(", ")}\n  found:    ${cols.map((c) => `${c.name}:${c.type}`).join(", ")}`,
        );
      }
    }
    files.push({ path: p, file, metadata, rows: Number(metadata.num_rows) });
  }
  return { files, columns: columns! };
}

/** Read some columns of a file, one row group at a time. Rows are arrays in `columns` order. */
export async function* readRowGroups(
  input: InputFile,
  columns: readonly string[],
): AsyncGenerator<{ start: number; rows: unknown[][] }> {
  let start = 0;
  for (const rg of input.metadata.row_groups) {
    const n = Number(rg.num_rows);
    const rows = await new Promise<unknown[][]>((resolve, reject) => {
      parquetRead({
        file: input.file,
        metadata: input.metadata,
        compressors,
        columns: [...columns],
        rowStart: start,
        rowEnd: start + n,
        onComplete: (r: unknown[][]) => resolve(r),
      }).catch(reject);
    });
    yield { start, rows };
    start += n;
  }
}
