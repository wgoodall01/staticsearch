// Decompression: everything the index compresses is zstd, decoded with fzstd.

import { decompress as zstd } from "fzstd";

/** Decompress one zstd frame (a posting list or a granule). */
export function decompress(bytes: Uint8Array): Uint8Array {
  return zstd(bytes);
}

/** Decompressors for hyparquet (the postings directory): ZSTD via fzstd. */
export const parquetCompressors = {
  ZSTD: (input: Uint8Array, outputLength: number) => zstd(input, new Uint8Array(outputLength)),
};
