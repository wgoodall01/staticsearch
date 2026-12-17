// Decompression: everything the index compresses is zstd, decoded with fzstd.

import { decompress as zstd } from "fzstd";

/** Decompress one zstd frame (a posting list, a granule, or the postings directory). */
export function decompress(bytes: Uint8Array): Uint8Array {
  return zstd(bytes);
}
