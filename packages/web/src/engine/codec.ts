// Decompression of the blobs the index stores itself (posting lists, granules).
// deflate-raw uses the platform's DecompressionStream; zstd uses fzstd.

import { decompress as zstd } from "fzstd";
import type { BlobCodec } from "../format.ts";

/** Inflate one deflate-raw stream with the platform's DecompressionStream. */
export async function inflateRaw(bytes: Uint8Array): Promise<Uint8Array> {
  const stream = new Blob([bytes as Uint8Array<ArrayBuffer>])
    .stream()
    .pipeThrough(new DecompressionStream("deflate-raw"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

/** Decompress one blob written with `codec`. */
export function decompress(codec: BlobCodec, bytes: Uint8Array): Promise<Uint8Array> {
  switch (codec) {
    case "deflate-raw":
      return inflateRaw(bytes);
    case "zstd":
      return Promise.resolve(zstd(bytes));
    default:
      return Promise.reject(new Error(`staticsearch: unknown codec ${JSON.stringify(codec)}`));
  }
}

/** Decompressors for hyparquet: SNAPPY is built in; ZSTD via fzstd. */
export const parquetCompressors = {
  ZSTD: (input: Uint8Array, outputLength: number) => zstd(input, new Uint8Array(outputLength)),
};
