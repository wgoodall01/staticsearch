# Benchmarks

What a query costs over the network, for different index layouts, on the real
dataset: the [IRS Exempt Organizations Business Master File](https://www.irs.gov/charities-non-profits/exempt-organizations-business-master-file-extract-eo-bmf),
about 2M US nonprofits searched by `NAME`, with `CITY` and `STATE` returned with
the first results and the other 25 columns after.

Results: [RESULTS.md](RESULTS.md).

## Method

- **Queries.** 100 queries in six groups ([queries.ts](queries.ts)): well-known
  organizations, generic kinds ("church", "food bank"), places, half-typed
  prefixes ("salv", "st ju"), short terms ("zen", "4h") and rare words or misses.
- **Cold.** Every query uses a new `Index`, so nothing is cached: it pays for
  opening the index (reported separately as *open*) and then for the query.
  `limit: 20`, every column loaded.
- **Bytes** are what `getChunk` returned. HTTP headers aren't counted.
- **Round trips.** The benchmark's `getChunk` reads local files and answers each
  request after a fixed latency (30 ms). A request's depth is 1 + the depth of
  the deepest request that had completed when it was issued, so requests sent
  together share a depth. A query's depth, its *trips*, is how many sequential
  round trips it waits for: on a network, roughly trips × RTT plus transfer time.
- **Same results.** Every variant must return the same top 20 as the baseline
  for every query; the report lists any that don't.

## Variants

[variants.ts](variants.ts) lists them: the CLI's defaults, plus

| Study | Variants |
|---|---|
| Sketches | `--sketch-values 0` (none), `4`, `12` (default 8) |
| Docs store | `--store granules`: 128-row granules, whole rows or columns apart |
| Codecs | deflate-raw only (granules, uncompressed directory: no zstd decoder needed); zstd only (`--blob-codec zstd`) |
| zstd level | `--zstd-level 19` and `22` (default 9) |

## Running

```sh
bun run build
bun bench/build.ts path/to/eob.parquet   # → bench/.indexes/<variant>/ (~200 MB each; --jobs N, --force)
bun bench/run.ts                         # → bench/.results/<variant>.json (variant names to run a subset)
bun bench/report.ts                      # → bench/RESULTS.md
```

`eob.parquet` is the EO BMF's four regional CSVs as one Parquet file, e.g.
`duckdb -c "COPY (FROM 'eo*.csv') TO 'eob.parquet'"`.
