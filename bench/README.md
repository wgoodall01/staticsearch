# Benchmarks

What a query costs over the network, for different index layouts, on the real
dataset: the [IRS Exempt Organizations Business Master File](https://www.irs.gov/charities-non-profits/exempt-organizations-business-master-file-extract-eo-bmf),
about 2M US nonprofits searched by `NAME`, with `CITY` and `STATE` returned with
the first results and the other 25 columns after.

Results: [RESULTS.md](RESULTS.md); the time model checked against Chrome:
[CHROME.md](CHROME.md).

## Method

- **Queries.** 100 queries in six groups ([queries.ts](queries.ts)): well-known
  organizations, generic kinds ("church", "food bank"), places, half-typed
  prefixes ("salv", "st ju"), short terms ("zen", "4h") and rare words or misses.
- **Cold.** Every query uses a new `Index`, so nothing is cached: it pays for
  opening the index (reported separately as *open*) and then for the query.
  `limit: 20`, every column loaded.
- **Bytes** are what `getChunk` returned; **requests**, how many calls it got.
- **Round trips.** The benchmark's `getChunk` doesn't wait on a clock: it queues
  requests until none has arrived for 4 ms, then answers the whole queue from
  local files at once. Each answer is a *round*; a query's rounds are the depth
  of its request waterfall, the round trips it waits for in sequence. (This
  gives the same depth, requests and bytes for every query as answering each
  request after a fixed 30 ms, three times faster.)
- **Time** is estimated from those, not measured: each round costs its round
  trips plus its bytes, with per-request headers, over the bandwidth
  ([report.ts](report.ts) has the profiles). Per request, HTTP/1.1 sends about
  1.3 KB of headers (Chrome's for a cross-origin ranged `fetch`, written out
  in report.ts, and Cloudflare's for a cached 206, plus TCP/TLS framing) and
  runs at most 6 requests at once per host, so a round of 13 requests takes 3
  round trips; HTTP/2 sends about 250 B (HPACK) and runs them all at once.
  [chrome.ts](chrome.ts) checks the model against real Chrome with DevTools'
  Slow 4G throttling: measured times come in 0–15% under the model's.
- **Same results.** Every variant must return the same top 20 as the baseline
  for every query; the report lists any that don't.

## Variants

[variants.ts](variants.ts) lists them: the CLI's defaults, plus

| Study | Variants |
|---|---|
| Sketches | `--sketch-values 0` (none), `4`, `12` (default 8) |
| Docs store | `--store granules`: 128-row granules, whole rows or columns apart |
| Granule size | 32, 64 and 256 rows |
| Codecs | deflate-raw only (granules, uncompressed directory: no zstd decoder needed); zstd only (`--blob-codec zstd`) |
| zstd level | `--zstd-level 19` and `22` (default 9) |

## Running

```sh
bun run build
bun bench/build.ts path/to/eob.parquet   # → bench/.indexes/<variant>/ (~200 MB each; --jobs N, --force)
bun bench/run.ts                         # → bench/.results/<variant>.json (variant names to run a subset)
bun bench/report.ts                      # → bench/RESULTS.md
bun bench/chrome.ts [variant...]         # timed in Chrome on Slow 4G, against the model
```

`eob.parquet` is the EO BMF's four regional CSVs as one Parquet file, e.g.
`duckdb -c "COPY (FROM 'eo*.csv') TO 'eob.parquet'"`.
