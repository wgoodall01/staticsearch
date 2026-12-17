# staticsearch

Full-text search over millions of records with no backend: the index is a handful
of static files on a CDN, and the client reads the few kilobytes each query needs
with HTTP Range requests.

- **`@staticsearch/cli`** builds an index from Parquet files.
- **`@staticsearch/web`** searches it from a browser, Bun or Node, in a worker.

## Quickstart

Index a Parquet file, then search it from a page. This example uses the IRS
Exempt Organizations Business Master File: 1.99M US nonprofits, which the IRS
publishes as CSV, converted to one Parquet file `eob.parquet` (any tool works,
e.g. `duckdb -c "COPY (FROM 'eo*.csv') TO 'eob.parquet'"`).

```sh
git clone https://github.com/wgoodall01/staticsearch && cd staticsearch
bun install && bun run build
node packages/cli/dist/cli.js eob.parquet --out examples/eob --text NAME --eager CITY,STATE
bun examples/serve.ts    # then open http://localhost:3000/examples/quickstart.html
```

[`examples/quickstart.html`](examples/quickstart.html):

```html
<!doctype html>
<meta charset="utf-8">
<input id="q" placeholder="Search 2M nonprofits…">
<ul id="results"></ul>
<script type="module">
  import { Index } from "../packages/web/dist/index.js";

  const index = new Index({ baseUrl: "./eob/" });
  const q = document.querySelector("#q"), list = document.querySelector("#results");
  const render = (results) => list.replaceChildren(...results.map((r) => {
    const li = document.createElement("li");
    li.textContent = `${r.text}, ${r.row.CITY} ${r.row.STATE} ${r.row.EIN ?? "…"}`;
    return li;
  }));

  let controller;
  q.addEventListener("input", () => index.prefetch({ query: q.value }).catch(() => {}));
  q.addEventListener("change", async () => { // Enter
    controller?.abort();
    controller = new AbortController();
    const results = index.query({ query: q.value, signal: controller.signal });
    try {
      render(await results.eager);    // names (+ CITY, STATE) first…
      render(await results.complete); // …then the lazy columns (EIN, …)
    } catch (e) {
      if (e.name !== "AbortError") throw e;
    }
  });
</script>
```

What that costs (measured locally, `bun examples/serve.ts`):

| | |
|---|---|
| Records | 1,990,059 (28 columns) |
| Source data | 327 MB as CSV; 141 MB as Parquet (Snappy) |
| Index | 194 MB: `docs.parquet` 155 MB, `postings.bin` 39 MB, the rest 0.8 MB |
| Build | 53 s, 1.4 GB peak memory (Node 26, Apple M2 Max) |
| Opening the index | 63 KB in 3 requests |
| Typing `salvation army` (prefetch per keystroke, opening included) | 144 KB in 35 requests |
| Pressing Enter: 20 results with every column | 226 KB in 65 requests, of which 198 KB before the names appear |

Other queries, after typing them: `red cross` 354 KB, `habitat for humanity`
231 KB, `st jude children` 156 KB, `zen` 233 KB. On a slow mobile connection
(Chrome's Slow 4G: 562 ms per round trip), a cold query takes 5–15 s; see
[bench/](bench/).

## Design

The thesis: **for data that changes rarely, a CDN is a good enough database.**
Object storage is cheap, CDNs are fast for ranged reads of immutable files, and
an inverted index can be laid out so that a query touches a few hundred
kilobytes spread over a few dozen requests. Then search needs no servers to run,
scale or secure, and the whole index is a build artifact you can version, diff
and roll back.

```
 build (once)                               query (every keystroke)
 ────────────                               ───────────────────────
 *.parquet ──► staticsearch CLI ──► out/    browser / Bun / Node
                                     │        Index (main thread, ~5 KB)
                       ┌─────────────┘          │ postMessage
                       ▼                        ▼
             index.json             ◄──┐    worker: plan → fetch → intersect
             postings.idx.parquet   ◄──┤            → rank → read rows
             postings.sketch.bin    ◄──┼── HTTP Range requests
             postings.bin           ◄──┤    (or your getChunk)
             docs store             ◄──┘
```

**Matching.** Text is normalized: lowercased, every run of non-letters/digits
becomes one space. A query is an AND of terms: a document matches if every term
is a substring of its normalized text. Terms of 3+ characters use the index;
shorter ones only filter.

**Files.** An index owns a URL prefix:

| File | Contents | Read |
|---|---|---|
| `index.json` | Counts, file sizes, codecs, docs store layout, column layout, sketch parameters, build info. | Whole, at startup |
| `postings.idx.parquet` | `(trigram, byte_offset)` for every trigram, delta-encoded. | Whole, at startup |
| `postings.bin` | One posting list per trigram: sorted docids as delta varints, each list its own deflate-raw (or zstd) stream. | One range per list |
| `postings.sketch.bin` | A bottom-8 sketch (smallest `fmix32(docid)` hashes) per list, fixed stride. Absent with `--sketch-values 0`. | One sketch |
| `docs.parquet` | The default docs store. One row per document, row number = docid: the text column, plus the other columns packed as JSON (`eager`, `lazy`). 16k-row row groups, 16 KB pages, offset index. | One page per row |
| `docs.bin` + `docs.idx` | The other docs store (`--store granules`): granules of 128 consecutive docids, each a compressed JSON array of rows; `docs.idx` holds each granule's byte offset. With `--granule-layout columns`, `docs.text.bin`, `docs.eager.bin` and `docs.lazy.bin` instead, sharing one `docs.idx`. | One granule per row; `docs.idx` in 1 KB chunks |

Trigrams come from `" " + normalize(text) + " "`, so word boundaries are trigrams
too (`" cr"` means a word starts with "cr").

**Docid order is relevance order.** Docids are assigned by normalized text
length (then text, then input order). Among documents that match equally well,
the shortest is the most specific ("RED CROSS" before "RED CROSS OF
CONSTANTINE"), so the best results are the lowest matching docids. That costs no
bytes and no scoring.

**Ranking.** Results sort by *(match tier, docid)*:

| Tier | `match` | The padded text contains |
|---|---|---|
| 0 | `phrase` | `" q "`: the whole query as whole words |
| 1 | `phrase-start` | `" q"`: the query at a word start (the last word may be unfinished) |
| 2 | `word-starts` | `" t"` for every term, in any order |
| 3 | `substring` | anything else |

**Query plan.** In the worker:

1. **Plan.** Every term's rarest trigram list (smallest in bytes) is fetched. A
   second list for a term is fetched only if its sketch predicts it removes
   enough candidates to pay for its bytes. Skipping a list never loses results:
   candidates are verified.
2. **Intersect** the lists into candidate docids.
3. **Tier lists.** The boundary trigrams the tiers need (`"d c"` for tier 0 of
   "red cross") give every candidate an optimistic tier. Sketches estimate which
   of those lists are worth fetching.
4. **Best-first walk.** Candidates are verified in batches in (optimistic tier,
   docid) order by reading their text pages. A verified hit is held until
   nothing unverified could outrank it, so the first *n* results are exactly
   the top *n* without verifying every candidate. If verification keeps finding
   worse-than-expected matches, the walk fetches another tier list mid-query.
5. **Rows.** Eager columns come with the hits; lazy columns load in a second
   step (`ResultSet.complete`).

**Prefetch.** Called on each keystroke, `prefetch` runs steps 1–3 without
verifying anything, so by Enter the posting lists are in memory and the query
pays mostly for docs pages.

**Caching.** Every range ever fetched stays in the worker (until `clear()`), and
a later read inside it costs nothing. Reads of one file issued together are
merged into one request when they're within 1 KB of each other. Every read goes
through one function, `getChunk`: by default `fetchChunks(baseUrl)` (`fetch`
with `Range`), or yours. Ranged fetches skip the browser's HTTP cache
(`cache: "no-store"`): Chrome's cache runs one request per URL at a time, so a
round of reads from one file would take a round trip each.

**Limits.** The docs store dominates query cost: each result costs a text page,
and with `docs.parquet` each row group touched costs an offset index (about a
third of the post-Enter bytes). [`bench/`](bench/) compares the docs stores,
codecs and sketch sizes. Queries need a 3-character term. The index is immutable:
rebuild to change it.

## API Reference

```ts
import { fetchChunks, Index } from "@staticsearch/web";
```

The package is ESM with a separate worker script, `worker.js`, resolved as
`new URL("./worker.js", import.meta.url)`. Native ES modules and bundlers that
understand that pattern (Vite, webpack 5, esbuild, Bun) need no setup. In
browsers, Bun and Deno it runs as a Web Worker. Node has no Web Worker API, so
there it uses `worker_threads`. Your code is the same everywhere.

### `new Index(options)`

```ts
class Index<R extends Row = Row> {
  constructor(options: IndexOptions);
}

type IndexOptions =
  | { baseUrl: string | URL; workerUrl?: string | URL }
  | { getChunk: GetChunk; workerUrl?: string | URL };

type GetChunk = (request: ChunkRequest) => Promise<Uint8Array | ArrayBuffer> | Uint8Array | ArrayBuffer;

interface ChunkRequest {
  subpath: string;                     // file under the index prefix, e.g. "postings.bin"
  range: { lo?: number; hi?: number }; // bytes [lo, hi); omitted = start / end of file
}

type Row = Record<string, unknown>;
```

- **`baseUrl`**: the index directory's URL, read with
  [`fetchChunks`](#fetchchunksbaseurl-init-getchunk). Relative URLs resolve
  against the page; outside browsers it must be absolute.
- **`getChunk`**: supply bytes yourself: local files, a private bucket, an
  in-memory index, or `fetchChunks` wrapped. It runs on the main thread; the
  worker calls it over `postMessage`. It must return exactly `hi - lo` bytes.
- **`workerUrl`**: where `worker.js` is served, if not next to the module (for
  example a CSP that requires a specific origin).

Construction is free: nothing is fetched until the first `query`, `prefetch` or
`info`. Every `Index` shares one worker per `workerUrl`. The worker is started on
first use and terminated when no index has state in it. While it's idle it
doesn't keep a Node or Bun process alive.

```ts
// Node: an index on local disk
import { open } from "node:fs/promises";
const index = new Index({
  getChunk: async ({ subpath, range }) => {
    const fh = await open(`./out/${subpath}`);
    try {
      const lo = range.lo ?? 0, hi = range.hi ?? (await fh.stat()).size;
      const buf = new Uint8Array(hi - lo);
      await fh.read(buf, 0, buf.length, lo);
      return buf;
    } finally {
      await fh.close();
    }
  },
});
```

### `fetchChunks(baseUrl, init?): GetChunk`

```ts
function fetchChunks(baseUrl: string | URL, init?: RequestInit): GetChunk;
```

The default `getChunk`: `fetch` each file under `baseUrl` (a directory URL),
with a `Range` header for byte ranges. `init` goes to every `fetch` (headers,
credentials, ...); ranged requests default to `cache: "no-store"` (see
*Caching*), which `init.cache` overrides. The server must honor `Range`: one
that ignores it would send whole files, so a non-206 reply is an error instead.
`new Index({ baseUrl })` is `new Index({ getChunk: fetchChunks(baseUrl) })`,
except that the worker fetches directly instead of through the main thread.

```ts
// Count what an index reads, and send a token with every request.
let bytes = 0;
const fetched = fetchChunks("https://cdn.example.com/orgs/", { headers: { authorization: `Bearer ${token}` } });
const index = new Index({
  getChunk: async (req) => {
    const b = await fetched(req);
    bytes += b.byteLength;
    return b;
  },
});
```

### `index.query(options): ResultSet`

```ts
query(options: {
  query: string;
  limit?: number;       // default 20
  lazy?: boolean;       // default true
  signal?: AbortSignal;
}): ResultSet<R>;
```

Runs a search and returns at once. Results are every document whose normalized
text contains every query term, best first. If no term has 3+ characters, the
result is empty and `stats.plan.searchable` is `false`.

- **`lazy: true`** (default): `eager` resolves once the hits and their eager
  columns are loaded. The lazy columns are fetched afterwards and arrive in
  `complete`.
- **`lazy: false`**: everything is fetched in one step. `eager` and `complete`
  resolve together, both with full rows.
- Asking for the same query again with a bigger `limit` continues the previous
  search; the results already found aren't recomputed. So a "show more" button
  is `index.query({ query, limit: shown + 20 })`.
- **`signal`**: aborting rejects every pending promise of the ResultSet with a
  `DOMException` named `AbortError`, and stops the worker at its next step.
- Throws `RangeError` synchronously if `limit` isn't an integer ≥ 0.

```ts
class ResultSet<R extends Row = Row> {
  readonly query: string;
  readonly limit: number;
  readonly eager: Promise<Result<Partial<R>>[]>; // eager columns only
  readonly complete: Promise<Result<R>[]>;       // every column
  readonly more: Promise<boolean>;               // more matches beyond `limit`
  readonly stats: Promise<QueryStats>;           // resolves with `complete`
}

interface Result<R = Row> {
  docid: number;      // row number in the index; stable for one build
  tier: 0 | 1 | 2 | 3;
  match: "phrase" | "phrase-start" | "word-starts" | "substring";
  text: string;       // the indexed column's value
  row: R;             // source columns by name (see "Values" under the CLI)
  complete: boolean;  // whether `row` has the lazy columns too
}
```

```ts
const rs = index.query({ query: "red cross", limit: 10 });
show(await rs.eager);     // ~half the bytes: render names now
show(await rs.complete);  // fill in the rest
if (await rs.more) showMoreButton();
```

Statistics, for monitoring or for showing what a query cost:

```ts
interface QueryStats extends FetchStats {
  lazy: FetchStats;                        // the lazy-column step's share
  ms: { eager: number; complete: number }; // from query() to each promise
  plan: QueryPlan;
}

interface FetchStats {
  requests: number; // range requests (or getChunk calls) made
  bytes: number;    // bytes received; cache hits count zero
  byKind: Record<string, { requests: number; bytes: number }>; // "postings", "docs:text", ...
}

interface QueryPlan {
  terms: string[];               // distinct normalized terms
  searchable: boolean;           // some term has ≥ 3 characters
  missingTrigram: string | null; // a term trigram no document has (no results)
  lists: PlannedList[];          // posting lists used
  candidates: number;            // documents containing every fetched list's trigram
  checked: number;               // candidate texts read to settle the results
}

interface PlannedList {
  trigram: string;
  bytes: number;
  role: "anchor" | "partner" | "tier";
  cached: boolean;                 // already in memory when needed
  reason?: "planned" | "adaptive"; // tier lists: up front, or mid-walk
}
```

### `index.prefetch(options): Promise<FetchStats>`

```ts
prefetch(options: { query: string; signal?: AbortSignal }): Promise<FetchStats>;
```

Fetches what `query` will need (sketches, the posting lists the planner picks,
tier lists) without verifying anything. Call it on every keystroke; repeated
calls are cheap, since anything cached or in flight isn't fetched again. Resolves
with what this call fetched: zero once everything is cached.

```ts
input.addEventListener("input", () => index.prefetch({ query: input.value }));
```

### `index.info(): Promise<IndexManifest>`

The index's `index.json`: document count, columns, file sizes, build info.

```ts
interface IndexManifest {
  format: "staticsearch/2";
  docs: number;
  trigrams: number;
  postings: number;
  files: Record<string, number>; // every file of the index → size in bytes
  postingsCodec: "deflate-raw" | "zstd";
  store:
    | { format: "parquet"; file: "docs.parquet"; footer: { offset: number; length: number } }
    | {
        format: "granules";
        granuleSize: number;
        codec: "deflate-raw" | "zstd";
        layout: "rows" | "columns";
        index: "docs.idx"; // row g: granule g's byte offset in each store, in `stores` order
        offsetBytes: 4 | 8;
        stores: {
          name: "rows" | "text" | "eager" | "lazy";
          data: string; // e.g. "docs.text.bin"
        }[];
      };
  sketch: { values: number; bytesPerValue: 4; stride: number; empty: number; hash: "murmur3-fmix32(docid)" };
  tokenizer: { normalize: string; pad: string };
  columns: { text: string; eager: string[]; lazy: string[] }; // source column names
  build: { tool: string; seconds: number; at: string; inputs: number; skippedRows: number };
}
```

### `index.clear(): Promise<void>`

Drops everything cached for this index in the worker: posting lists, sketches,
docs pages, the last query's cursor. The `Index` stays usable and refetches what
it needs. When no index has state left, the worker is terminated. Idempotent.

Worker memory is not managed by the JavaScript garbage collector of the page,
so state lives until it's released:

- **explicitly:** `await index.clear()`, or `using index = new Index(...)`
  (`Index` implements `Symbol.dispose`);
- **automatically:** a `FinalizationRegistry` clears an `Index` that becomes
  unreachable. When that happens is up to the garbage collector, so prefer
  `clear()` for indexes you're done with.

### Other exports

```ts
function normalize(s: string): string;  // the tokenizer's normalization
const MIN_TERM_LENGTH: 3;
const MATCH_KINDS: readonly ["phrase", "phrase-start", "word-starts", "substring"];
function workerStats(): { indexes: number; open: number; pending: number; workers: number };
```

`workerStats()` counts live `Index` objects, those with state in a worker, calls
in flight and running workers: a way to check that indexes are released.

`@staticsearch/web/format` exports the index format itself (tokenizer, trigram
and hash functions, varint codec, tier rules, the `IndexManifest` type) for
tools that read or write indexes.

## CLI Reference

```
staticsearch <input>... --out <dir> --text <column> [options]
```

Builds an index from Parquet files and writes its files into `--out`. That
directory is the index's URL prefix once deployed: upload it as is, and point
`baseUrl` at it. The CLI is one Node script with its dependencies bundled
(`packages/cli/dist/cli.js`); it runs on Node ≥ 22.15 and Bun.

**Inputs.** Each `<input>` is a file path or a glob (quote it so your shell
doesn't expand it). Every file must have the same top-level column names and
types; the build fails naming the first file that differs. Rows are read in
file order, then row order.

| Option | Default | |
|---|---|---|
| `-o, --out <dir>` | required | Output directory, created if missing. Existing index files in it are replaced. |
| `-t, --text <column>` | required | The string column to search. Rows whose normalized text is empty are skipped (counted in `build.skippedRows`). |
| `-e, --eager <cols>` | none | Comma-separated columns returned with the first results (`ResultSet.eager`), besides the text column. |
| `-l, --lazy <cols>` | all others | Comma-separated columns loaded after the first results (`ResultSet.complete`). |
| `-x, --exclude <cols>` | none | Comma-separated columns to leave out of the index. |
| `--store <format>` | `parquet` | Where documents are stored: `parquet` (`docs.parquet`) or `granules` (`docs.bin` + `docs.idx`). |
| `--row-group-size <n>` | 16384 | `parquet`: rows per row group. Smaller groups mean smaller offset indexes per query but a bigger footer at startup. |
| `--page-size <bytes>` | 16384 | `parquet`: target uncompressed page size. A row read costs about one page. |
| `--granule-size <n>` | 128 | `granules`: documents per granule. A row read costs one granule. |
| `--granule-layout <l>` | `rows` | `granules`: `rows` keeps each document whole; `columns` stores texts, eager and lazy columns apart, so verifying candidates reads only texts. |
| `--codec <codec>` | `zstd` | `zstd`, `snappy` or `uncompressed`, for the Parquet files (`docs.parquet`, `postings.idx.parquet`). Snappy makes `docs.parquet` ~1.8× bigger. |
| `--blob-codec <codec>` | `deflate-raw` | `deflate-raw` or `zstd`, for posting lists and granules. |
| `--zstd-level <n>` | 9 | zstd level, 1–22, wherever zstd is used. The postings directory always gets at least 19. |
| `--sketch-values <n>` | 8 | Hashes per posting-list sketch, 0–64. More hashes give the planner better estimates, at 4 bytes per value per trigram; 0 means no sketches. |
| `-q, --quiet` | | Print nothing but errors. |
| `-h, --help` | | Show help. |
| `-v, --version` | | Show the version. |

Exit status: `0` on success, `1` if the build failed, `2` for invalid usage.

```sh
# every column but SORT_NAME; CITY and STATE come with the first results
staticsearch "data/eo*.parquet" -o public/orgs -t NAME -e CITY,STATE -x SORT_NAME
```

**Values.** Columns other than the text column are stored as JSON, so results
carry JSON values: integers that fit in a double become numbers, larger ones
become decimal strings; timestamps and dates become ISO 8601 strings; binary
becomes base64; NaN and ±Infinity become `null`. Nested values become nested
objects and arrays.

**Programmatic use.**

```ts
import { buildIndex } from "@staticsearch/cli";

const manifest = await buildIndex({
  inputs: ["data/*.parquet"],
  out: "public/orgs",
  text: "NAME",
  eager: ["CITY", "STATE"],
  log: console.error,
});
```

`buildIndex` takes the CLI's options in camelCase (`store`, `rowGroupSize`,
`pageSize`, `granuleSize`, `granuleLayout`, `codec`, `blobCodec`, `zstdLevel`,
`sketchValues`, `exclude`, `lazy`) and returns the `IndexManifest` it
wrote to `index.json`.

## Development

```sh
bun install
bun run build       # both packages → packages/*/dist
bun run fixture     # synthetic 10k-record dataset → tests/.fixture/index (via the CLI)
bun run test        # the shared test cases on Bun, Node and Chromium
bun run lint && bun run typecheck
```

The tests check every query's results against a brute-force search of the
fixture, for the default index and for indexes built with the other docs
stores, codecs and sketch sizes; and the CLI's error handling and codecs
(`tests/cli-cases.ts`, Bun and Node only). CI runs them on every pull request (`.github/workflows/ci.yml`), and
builds and packs both packages on every commit to `main` (`build.yml`).
`bun run test:web` uses Playwright's Chromium (`bunx playwright install chromium`);
set `PW_CHANNEL=chrome` to use an installed Chrome instead.

[`bench/`](bench/README.md) measures what queries read (bytes and round trips)
on the 2M-record dataset, across index layouts.
