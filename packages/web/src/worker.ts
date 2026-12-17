// The search worker. Runs as a Web Worker (browsers, Bun, Deno) or a Node
// worker_threads worker; either way it speaks the protocol in protocol.ts.
//
// The worker holds every index's state, keyed by handle: the opened index
// (directory, docs footer), every posting list, sketch and docs page fetched so
// far, and the cursor of the handle's last query (so asking the same query for
// more results continues where it left off). `clear` drops a handle's state.

import type { Cursor, CursorHit } from "./engine/cursor.ts";
import { CancelToken, type ChunkSource, type Ctx, HttpSource, Meter } from "./engine/io.ts";
import { prepare, SearchIndex } from "./engine/search-index.ts";
import { DOCS_COLUMNS, type IndexManifest } from "./format.ts";
import type {
  FetchStats,
  FromWorker,
  HandleArgs,
  OpenArgs,
  Ops,
  PrefetchArgs,
  QueryArgs,
  QueryPlan,
  QueryReply,
  RowsArgs,
  RowsReply,
  ToWorker,
  WireHit,
} from "./protocol.ts";

// ------------------------------------------------------------------ transport

interface Port {
  post(msg: FromWorker, transfer?: Transferable[]): void;
  listen(fn: (msg: ToWorker) => void): void;
}

/** A Web Worker's scope, connected synchronously so no early message is missed. */
function webPort(): Port | null {
  if (typeof self !== "undefined" && typeof self.postMessage === "function") {
    const scope = self as unknown as {
      postMessage(msg: unknown, transfer?: Transferable[]): void;
      addEventListener(type: "message", fn: (e: MessageEvent) => void): void;
    };
    return {
      post: (msg, transfer = []) => scope.postMessage(msg, transfer),
      listen: (fn) => scope.addEventListener("message", (e) => fn(e.data as ToWorker)),
    };
  }
  return null;
}

/** Node worker_threads' parentPort (it queues messages until a listener is attached). */
async function nodePort(): Promise<Port> {
  // A computed specifier keeps browser bundlers from resolving it.
  const spec = "node:worker_threads";
  const { parentPort } = (await import(/* @vite-ignore */ /* webpackIgnore: true */ spec)) as {
    parentPort: {
      postMessage(msg: unknown, transfer?: Transferable[]): void;
      on(type: "message", fn: (msg: unknown) => void): void;
    } | null;
  };
  if (!parentPort) throw new Error("staticsearch: worker.js must be loaded as a worker");
  return {
    post: (msg, transfer = []) => parentPort.postMessage(msg, transfer),
    listen: (fn) => parentPort.on("message", (m) => fn(m as ToWorker)),
  };
}

// ------------------------------------------------------------------ state

interface LastQuery {
  qn: string;
  plan: QueryPlan;
  cursor: Cursor;
  hits: CursorHit[];
  eager: Map<number, Record<string, unknown>>;
  /** Serializes use of the cursor. */
  lock: Promise<unknown>;
}

interface HandleState {
  source: ChunkSource;
  index: Promise<SearchIndex> | null;
  last: LastQuery | null;
}

const handles = new Map<number, HandleState>();
const running = new Map<number, CancelToken>();
const chunkWaiters = new Map<number, { resolve: (b: Uint8Array) => void; reject: (e: Error) => void }>();
let nextChunk = 1;
let port: Port;

/** Reads through the main thread's getChunk. */
class RpcSource implements ChunkSource {
  constructor(private readonly handle: number) {}
  read(subpath: string, lo?: number, hi?: number): Promise<Uint8Array> {
    const id = nextChunk++;
    return new Promise((resolve, reject) => {
      chunkWaiters.set(id, { resolve, reject });
      const msg: FromWorker = { type: "chunk", id, handle: this.handle, subpath };
      if (lo !== undefined) msg.lo = lo;
      if (hi !== undefined) msg.hi = hi;
      port.post(msg);
    });
  }
}

function stateOf(handle: number): HandleState {
  const h = handles.get(handle);
  if (!h) throw new Error(`staticsearch: unknown index handle ${handle}`);
  return h;
}

function indexOf(h: HandleState, ctx: Ctx): Promise<SearchIndex> {
  if (!h.index) {
    const p = SearchIndex.open(h.source, ctx);
    h.index = p;
    p.catch(() => {
      if (h.index === p) h.index = null; // retry on next use
    });
  }
  return h.index;
}

function parseJson(v: unknown): Record<string, unknown> {
  if (typeof v !== "string" || !v) return {};
  return JSON.parse(v) as Record<string, unknown>;
}

async function lazyRows(ix: SearchIndex, docids: readonly number[], ctx: Ctx) {
  if (!ix.manifest.columns.lazy.length) return docids.map(() => ({}));
  const values = await ix.readColumn(DOCS_COLUMNS.lazy, docids, ctx);
  return docids.map((d) => parseJson(values.get(d)));
}

// ------------------------------------------------------------------ operations

type Handler<K extends keyof Ops> = (args: Ops[K]["args"], ctx: Ctx) => Promise<Ops[K]["result"]>;

const ops: { [K in keyof Ops]: Handler<K> } = {
  async open({ handle, baseUrl }: OpenArgs) {
    handles.set(handle, {
      source: baseUrl === null ? new RpcSource(handle) : new HttpSource(baseUrl),
      index: null,
      last: null,
    });
    return null;
  },

  async info({ handle }: HandleArgs, ctx): Promise<IndexManifest> {
    return (await indexOf(stateOf(handle), ctx)).manifest;
  },

  async prefetch({ handle, query }: PrefetchArgs, ctx): Promise<FetchStats> {
    const ix = await indexOf(stateOf(handle), ctx);
    await ix.prefetch(query, ctx);
    return ctx.meter.snapshot();
  },

  async query({ handle, query, limit, includeLazy }: QueryArgs, ctx): Promise<QueryReply> {
    const t0 = performance.now();
    const h = stateOf(handle);
    const ix = await indexOf(h, ctx);
    const { qn } = prepare(query);
    let last = h.last;
    if (!last || last.qn !== qn) {
      const { plan, cursor } = await ix.search(query, ctx);
      last = { qn, plan, cursor, hits: [], eager: new Map(), lock: Promise.resolve() };
      h.last = last;
    }
    const q = last;
    // One extra result tells whether there are more than `limit`.
    const run = q.lock.then(async () => {
      const need = limit + 1 - q.hits.length;
      if (need > 0 && !q.cursor.exhausted) {
        try {
          q.hits.push(...(await q.cursor.page(need, ctx)));
        } catch (e) {
          // A cursor interrupted mid-batch can't be resumed.
          if (h.last === q) h.last = null;
          throw e;
        }
      }
    });
    q.lock = run.catch(() => {});
    await run;

    const top = q.hits.slice(0, limit);
    const extra = ix.manifest.columns.eager.length > 1;
    const missing = extra ? top.filter((x) => !q.eager.has(x.docid)).map((x) => x.docid) : [];
    const [eagerValues, lazy] = await Promise.all([
      missing.length ? ix.readColumn(DOCS_COLUMNS.eager, missing, ctx) : null,
      includeLazy && top.length
        ? lazyRows(
            ix,
            top.map((x) => x.docid),
            ctx,
          )
        : null,
    ]);
    for (const d of missing) q.eager.set(d, parseJson(eagerValues?.get(d)));
    const hits = top.map((x, i): WireHit => {
      const w: WireHit = { docid: x.docid, tier: x.tier, text: x.text, eager: q.eager.get(x.docid) ?? {} };
      if (lazy) w.lazy = lazy[i]!;
      return w;
    });
    const plan: QueryPlan = {
      ...q.plan,
      lists: [...q.plan.lists, ...SearchIndex.tierLists(q.cursor.filters)],
      checked: q.cursor.checked,
    };
    return {
      hits,
      columns: ix.manifest.columns,
      more: q.hits.length > limit,
      plan,
      stats: ctx.meter.snapshot(),
      ms: performance.now() - t0,
    };
  },

  async rows({ handle, docids }: RowsArgs, ctx): Promise<RowsReply> {
    const t0 = performance.now();
    const ix = await indexOf(stateOf(handle), ctx);
    const rows = await lazyRows(ix, docids, ctx);
    return { rows, stats: ctx.meter.snapshot(), ms: performance.now() - t0 };
  },

  async clear({ handle }: HandleArgs) {
    handles.delete(handle);
    return null;
  },
};

// ------------------------------------------------------------------ dispatch

async function call(id: number, op: keyof Ops, args: unknown): Promise<void> {
  const cancel = new CancelToken();
  running.set(id, cancel);
  const ctx: Ctx = { meter: new Meter(), cancel };
  try {
    const handler = ops[op] as Handler<keyof Ops> | undefined;
    if (!handler) throw new Error(`staticsearch: unknown operation ${String(op)}`);
    const result = await handler(args as never, ctx);
    port.post({ type: "reply", id, ok: true, result });
  } catch (e) {
    const err = e instanceof Error ? e : new Error(String(e));
    port.post({ type: "reply", id, ok: false, error: { name: err.name, message: err.message } });
  } finally {
    running.delete(id);
  }
}

port = webPort() ?? (await nodePort());
port.listen((msg) => {
  switch (msg.type) {
    case "call":
      void call(msg.id, msg.op, msg.args);
      break;
    case "cancel": {
      const t = running.get(msg.id);
      if (t) t.aborted = true;
      break;
    }
    case "chunk": {
      const w = chunkWaiters.get(msg.id);
      if (!w) break;
      chunkWaiters.delete(msg.id);
      if (msg.ok) w.resolve(msg.bytes);
      else w.reject(new Error(msg.error));
      break;
    }
  }
});
