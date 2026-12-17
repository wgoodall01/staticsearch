// The main-thread side of the worker protocol: one shared search worker per
// worker URL, created on first use and terminated when no index uses it.

import type { ChunkRequest, GetChunk } from "./chunks.ts";
import type { FromWorker, OpName, Ops, ToWorker } from "./protocol.ts";

interface WorkerLike {
  post(msg: ToWorker, transfer?: Transferable[]): void;
  terminate(): void;
  ref?(): void;
  unref?(): void;
}

interface Pending {
  /** The index the call is for. */
  handle: number;
  /** A caller's call (query, prefetch, info), not open/clear bookkeeping. */
  user: boolean;
  resolve(v: unknown): void;
  reject(e: unknown): void;
}

interface HandleEntry {
  getChunk: GetChunk | null;
  baseUrl: string | null;
  opened: boolean;
}

function abortError(): Error {
  return new DOMException("The operation was aborted.", "AbortError");
}

function toError(e: { name: string; message: string }): Error {
  if (e.name === "AbortError") return abortError();
  const err = new Error(e.message);
  err.name = e.name;
  return err;
}

const nodeProcess = (globalThis as { process?: { versions?: { node?: string } } }).process;
/** Node has no Web Worker API: use worker_threads there. */
const isNode = !!nodeProcess?.versions?.node && typeof globalThis.Worker === "undefined";

export class Pool {
  private worker: Promise<WorkerLike> | null = null;
  /** Incremented whenever the current worker is replaced or retired; events from older workers are ignored. */
  private epoch = 0;
  private readonly pending = new Map<number, Pending>();
  private readonly handles = new Map<number, HandleEntry>();
  private nextId = 1;

  constructor(private readonly workerUrl: URL | null) {}

  /** Counts for diagnostics and tests. */
  stats(): { indexes: number; open: number[]; pending: number; worker: boolean } {
    const open = [...this.handles].filter(([, h]) => h.opened).map(([handle]) => handle);
    return { indexes: this.handles.size, open, pending: this.pending.size, worker: this.worker !== null };
  }

  /** One index's state: open in the worker, and its calls in flight. */
  handleStats(handle: number): { open: boolean; pending: number } {
    let pending = 0;
    for (const p of this.pending.values()) if (p.handle === handle && p.user) pending++;
    return { open: this.handles.get(handle)?.opened ?? false, pending };
  }

  /** Register an index; it opens in the worker on first use. */
  register(handle: number, entry: Omit<HandleEntry, "opened">): void {
    this.handles.set(handle, { ...entry, opened: false });
  }

  /** Forget an index entirely (it was garbage-collected). */
  unregister(handle: number): void {
    const h = this.handles.get(handle);
    this.handles.delete(handle);
    if (h?.opened) this.send("clear", { handle }).catch(() => {});
    this.maybeStop();
  }

  /** Drop an index's state in the worker; the index reopens on next use. */
  async clear(handle: number): Promise<void> {
    const h = this.handles.get(handle);
    if (!h?.opened) return;
    h.opened = false;
    try {
      await this.send("clear", { handle });
    } finally {
      this.maybeStop();
    }
  }

  /** Run an operation for an index, opening it in the worker first if needed. */
  call<K extends Exclude<OpName, "open" | "clear">>(
    op: K,
    args: Ops[K]["args"],
    signal?: AbortSignal,
  ): Promise<Ops[K]["result"]> {
    const h = this.handles.get(args.handle);
    if (!h) return Promise.reject(new Error("staticsearch: this index was disposed"));
    this.ensure(); // a new worker resets `opened`, so start it before checking
    if (!h.opened) {
      h.opened = true;
      this.send("open", { handle: args.handle, baseUrl: h.baseUrl }).catch(() => {});
    }
    return this.send(op, args, signal);
  }

  private send<K extends OpName>(
    op: K,
    args: Ops[K]["args"],
    signal?: AbortSignal,
  ): Promise<Ops[K]["result"]> {
    if (signal?.aborted) return Promise.reject(abortError());
    const id = this.nextId++;
    return new Promise<Ops[K]["result"]>((resolve, reject) => {
      const onAbort = () => {
        if (!this.pending.delete(id)) return;
        void this.ensure().then((w) => w.post({ type: "cancel", id }));
        reject(abortError());
        this.idle();
      };
      this.pending.set(id, {
        handle: args.handle,
        user: op !== "open" && op !== "clear",
        resolve: (v) => {
          signal?.removeEventListener("abort", onAbort);
          resolve(v as Ops[K]["result"]);
        },
        reject: (e) => {
          signal?.removeEventListener("abort", onAbort);
          reject(e);
        },
      });
      signal?.addEventListener("abort", onAbort, { once: true });
      this.ensure().then(
        (w) => {
          w.ref?.();
          w.post({ type: "call", id, op, args });
        },
        (e) => this.settle(id, false, e),
      );
    });
  }

  private settle(id: number, ok: boolean, value: unknown): void {
    const p = this.pending.get(id);
    if (!p) return;
    this.pending.delete(id);
    if (ok) p.resolve(value);
    else p.reject(value);
    this.idle();
  }

  /** With nothing in flight, don't keep a Node/Bun process alive for the worker. */
  private idle(): void {
    if (this.pending.size || !this.worker) return;
    void this.worker.then((w) => {
      if (!this.pending.size) w.unref?.();
    });
    this.maybeStop();
  }

  private maybeStop(): void {
    if (this.pending.size || !this.worker) return;
    for (const h of this.handles.values()) if (h.opened) return;
    const w = this.worker;
    this.worker = null;
    this.epoch++;
    void w.then((x) => x.terminate()).catch(() => {});
  }

  private onMessage(msg: FromWorker, w: WorkerLike): void {
    if (msg.type === "reply") {
      this.settle(msg.id, msg.ok, msg.ok ? msg.result : toError(msg.error));
      return;
    }
    // A getChunk request from the worker.
    const { id, handle, subpath } = msg;
    const range: ChunkRequest["range"] = {};
    if (msg.lo !== undefined) range.lo = msg.lo;
    if (msg.hi !== undefined) range.hi = msg.hi;
    const getChunk = this.handles.get(handle)?.getChunk;
    Promise.resolve()
      .then(() => {
        if (!getChunk) throw new Error("staticsearch: index has no getChunk (disposed?)");
        return getChunk({ subpath, range });
      })
      .then(
        (data) => {
          // Copy: the caller's buffer may be shared (Node's Buffer pool) or reused.
          const bytes =
            data instanceof ArrayBuffer ? new Uint8Array(data.slice(0)) : new Uint8Array(data as Uint8Array);
          w.post({ type: "chunk", id, ok: true, bytes }, [bytes.buffer]);
        },
        (e: unknown) => {
          const message = `getChunk(${JSON.stringify({ subpath, range })}) failed: ${e instanceof Error ? e.message : String(e)}`;
          w.post({ type: "chunk", id, ok: false, error: message });
        },
      );
  }

  private failAll(e: unknown): void {
    for (const id of this.pending.keys()) this.settle(id, false, e); // deleting while iterating a Map is safe
  }

  private ensure(): Promise<WorkerLike> {
    if (!this.worker) {
      this.worker = this.spawn();
      // Every index state lived in the old worker: reopen on next use.
      for (const h of this.handles.values()) h.opened = false;
    }
    return this.worker;
  }

  private async spawn(): Promise<WorkerLike> {
    let self: WorkerLike;
    let created: WorkerLike | undefined;
    const epoch = ++this.epoch;
    const crash = (e: unknown) => {
      if (epoch !== this.epoch) return; // a retired worker: nothing of ours is waiting on it
      this.epoch++;
      this.worker = null;
      created?.terminate();
      for (const h of this.handles.values()) h.opened = false;
      this.failAll(e instanceof Error ? e : new Error(`staticsearch: worker failed: ${String(e)}`));
    };
    if (!isNode) {
      // The literal `new Worker(new URL(..., import.meta.url))` form lets bundlers find the worker.
      const w = this.workerUrl
        ? new Worker(this.workerUrl, { type: "module" })
        : new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
      const ww = w as Worker & { ref?(): void; unref?(): void };
      self = {
        post: (msg, transfer = []) => w.postMessage(msg, transfer),
        terminate: () => w.terminate(),
        ...(ww.ref && ww.unref ? { ref: () => ww.ref!(), unref: () => ww.unref!() } : {}),
      };
      w.addEventListener("message", (e: MessageEvent) => this.onMessage(e.data as FromWorker, self));
      w.addEventListener("error", (e: ErrorEvent) => {
        e.preventDefault?.();
        crash(new Error(`staticsearch: worker error: ${e.message || "failed to load worker.js"}`));
      });
      created = self;
      return self;
    }
    const spec = "node:worker_threads";
    const { Worker: NodeWorker } = (await import(/* @vite-ignore */ /* webpackIgnore: true */ spec)) as {
      Worker: new (url: URL) => {
        postMessage(msg: unknown, transfer?: Transferable[]): void;
        on(type: string, fn: (v: unknown) => void): void;
        terminate(): Promise<number>;
        ref(): void;
        unref(): void;
      };
    };
    const w = new NodeWorker(this.workerUrl ?? new URL("./worker.js", import.meta.url));
    self = {
      post: (msg, transfer = []) => w.postMessage(msg, transfer),
      terminate: () => void w.terminate(),
      ref: () => w.ref(),
      unref: () => w.unref(),
    };
    w.on("message", (m) => this.onMessage(m as FromWorker, self));
    w.on("error", crash);
    created = self;
    w.on("exit", (code) => {
      if (this.pending.size) crash(new Error(`staticsearch: worker exited (code ${String(code)})`));
    });
    return self;
  }
}

const pools = new Map<string, Pool>();

/** Totals over every worker pool: live indexes, indexes open in a worker (and their ids), calls in flight, running workers. */
export function poolStats(): {
  indexes: number;
  open: number;
  openIndexes: number[];
  pending: number;
  workers: number;
} {
  const t = { indexes: 0, open: 0, openIndexes: [] as number[], pending: 0, workers: 0 };
  for (const p of pools.values()) {
    const s = p.stats();
    t.indexes += s.indexes;
    t.open += s.open.length;
    t.openIndexes.push(...s.open);
    t.pending += s.pending;
    t.workers += s.worker ? 1 : 0;
  }
  return t;
}

export function poolFor(workerUrl: URL | null): Pool {
  const key = workerUrl?.href ?? "";
  let p = pools.get(key);
  if (!p) {
    p = new Pool(workerUrl);
    pools.set(key, p);
  }
  return p;
}
