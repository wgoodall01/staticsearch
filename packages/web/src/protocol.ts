// Messages between the main thread (Index) and the search worker, and the
// statistics types both sides share.

import type { ColumnLayout, IndexManifest, MatchTier } from "./format.ts";

/** Network cost of one operation. Bytes served from the worker's cache count zero. */
export interface FetchStats {
  /** Range requests (or getChunk calls) made. */
  requests: number;
  /** Bytes received. */
  bytes: number;
  /** The same, by kind of data: "postings", "sketches", "docs:text", ... */
  byKind: Record<string, { requests: number; bytes: number }>;
}

/** A posting list a query used. */
export interface PlannedList {
  trigram: string;
  /** Compressed size of the list. */
  bytes: number;
  /** anchor: a term's smallest list; partner: a second list for the same term; tier: a ranking (word-boundary) list. */
  role: "anchor" | "partner" | "tier";
  /** Already in memory (from an earlier query or prefetch) when the query needed it. */
  cached: boolean;
  /** For tier lists: planned up front, or fetched mid-walk because names kept missing the tier. */
  reason?: "planned" | "adaptive";
}

/** How a query ran: which lists it read and how much verification it needed. */
export interface QueryPlan {
  /** Distinct normalized query terms. */
  terms: string[];
  /** Whether some term is at least 3 characters long, so the index can be used. */
  searchable: boolean;
  /** A term trigram no document has: the query can't match anything. */
  missingTrigram: string | null;
  lists: PlannedList[];
  /** Documents containing every fetched list's trigram: the most a query can match. */
  candidates: number;
  /** Candidate texts read to settle the results. */
  checked: number;
}

// ------------------------------------------------------------------ requests

export interface OpenArgs {
  handle: number;
  /** Absolute base URL of the index, or null to read through getChunk RPC. */
  baseUrl: string | null;
}

export interface QueryArgs {
  handle: number;
  query: string;
  limit: number;
  /** Also read the lazy columns before replying. */
  includeLazy: boolean;
}

export interface RowsArgs {
  handle: number;
  docids: number[];
}

export interface PrefetchArgs {
  handle: number;
  query: string;
}

export interface HandleArgs {
  handle: number;
}

export interface WireHit {
  docid: number;
  tier: MatchTier;
  text: string;
  /** Eager columns other than the text column. */
  eager: Record<string, unknown>;
  /** Lazy columns, when requested. */
  lazy?: Record<string, unknown>;
}

export interface QueryReply {
  hits: WireHit[];
  columns: ColumnLayout;
  /** More matches exist beyond `limit`. */
  more: boolean;
  plan: QueryPlan;
  stats: FetchStats;
  ms: number;
}

export interface RowsReply {
  rows: Record<string, unknown>[];
  stats: FetchStats;
  ms: number;
}

export interface Ops {
  open: { args: OpenArgs; result: null };
  info: { args: HandleArgs; result: IndexManifest };
  query: { args: QueryArgs; result: QueryReply };
  rows: { args: RowsArgs; result: RowsReply };
  prefetch: { args: PrefetchArgs; result: FetchStats };
  clear: { args: HandleArgs; result: null };
}
export type OpName = keyof Ops;

export type ToWorker =
  | { type: "call"; id: number; op: OpName; args: unknown }
  | { type: "cancel"; id: number }
  | { type: "chunk"; id: number; ok: true; bytes: Uint8Array }
  | { type: "chunk"; id: number; ok: false; error: string };

export type FromWorker =
  | { type: "reply"; id: number; ok: true; result: unknown }
  | { type: "reply"; id: number; ok: false; error: { name: string; message: string } }
  | { type: "chunk"; id: number; handle: number; subpath: string; lo?: number; hi?: number };
