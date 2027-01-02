/** Reads the finished and the failed queries from `beacon.system`. */

import type { RawNode } from "@/lib/plan";

/** The columns that the list can sort on. */
export type HistorySort =
  | "finished_at"
  | "execution_time_ms"
  | "result_num_rows"
  | "result_size_in_bytes";

export interface HistoryRequest {
  sort: HistorySort;
  descending: boolean;
  search: string;
  limit: number;
  /** Only queries that finished at or after this time, in Unix milliseconds. */
  since?: number;
}

export interface HistoryEntry {
  queryId: string;
  username: string;
  finishedAt: Date;
  /** The request body: `{ sql }`, or a JSON query. */
  query: unknown;
  durationMs: number;
  rows: number;
  bytes: number;
}

/**
 * Starts each statement that reads the history. The server also records these
 * reads, and the marker keeps them out of the history and the dashboard.
 */
export const HISTORY_MARKER = "/* beacon-admin-history */";

function literal(text: string): string {
  return `'${text.replace(/'/g, "''")}'`;
}

/** The filter on the text and the user of a query, and on `more` columns. */
function searchFilter(search: string, more: string[] = []): string[] {
  const where = [`strpos(query, ${literal(HISTORY_MARKER)}) = 0`];
  const term = search.trim();
  if (term) {
    // SQL text has JSON escapes in the column. The text of a JSON query has none.
    const escaped = JSON.stringify(term).slice(1, -1);
    const matches = [`strpos(lower(query), lower(${literal(escaped)})) > 0`];
    if (escaped !== term) matches.push(`strpos(lower(query), lower(${literal(term)})) > 0`);
    for (const column of ["username", ...more]) {
      matches.push(`strpos(lower(${column}), lower(${literal(term)})) > 0`);
    }
    where.push(`(${matches.join(" OR ")})`);
  }
  return where;
}

/** The statement for one page, plus one row that tells if there are more. */
export function historySql({ sort, descending, search, limit, since }: HistoryRequest): string {
  const where = searchFilter(search);
  if (since !== undefined) where.push(`finished_at >= to_timestamp_millis(${since})`);
  const order = [`${sort} ${descending ? "DESC" : "ASC"}`];
  if (sort !== "finished_at") order.push("finished_at DESC");
  order.push("query_id");
  return [
    HISTORY_MARKER,
    "SELECT query_id, username, finished_at, query, execution_time_ms, result_num_rows, result_size_in_bytes",
    "FROM beacon.system.query_metrics",
    `WHERE ${where.join(" AND ")}`,
    `ORDER BY ${order.join(", ")}`,
    `LIMIT ${limit + 1}`,
  ].join("\n");
}

function parseQuery(value: unknown): unknown {
  try {
    return JSON.parse(String(value));
  } catch {
    return value;
  }
}

export function toHistoryEntry(row: Record<string, unknown>): HistoryEntry {
  return {
    queryId: String(row.query_id),
    username: String(row.username),
    finishedAt: new Date(Number(row.finished_at)),
    query: parseQuery(row.query),
    durationMs: Number(row.execution_time_ms),
    rows: Number(row.result_num_rows),
    bytes: Number(row.result_size_in_bytes),
  };
}

export interface FailedQuery {
  queryId: string;
  username: string;
  failedAt: Date;
  /** The request body: `{ sql }`, or a JSON query. */
  query: unknown;
  durationMs: number;
  error: string;
}

/** The newest failed queries, plus one row that tells if there are more. */
export function failedSql(search: string, limit: number): string {
  return [
    HISTORY_MARKER,
    "SELECT query_id, username, failed_at, query, execution_time_ms, error",
    "FROM beacon.system.failed_queries",
    `WHERE ${searchFilter(search, ["error"]).join(" AND ")}`,
    "ORDER BY failed_at DESC, query_id",
    `LIMIT ${limit + 1}`,
  ].join("\n");
}

export function toFailedQuery(row: Record<string, unknown>): FailedQuery {
  return {
    queryId: String(row.query_id),
    username: String(row.username),
    failedAt: new Date(Number(row.failed_at)),
    query: parseQuery(row.query),
    durationMs: Number(row.execution_time_ms),
    error: String(row.error),
  };
}

/** The SQL of a query, or null for a JSON query, which the editor cannot open. */
export function sqlText(query: unknown): string | null {
  if (!query || typeof query !== "object") return null;
  const sql = (query as Record<string, unknown>).sql;
  return typeof sql === "string" ? sql : null;
}

/** Turns the stored operator metrics into the plan shape of EXPLAIN ANALYZE. */
export function toPlan(value: unknown): RawNode | null {
  if (!value || typeof value !== "object") return null;
  const node = value as Record<string, unknown>;
  if (typeof node.operator !== "string") return null;
  const { output_rows, elapsed_compute, ...extras } = (node.metrics ?? {}) as Record<
    string,
    unknown
  >;
  const plan: RawNode = {
    "Node Type": node.operator,
    Extras: extras,
    Plans: (Array.isArray(node.children) ? node.children : []).map(toPlan).filter(Boolean),
  };
  if (output_rows !== undefined) plan["Actual Rows"] = output_rows;
  // The metric is in nanoseconds and the plan uses milliseconds.
  if (elapsed_compute !== undefined) plan["Actual Total Time"] = Number(elapsed_compute) / 1_000_000;
  return plan;
}
