/** The speed numbers of a query: what it has read and how fast. */

import type { RunningQuery } from "@maris-development/beacon-client";

import { formatBytes, formatCompact } from "@/lib/format";
import { queryText } from "@/lib/running-queries";

/** The rows and bytes that the scans of a query have read. */
export interface QueryRead {
  rows: number;
  bytes: number;
}

/** The local clock and the server clock can differ by this much. */
const TOLERANCE_MS = 500;

/**
 * Finds the query that this page started. The server sends the query id only
 * with the first rows, so the text, the user and the age identify it.
 */
export function findOwnQuery(
  queries: RunningQuery[],
  own: { sql: string; username?: string; elapsedMs: number },
): RunningQuery | undefined {
  return queries
    .filter(
      (query) =>
        query.state !== "cancelling" &&
        queryText(query.query) === own.sql &&
        (own.username === undefined || query.username === own.username) &&
        query.elapsed_ms <= own.elapsedMs + TOLERANCE_MS,
    )
    .sort((a, b) => a.elapsed_ms - b.elapsed_ms)[0];
}

/** One line, e.g. "Read 3M rows (1.5M rows/s) · 24.0 MB (12.0 MB/s)". */
export function readSummary(read: QueryRead, elapsedMs: number): string {
  const seconds = elapsedMs / 1000;
  const parts: string[] = [];
  if (read.rows > 0) {
    const speed = seconds > 0 ? ` (${formatCompact(read.rows / seconds)} rows/s)` : "";
    parts.push(`${formatCompact(read.rows)} ${read.rows === 1 ? "row" : "rows"}${speed}`);
  }
  if (read.bytes > 0) {
    const speed = seconds > 0 ? ` (${formatBytes(Math.round(read.bytes / seconds))}/s)` : "";
    parts.push(`${formatBytes(read.bytes)}${speed}`);
  }
  return parts.length > 0 ? `Read ${parts.join(" · ")}` : "";
}
