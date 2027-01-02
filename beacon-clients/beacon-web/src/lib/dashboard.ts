/** Queries and chart logic for the dashboard of finished queries. */

import { HISTORY_MARKER } from "@/lib/query-history";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

export interface DashboardRange {
  id: string;
  label: string;
  /** The time that one bar covers, in milliseconds. */
  bucketMs: number;
  buckets: number;
}

export const RANGES: readonly DashboardRange[] = [
  { id: "1h", label: "1 hour", bucketMs: 2 * MINUTE, buckets: 30 },
  { id: "24h", label: "24 hours", bucketMs: HOUR, buckets: 24 },
  { id: "7d", label: "7 days", bucketMs: 6 * HOUR, buckets: 28 },
  { id: "30d", label: "30 days", bucketMs: 24 * HOUR, buckets: 30 },
];

/** The start of the first bar. The last bar holds the present moment. */
export function rangeStart(range: DashboardRange, now: number): number {
  const current = Math.floor(now / range.bucketMs) * range.bucketMs;
  return current - (range.buckets - 1) * range.bucketMs;
}

/** One row for each query. `CREATE TABLE AS` stores two rows with one id. */
function finishedSince(since: number): string {
  return [
    "(SELECT query_id, max(finished_at) AS finished_at,",
    "max(execution_time_ms) AS duration_ms, max(input_rows) AS input_rows",
    "FROM beacon.system.query_metrics",
    `WHERE finished_at >= to_timestamp_millis(${since})`,
    `AND strpos(query, '${HISTORY_MARKER}') = 0`,
    "GROUP BY query_id)",
  ].join(" ");
}

const NUMBERS = [
  "count(*) AS queries",
  "approx_percentile_cont(duration_ms, 0.5) AS median_ms",
  "approx_percentile_cont(duration_ms, 0.95) AS p95_ms",
  "sum(input_rows) AS input_rows",
].join(", ");

export function bucketsSql(range: DashboardRange, since: number): string {
  const bucket = `date_bin(INTERVAL '${range.bucketMs / 1000} seconds', finished_at)`;
  return [
    HISTORY_MARKER,
    `SELECT ${bucket} AS bucket, ${NUMBERS}`,
    `FROM ${finishedSince(since)}`,
    "GROUP BY bucket ORDER BY bucket",
  ].join("\n");
}

export function totalsSql(since: number): string {
  return [HISTORY_MARKER, `SELECT ${NUMBERS}`, `FROM ${finishedSince(since)}`].join("\n");
}

export interface QueryNumbers {
  queries: number;
  inputRows: number;
  /** Null when no query finished. */
  medianMs: number | null;
  p95Ms: number | null;
}

export interface Bucket extends QueryNumbers {
  start: number;
}

export function toNumbers(row: Record<string, unknown> | undefined): QueryNumbers {
  const queries = Number(row?.queries ?? 0);
  return {
    queries,
    inputRows: Number(row?.input_rows ?? 0),
    medianMs: queries > 0 ? Number(row?.median_ms) : null,
    p95Ms: queries > 0 ? Number(row?.p95_ms) : null,
  };
}

/** All bars of the range. A bar without a query has zeros. */
export function toBuckets(
  rows: Record<string, unknown>[],
  range: DashboardRange,
  since: number,
): Bucket[] {
  const byStart = new Map(rows.map((row) => [Number(row.bucket), row]));
  return Array.from({ length: range.buckets }, (_, i) => {
    const start = since + i * range.bucketMs;
    return { start, ...toNumbers(byStart.get(start)) };
  });
}

/** Axis values from 0 to a round number at or above `max`. */
export function axisTicks(max: number, whole = false): number[] {
  if (!(max > 0)) return [0, 1];
  const rough = max / 3;
  const power = 10 ** Math.floor(Math.log10(rough));
  let step = [1, 2, 5, 10].map((n) => n * power).find((n) => n >= rough * 0.999)!;
  if (whole) step = Math.max(1, step);
  const count = Math.ceil(max / step - 1e-9);
  return Array.from({ length: count + 1 }, (_, i) => Number((i * step).toPrecision(12)));
}

/** The time of a bar: a clock time, or a day for a long range. */
export function bucketLabel(start: number, range: DashboardRange, long = false): string {
  const date = new Date(start);
  const day = date.toLocaleDateString(undefined, { month: "short", day: "numeric" });
  const clock = date.toLocaleTimeString(undefined, { hour: "2-digit", minute: "2-digit" });
  if (long) return `${day}, ${clock}`;
  return range.bucketMs * range.buckets > 24 * HOUR ? day : clock;
}

/** The parts of a line between empty bars. */
export function lineRuns(values: (number | null)[]): number[][] {
  const runs: number[][] = [];
  let current: number[] = [];
  values.forEach((value, i) => {
    if (value !== null) {
      if (current.length === 0) runs.push(current);
      current.push(i);
    } else {
      current = [];
    }
  });
  return runs;
}
