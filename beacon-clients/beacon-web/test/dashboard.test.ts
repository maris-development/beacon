import { describe, expect, it } from "vitest";

import {
  RANGES,
  axisTicks,
  bucketsSql,
  lineRuns,
  rangeStart,
  toBuckets,
  toNumbers,
} from "../src/lib/dashboard";
import { HISTORY_MARKER, historySql } from "../src/lib/query-history";

const HOUR = 3_600_000;
const DAY = RANGES.find((range) => range.id === "24h")!;
const NOW = Date.UTC(2027, 0, 1, 16, 25);

describe("rangeStart", () => {
  it("starts on a full bar and ends with the present one", () => {
    for (const range of RANGES) {
      const start = rangeStart(range, NOW);
      const end = start + range.buckets * range.bucketMs;
      expect(start % range.bucketMs).toBe(0);
      expect(end).toBeGreaterThan(NOW);
      expect(end - range.bucketMs).toBeLessThanOrEqual(NOW);
    }
  });
});

describe("the statements", () => {
  it("count each query once and hide their own reads", () => {
    const sql = bucketsSql(DAY, 1000);
    expect(sql.startsWith(HISTORY_MARKER)).toBe(true);
    expect(sql).toContain("INTERVAL '3600 seconds'");
    expect(sql).toContain("GROUP BY query_id");
    expect(sql).toContain("to_timestamp_millis(1000)");
  });

  it("limit the slowest queries to the period", () => {
    const request = { sort: "execution_time_ms", descending: true, search: "", limit: 10 } as const;
    expect(historySql({ ...request, since: 5 })).toContain("finished_at >= to_timestamp_millis(5)");
    expect(historySql(request)).not.toContain("to_timestamp_millis");
  });
});

describe("toBuckets", () => {
  it("fills the bars without a query", () => {
    const since = rangeStart(DAY, NOW);
    const rows = [{ bucket: since + HOUR, queries: 3n, median_ms: 4, p95_ms: 90, input_rows: 12n }];
    const buckets = toBuckets(rows, DAY, since);
    expect(buckets).toHaveLength(24);
    expect(buckets[0]).toEqual({ start: since, queries: 0, inputRows: 0, medianMs: null, p95Ms: null });
    expect(buckets[1]).toEqual({
      start: since + HOUR,
      queries: 3,
      inputRows: 12,
      medianMs: 4,
      p95Ms: 90,
    });
  });

  it("handles a history without rows", () => {
    expect(toNumbers({ queries: 0, median_ms: null, p95_ms: null, input_rows: null })).toEqual({
      queries: 0,
      inputRows: 0,
      medianMs: null,
      p95Ms: null,
    });
  });
});

describe("axisTicks", () => {
  it("uses round steps that reach the largest value", () => {
    expect(axisTicks(60)).toEqual([0, 20, 40, 60]);
    expect(axisTicks(7210)).toEqual([0, 5000, 10000]);
    expect(axisTicks(0.6)).toEqual([0, 0.2, 0.4, 0.6]);
  });

  it("has no fractions for counts and no empty axis", () => {
    expect(axisTicks(1, true)).toEqual([0, 1]);
    expect(axisTicks(2, true)).toEqual([0, 1, 2]);
    expect(axisTicks(0)).toEqual([0, 1]);
  });
});

describe("lineRuns", () => {
  it("breaks the line at an empty bar", () => {
    expect(lineRuns([1, 2, null, 0, null, null, 5, 6])).toEqual([[0, 1], [3], [6, 7]]);
    expect(lineRuns([null, null])).toEqual([]);
  });
});
