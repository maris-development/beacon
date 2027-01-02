import { describe, expect, it } from "vitest";
import type { RunningQuery } from "@maris-development/beacon-client";

import { findOwnQuery, readSummary } from "../src/lib/query-progress";

const running = (over: Partial<RunningQuery>): RunningQuery => ({
  query_id: "1",
  username: "admin",
  state: "running",
  started_at: "2027-01-01T00:00:00Z",
  elapsed_ms: 1000,
  cpu_time_ms: 0,
  result_num_rows: 0,
  query: { sql: "SELECT 1", output: null },
  ...over,
});

describe("findOwnQuery", () => {
  const own = { sql: "SELECT 1", username: "admin", elapsedMs: 1100 };

  it("takes the newest query with the same text and user", () => {
    const queries = [
      running({ query_id: "other user", username: "demo", elapsed_ms: 900 }),
      running({ query_id: "other text", query: { sql: "SELECT 2" }, elapsed_ms: 900 }),
      running({ query_id: "older", elapsed_ms: 1500 }),
      running({ query_id: "own" }),
    ];
    expect(findOwnQuery(queries, own)?.query_id).toBe("own");
  });

  it("ignores an earlier run of the same query", () => {
    expect(findOwnQuery([running({ elapsed_ms: 60_000 })], own)).toBeUndefined();
    expect(findOwnQuery([running({ state: "cancelling" })], own)).toBeUndefined();
  });

  it("works without a known user", () => {
    expect(findOwnQuery([running({})], { ...own, username: undefined })).toBeDefined();
  });
});

describe("readSummary", () => {
  it("shows the amount and the speed", () => {
    expect(readSummary({ rows: 3_000_000, bytes: 4096 }, 2000)).toBe(
      "Read 3M rows (1.5M rows/s) · 4.0 KB (2.0 KB/s)",
    );
  });

  it("leaves out what the scans did not count", () => {
    expect(readSummary({ rows: 1, bytes: 0 }, 0)).toBe("Read 1 row");
    expect(readSummary({ rows: 0, bytes: 0 }, 100)).toBe("");
  });
});
