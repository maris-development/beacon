import { describe, expect, it } from "vitest";

import { failedSql, historySql, sqlText, toFailedQuery, toHistoryEntry, toPlan } from "../src/lib/query-history";
import { layoutPlan } from "../src/lib/plan";

describe("historySql", () => {
  it("sorts on the server and reads one row more than the page", () => {
    const sql = historySql({ sort: "execution_time_ms", descending: true, search: "", limit: 50 });
    expect(sql).toContain("FROM beacon.system.query_metrics");
    expect(sql).toContain("ORDER BY execution_time_ms DESC, finished_at DESC, query_id");
    expect(sql).toContain("LIMIT 51");
    expect(sql).not.toContain("node_metrics");
  });

  it("leaves out its own reads", () => {
    const sql = historySql({ sort: "finished_at", descending: false, search: "", limit: 1 });
    const marker = /^\/\* (.+?) \*\//.exec(sql)![1];
    expect(sql).toContain(`strpos(query, '/* ${marker} */') = 0`);
    expect(sql).toContain("ORDER BY finished_at ASC");
  });

  it("escapes the search text", () => {
    const sql = historySql({
      sort: "finished_at",
      descending: true,
      search: ` It's "50%"\n`,
      limit: 1,
    });
    // The query column holds JSON, so a double quote is stored with a backslash.
    expect(sql).toContain(`strpos(lower(query), lower('It''s \\"50%\\"')) > 0`);
    expect(sql).toContain(`strpos(lower(username), lower('It''s "50%"')) > 0`);
  });
});

describe("failed queries", () => {
  it("reads the newest first and also searches the error", () => {
    const sql = failedSql("no field", 50);
    expect(sql).toContain("FROM beacon.system.failed_queries");
    expect(sql).toContain("strpos(lower(error), lower('no field')) > 0");
    expect(sql).toContain("/* beacon-admin-history */') = 0");
    expect(sql).toContain("ORDER BY failed_at DESC, query_id\nLIMIT 51");
    expect(failedSql("", 50)).not.toContain("lower(error)");
  });

  it("reads a row", () => {
    const row = { query_id: "a", username: "demo", failed_at: 1000, query: '{"sql":"SELEC"}', execution_time_ms: 7n, error: "bad" };
    expect(toFailedQuery(row)).toEqual({
      queryId: "a",
      username: "demo",
      failedAt: new Date(1000),
      query: { sql: "SELEC" },
      durationMs: 7,
      error: "bad",
    });
  });
});

describe("toHistoryEntry", () => {
  it("reads a row with Arrow values", () => {
    const entry = toHistoryEntry({
      query_id: "a",
      username: "demo",
      finished_at: 1000,
      query: '{"sql":"SELECT 1","output":null}',
      execution_time_ms: 7n,
      result_num_rows: 3n,
      result_size_in_bytes: 20n,
    });
    expect(entry).toEqual({
      queryId: "a",
      username: "demo",
      finishedAt: new Date(1000),
      query: { sql: "SELECT 1", output: null },
      durationMs: 7,
      rows: 3,
      bytes: 20,
    });
  });

  it("keeps a query text that is not JSON", () => {
    expect(toHistoryEntry({ query: "SELECT" }).query).toBe("SELECT");
  });
});

describe("sqlText", () => {
  it("returns the SQL, or null for a JSON query", () => {
    expect(sqlText({ sql: "SELECT 1" })).toBe("SELECT 1");
    expect(sqlText({ select: ["a"] })).toBeNull();
    expect(sqlText(null)).toBeNull();
  });
});

describe("historySql with quotes", () => {
  it("finds the text in SQL and in a JSON query", () => {
    const sql = historySql({ sort: "finished_at", descending: true, search: '"select":', limit: 50 });
    expect(sql).toContain(`lower('\\"select\\":')`);
    expect(sql).toContain(`lower(query), lower('"select":')`);
  });
});

describe("toPlan", () => {
  it("turns the stored metrics into a plan with rows and time", () => {
    const plan = toPlan({
      operator: "FilterExec",
      metrics: { output_rows: 2, elapsed_compute: 3_000_000, output_bytes: 8 },
      children: [{ operator: "DataSourceExec", metrics: { output_rows: 10, elapsed_compute: 0 } }],
    })!;
    expect(plan.Extras).toEqual({ output_bytes: 8 });
    const { nodes, links } = layoutPlan(plan);
    expect(nodes.map((n) => [n.type, n.rows, n.timeMs])).toEqual([
      ["Result", 2, undefined],
      ["FilterExec", 2, 3],
      ["DataSourceExec", 10, 0],
    ]);
    expect(links.map((l) => l.rows)).toEqual([10, 2]);
  });

  it("returns null without metrics", () => {
    expect(toPlan(null)).toBeNull();
    expect(toPlan("x")).toBeNull();
  });
});
