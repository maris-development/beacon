import { describe, expect, it } from "vitest";

import { findStatement, findTarget, splitStatements } from "../src/lib/sql-statements";

const texts = (sql: string) => splitStatements(sql).map(({ start, end }) => sql.slice(start, end));

/** The target of a text with `|` at the cursor, or at both ends of the selection. */
function target(marked: string) {
  const sql = marked.replaceAll("|", "");
  const start = marked.indexOf("|");
  const found = findTarget(sql, { start, end: Math.max(start, marked.lastIndexOf("|") - 1) });
  return found && [found.statement, sql.slice(found.start, found.end)];
}

describe("splitStatements", () => {
  it("splits at the sign, and not inside text, names, comments or a body", () => {
    expect(texts("SELECT ';' AS \";\"; /* ; */ SELECT 2 -- ;\n; CREATE FUNCTION f() AS $$ a; b $$;")).toEqual([
      "SELECT ';' AS \";\"",
      "SELECT 2 -- ;",
      "CREATE FUNCTION f() AS $$ a; b $$",
    ]);
  });

  it("leaves out empty parts, and a comment behind the sign", () => {
    expect(texts("; SELECT 1; -- first\n-- second\nSELECT 2;;\n-- end")).toEqual([
      "SELECT 1",
      "-- second\nSELECT 2",
    ]);
    expect(texts(" -- nothing")).toEqual([]);
  });
});

describe("findTarget", () => {
  it("takes the statement at the cursor, or the one before it", () => {
    expect(target("SEL|ECT 1;\nSELECT 2")).toEqual([1, "SELECT 1"]);
    expect(target("SELECT 1;|\n\nSELECT 2")).toEqual([1, "SELECT 1"]);
    expect(target("SELECT 1;\n|\nSELECT 2")).toEqual([1, "SELECT 1"]);
    expect(target("SELECT 1;\n|SELECT 2")).toEqual([2, "SELECT 2"]);
    expect(target("SELECT 1;\nSELECT 2;\n|")).toEqual([2, "SELECT 2"]);
    expect(target("|\n SELECT 1")).toEqual([1, "SELECT 1"]);
    expect(target("| ")).toBeNull();
  });

  it("takes a selection, but not one word", () => {
    expect(target("SELECT * FROM (| SELECT 1 |) x; SELECT 2")).toEqual([null, "SELECT 1"]);
    expect(target("SELECT 1; SELECT |temp| FROM t")).toEqual([2, "SELECT temp FROM t"]);
    expect(target("SELECT 1; SELECT| |2")).toEqual([2, "SELECT 2"]);
  });
});

describe("findStatement", () => {
  it("finds the full statement before a part of another one", () => {
    const sql = "SELECT a FROM t2; SELECT a FROM t;";
    expect(findStatement(sql, "SELECT a FROM t")).toBe(18);
    expect(findStatement(sql, "a FROM")).toBe(7);
    expect(findStatement(sql, "SELECT b")).toBe(-1);
  });
});
