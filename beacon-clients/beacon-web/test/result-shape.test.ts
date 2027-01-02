import { describe, expect, it } from "vitest";

import type { ResultColumn } from "../src/lib/arrow-result";
import { canShape, NO_SHAPE, shapeColumns, shapeSql, valueProblem, type FilterOp, type ShapeColumn } from "../src/lib/result-shape";

const column = (name: string, type: string) => ({ name, type }) as ResultColumn;
const temp: ShapeColumn = { name: "temp", kind: "float" };
const name: ShapeColumn = { name: 'a"b', kind: "text" };
const time: ShapeColumn = { name: "t", kind: "time" };
const where = (of: ShapeColumn, op: FilterOp, value = "") =>
  shapeSql("SELECT 1", { sort: null, filters: [{ column: of, op, value }] }).split("WHERE ")[1];

describe("shapeColumns", () => {
  it("names repeated columns as the server does, and reads the kinds", () => {
    const columns = [
      column("temp", "Float64"),
      column("temp", "Int32"),
      column("s", "Dictionary<Int32, Utf8>"),
      column("t", "Timestamp<NANOSECOND>"),
      column("d", "Date32<DAY>"),
      column("b", "Bool"),
      column("l", "List<Int64>"),
    ];
    expect(shapeColumns(columns).map((c) => `${c.name} ${c.kind}`)).toEqual([
      "temp float", "temp:1 number", "s text", "t time", "d date", "b boolean", "l other",
    ]);
  });
});

describe("shapeSql", () => {
  it("sorts with empty values and NaN last", () => {
    expect(shapeSql("SELECT 1; -- end", { sort: { column: temp, descending: true }, filters: [] }, 501)).toBe(
      'SELECT * FROM (\nSELECT 1\n) AS result\nORDER BY CASE WHEN isnan("temp") THEN NULL ELSE "temp" END DESC NULLS LAST\nLIMIT 501',
    );
  });

  it("keeps the order of the query, unless it has a limit or the user sorts", () => {
    const kept = (sql: string, shape = NO_SHAPE) => shapeSql(sql, shape).includes("LIMIT 9223372036854775807");
    expect(kept("SELECT a FROM t ORDER BY a")).toBe(true);
    expect(kept("SELECT a FROM t ORDER BY a LIMIT 5")).toBe(false);
    expect(kept("SELECT row_number() OVER (ORDER BY a) FROM t")).toBe(false);
    expect(kept("SELECT a FROM t ORDER BY a", { sort: { column: temp, descending: false }, filters: [] })).toBe(false);
  });

  it("quotes names and values", () => {
    expect(where(name, "contains", "O'Hara")).toBe(`strpos(lower(CAST("a""b" AS VARCHAR)), lower('O''Hara')) > 0`);
    expect(where(temp, ">", " 12.5 ")).toBe('"temp" > 12.5 AND NOT isnan("temp")');
    expect(where(time, ">=", "2024-01-31T12:00")).toBe(`"t" >= '2024-01-31 12:00:00'`);
    expect(where(time, "day", "2024-01-31")).toBe(`CAST("t" AS DATE) = CAST('2024-01-31' AS DATE)`);
  });
});

describe("valueProblem", () => {
  it("refuses a value that does not fit the column", () => {
    expect(valueProblem({ column: temp, op: ">", value: "1 OR true" })).toContain("number");
    expect(valueProblem({ column: temp, op: ">", value: "-1.5e3" })).toBeNull();
    expect(valueProblem({ column: time, op: "day", value: "2024-01-31 12:00" })).toContain("day");
    expect(valueProblem({ column: name, op: "=", value: "" })).toContain("text");
    expect(valueProblem({ column: name, op: "empty", value: "" })).toBeNull();
  });
});

describe("canShape", () => {
  it("accepts queries only", () => {
    expect(["-- x\nselect 1", "WITH a AS (SELECT 1) SELECT * FROM a", "(SELECT 1)"].every(canShape)).toBe(true);
    expect(["SHOW TABLES", "EXPLAIN SELECT 1", "DROP TABLE t", ""].some(canShape)).toBe(false);
  });
});
