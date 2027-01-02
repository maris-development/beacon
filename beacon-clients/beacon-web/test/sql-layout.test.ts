import { describe, expect, it } from "vitest";

import { createStatementText, layoutSql, sameOffset } from "../src/lib/sql-layout";

const lines = (...text: string[]) => text.join("\n");

describe("layoutSql", () => {
  it("puts each clause of a view on its own line", () => {
    expect(layoutSql("CREATE VIEW w AS SELECT * FROM stations WHERE temp > 11")).toBe(
      lines("CREATE VIEW w AS", "SELECT *", "FROM stations", "WHERE temp > 11"),
    );
  });

  it("puts each column and each option on its own line", () => {
    const sql =
      "CREATE EXTERNAL TABLE location (a INT, b DECIMAL(10,2)) STORED AS CSV PARTITIONED BY (a, b) " +
      "OPTIONS ('delimiter' ',', 'x' '(') LOCATION 'demo/a.csv'";
    expect(layoutSql(sql)).toBe(
      lines(
        "CREATE EXTERNAL TABLE location (",
        "  a INT,",
        "  b DECIMAL(10,2)",
        ")",
        "STORED AS CSV",
        "PARTITIONED BY (a, b)",
        "OPTIONS (",
        "  'delimiter' ',',",
        "  'x' '('",
        ")",
        "LOCATION 'demo/a.csv'",
      ),
    );
  });

  it("indents a subquery and keeps functions on one line", () => {
    const sql =
      "WITH a AS (SELECT left(b, 2), EXTRACT(YEAR FROM t) FROM s), c AS (SELECT 1) " +
      "SELECT count(*) FILTER (WHERE x AND y) FROM a LEFT JOIN c ON a.b IS DISTINCT FROM c.b " +
      "WHERE t BETWEEN 1 AND 2 AND CASE WHEN p AND q THEN r END OR z";
    expect(layoutSql(sql)).toBe(
      lines(
        "WITH a AS (",
        "  SELECT left(b, 2), EXTRACT(YEAR FROM t)",
        "  FROM s",
        "),",
        "c AS (",
        "  SELECT 1",
        ")",
        "SELECT count(*) FILTER (WHERE x AND y)",
        "FROM a",
        "LEFT JOIN c ON a.b IS DISTINCT FROM c.b",
        "WHERE t BETWEEN 1 AND 2",
        "  AND CASE WHEN p AND q THEN r END",
        "  OR z",
      ),
    );
  });

  it("gives each column of a long list its own line", () => {
    const names = ["first_long_column", "second_long_column", "third_long_column", "fourth"];
    expect(layoutSql(`SELECT DISTINCT ${names.join(", ")} FROM t UNION ALL SELECT 1, 2`)).toBe(
      lines(
        "SELECT DISTINCT",
        "  first_long_column,",
        "  second_long_column,",
        "  third_long_column,",
        "  fourth",
        "FROM t",
        "UNION ALL",
        "SELECT 1, 2",
      ),
    );
  });

  it("keeps each comment at its place", () => {
    const sql = lines(
      "-- Top note",
      "select a, -- first",
      "  /* second */",
      "  b from t -- source",
      "-- Only warm",
      "where a > 1 -- from here",
      "and b = 2",
      "-- The end",
    );
    const result = lines(
      "-- Top note",
      "SELECT",
      "  a, -- first",
      "  /* second */",
      "  b",
      "FROM t -- source",
      "-- Only warm",
      "WHERE a > 1 -- from here",
      "  AND b = 2",
      "-- The end",
    );
    expect(layoutSql(sql)).toBe(result);
    expect(layoutSql(result)).toBe(result);
  });

  it("puts a comment in a condition or a function on its own line", () => {
    expect(layoutSql("SELECT max(a -- note\n) FROM t")).toBe(lines("SELECT max(a -- note", "  )", "FROM t"));
    expect(layoutSql("SELECT a /* x */ + 1 FROM t")).toBe(lines("SELECT a /* x */ + 1", "FROM t"));
    expect(layoutSql("-- only a note")).toBe("-- only a note");
  });

  it("gives keywords upper case, and keeps names", () => {
    expect(layoutSql('select Max(Temp) as "from",t.end from T t where x is not null order by 1 desc')).toBe(
      lines('SELECT Max(Temp) AS "from", t.end', "FROM T t", "WHERE x IS NOT NULL", "ORDER BY 1 DESC"),
    );
  });

  it("gives the words of a window and a create statement upper case", () => {
    const sql = "create view v as select sum(a) over (partition by location order by b) from t";
    expect(layoutSql(sql)).toBe(
      lines("CREATE VIEW v AS", "SELECT sum(a) OVER (PARTITION BY location ORDER BY b)", "FROM t"),
    );
  });

  it("starts a new line after each statement", () => {
    expect(layoutSql("select 1; select a from b;")).toBe(lines("SELECT 1;", "SELECT a", "FROM b;"));
  });

  it("does not change text values and quoted names", () => {
    expect(layoutSql(`SELECT 'a  FROM ''b', "x  WHERE y" FROM t`)).toBe(
      lines(`SELECT 'a  FROM ''b', "x  WHERE y"`, "FROM t"),
    );
  });

  it("gives the same text for text with a layout, and for broken text", () => {
    const sql = "CREATE TABLE t AS SELECT a FROM (SELECT b FROM c WHERE d = 1 AND e = 2) AS f";
    expect(layoutSql(layoutSql(sql))).toBe(layoutSql(sql));
    expect(layoutSql("SELECT ) (")).toBe("SELECT ) (");
    expect(layoutSql("")).toBe("");
  });
});

describe("sameOffset", () => {
  it("finds the same character after the layout", () => {
    const before = "select a   from t where x = 1";
    const after = layoutSql(before);
    for (const word of ["a ", "t ", "x "]) {
      const offset = sameOffset(before, after, before.indexOf(` ${word}`) + 2);
      expect(after.slice(0, offset).trimEnd().endsWith(word.trim())).toBe(true);
    }
    expect(sameOffset(before, after, before.length)).toBe(after.length);
    expect(sameOffset(before, after, 0)).toBe(0);
  });
});

describe("createStatementText", () => {
  it("warns about hidden secret values", () => {
    const secret = "CREATE EXTERNAL TABLE t STORED AS CSV OPTIONS ('password' '***') LOCATION 'x'";
    expect(createStatementText(secret)).toMatch(/^-- Beacon hides secret values.*\nCREATE EXTERNAL/);
    expect(createStatementText("CREATE TABLE t (a INT)")).toMatch(/^CREATE/);
  });
});
