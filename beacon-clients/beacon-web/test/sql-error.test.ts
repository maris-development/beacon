import { ApiError } from "@maris-development/beacon-client";
import { describe, expect, it } from "vitest";

import { errorMessage } from "../src/lib/errors";
import { lineAndColumn, locateSqlError } from "../src/lib/sql-error";

/** The marked parts as text, each with its offset. */
function marks(sql: string, message: string): string[] {
  return locateSqlError(sql, message).map(({ start, end }) => `${start}:${sql.slice(start, end)}`);
}

describe("locateSqlError", () => {
  it("marks the word at the position of the server", () => {
    const message = (line: number, column: number) =>
      `SQL error: ParserError("Expected: x, found: y at Line: ${line}, Column: ${column}")`;
    expect(marks("SELEC * FROM t", message(1, 1))).toEqual(["0:SELEC"]);
    expect(marks("SELECT a,\n  b c d\nFROM t", message(2, 7))).toEqual(["16:d"]);
    expect(marks("SELECT 1 WHERE a >> > 2", message(1, 21))).toEqual(["20:>"]);
    expect(marks("SELECT 1", message(3, 1))).toEqual([]);
    expect(marks("SELECT 1", message(0, 0))).toEqual([]);
  });

  it("counts a wide character as one column", () => {
    const message = "found `b` at Line: 1, Column: 14 after it";
    expect(marks("SELECT '🌊' a b c", message)).toEqual(["14:b"]);
  });

  it("marks an open text value to the end of its line", () => {
    const message = 'TokenizerError("Unterminated string literal at Line: 1, Column: 8")';
    expect(marks("SELECT 'abc FROM t\nWHERE 1", message)).toEqual(["7:'abc FROM t"]);
  });

  it("marks the last word when the text ends too early", () => {
    const message = 'SQL error: ParserError("Expected: identifier, found: EOF")';
    expect(marks("SELECT * FROM", message)).toEqual(["9:FROM"]);
    expect(marks("SELECT (1 +", message)).toEqual(["10:+"]);
  });

  it("marks each use of an unknown column", () => {
    const message = "Schema error: No field named tempp. Did you mean 'stations.temp'?\nValid fields are x.";
    const sql = "SELECT Tempp, 'tempp' -- tempp\nFROM t GROUP BY tempp";
    expect(marks(sql, message)).toEqual(["7:Tempp", "47:tempp"]);
    expect(marks("SELECT temp AS tempp FROM t WHERE tempp > 1", message)).toEqual(["34:tempp"]);
    expect(marks("SELECT s.tempp, tempp FROM s", message)).toEqual(["16:tempp"]);
  });

  it("reads a column with a table or with quotes", () => {
    expect(marks("SELECT nope, s.nope FROM t s", "No field named s.nope. Did")).toEqual(["15:nope"]);
    expect(marks('SELECT s."Temp x" FROM t s', 'No field named s."Temp x".')).toEqual(['9:"Temp x"']);
    expect(marks('SELECT "a.b", a FROM t', 'No field named "a.b". Did')).toEqual(['7:"a.b"']);
  });

  it("marks an unknown table and an unknown function", () => {
    const table = "table 'beacon.public.stationz' not found";
    expect(marks("SELECT * FROM stationz", table)).toEqual(["14:stationz"]);
    const fn = "Invalid function 'foo'.\nDid you mean 'cot'?";
    expect(marks("SELECT foo, FOO (1) FROM t", fn)).toEqual(["12:FOO"]);
  });

  it("marks nothing for another error", () => {
    expect(marks("SELECT 1", "Resources exhausted")).toEqual([]);
  });
});

describe("lineAndColumn", () => {
  it("counts from one", () => {
    expect(lineAndColumn("ab\n🌊c", 0)).toEqual({ line: 1, column: 1 });
    expect(lineAndColumn("ab\n🌊c", 5)).toEqual({ line: 2, column: 2 });
  });
});

describe("errorMessage", () => {
  const message = (body: string) => errorMessage(new ApiError(400, body, "/api/query"));

  it("reads a JSON string, and keeps any other body", () => {
    expect(message('"No field \\"a\\".\\nValid"')).toBe('No field "a".\nValid');
    expect(message("plain text")).toBe("plain text");
    expect(message('{"error":"x"}')).toBe('{"error":"x"}');
    expect(message("")).toBe("Request failed (HTTP 400)");
  });
});
