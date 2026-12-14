import { describe, expect, it } from "vitest";

import { formatDuration, queryText } from "../src/lib/running-queries";

describe("formatDuration", () => {
  it("shows milliseconds below one second", () => {
    expect(formatDuration(0)).toBe("0 ms");
    expect(formatDuration(999)).toBe("999 ms");
  });

  it("shows seconds with one decimal below one minute", () => {
    expect(formatDuration(1000)).toBe("1.0 s");
    expect(formatDuration(59_940)).toBe("59.9 s");
  });

  it("shows minutes and seconds below one hour", () => {
    expect(formatDuration(60_000)).toBe("1 m 00 s");
    expect(formatDuration(125_000)).toBe("2 m 05 s");
  });

  it("shows hours and minutes from one hour", () => {
    expect(formatDuration(3_600_000)).toBe("1 h 00 m");
    expect(formatDuration(5_520_000)).toBe("1 h 32 m");
  });
});

describe("queryText", () => {
  it("shows the SQL of a SQL query", () => {
    expect(queryText({ sql: "SELECT 1" })).toBe("SELECT 1");
  });

  it("shows a JSON query as JSON", () => {
    expect(queryText({ from: "t", select: ["a"] })).toBe('{"from":"t","select":["a"]}');
  });
});
