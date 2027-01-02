import { describe, expect, it } from "vitest";

import type { ArrowResult } from "../src/lib/arrow-result";
import { formatShare, parseProfile, profileSql } from "../src/lib/column-profile";

/** A result with one row. */
function row(values: Record<string, unknown>): ArrowResult {
  return {
    columns: Object.keys(values).map((name) => ({ name, type: "", numeric: false, timestamp: false })),
    chunks: [
      { offset: 0, numRows: 1, vectors: Object.values(values).map((v) => ({ get: () => v }) as never) },
    ],
    numRows: 1,
  };
}

describe("profileSql", () => {
  it("leaves NaN out of the numbers of a float column", () => {
    const sql = profileSql("stations", "temp", "Float64");
    expect(sql).toContain('count(*) FILTER (WHERE isnan("temp")) AS "nan"');
    expect(sql).toContain('CAST(max("temp") FILTER (WHERE NOT isnan("temp")) AS VARCHAR) AS "max"');
    expect(sql).toContain('CAST(avg("temp") FILTER (WHERE NOT isnan("temp")) AS DOUBLE) AS "mean"');
    expect(sql).toMatch(/\nFROM stations$/);
  });

  it("asks only what the type can answer", () => {
    for (const type of ["Int64", "UInt8", "Decimal128(10, 2)"]) {
      expect(profileSql("t", "x", type)).toContain("avg(");
      expect(profileSql("t", "x", type)).not.toContain("isnan");
    }
    for (const type of ["Utf8", "Timestamp(Microsecond)", "Boolean", "Interval(DayTime)"]) {
      expect(profileSql("t", "x", type)).toContain("min(");
      expect(profileSql("t", "x", type)).not.toContain("avg(");
    }
    for (const type of ["List<Utf8>", "LargeList<Int8>", "Struct(a)", "BinaryView", "FixedSizeBinary(16)"]) {
      expect(profileSql("t", "x", type)).not.toMatch(/min\(|distinct/);
    }
  });

  it("quotes the column", () => {
    expect(profileSql("t", 'a"b', "Utf8")).toContain('count("a""b") AS "filled"');
  });
});

describe("parseProfile", () => {
  it("reads the numbers of a float column", () => {
    const values = { rows: 10n, filled: 7n, nan: 2n, distinct: 6n, min: "1.0", max: "9.5", mean: 4 };
    expect(parseProfile(row(values))).toEqual({
      rows: 10,
      empty: 3,
      nan: 2,
      distinct: 5,
      min: "1.0",
      max: "9.5",
      mean: 4,
    });
  });

  it("keeps the numbers that the type does not have empty", () => {
    expect(parseProfile(row({ rows: 4n, filled: 4n }))).toEqual({
      rows: 4,
      empty: 0,
      nan: null,
      distinct: null,
      min: null,
      max: null,
      mean: null,
    });
  });
});

describe("formatShare", () => {
  it("shows 0% and 100% only when they are exact", () => {
    expect(formatShare(0, 0)).toBe("0%");
    expect(formatShare(0, 9)).toBe("0%");
    expect(formatShare(9, 9)).toBe("100%");
    expect(formatShare(1, 3)).toBe("33.3%");
    expect(formatShare(1, 1e6)).toBe("<0.1%");
    expect(formatShare(999_999, 1e6)).toBe(">99.9%");
  });
});
