import { describe, expect, it } from "vitest";

import type { ArrowResult, ResultColumn } from "../src/lib/arrow-result";
import {
  barFraction,
  cellValue,
  columnScales,
  nextSort,
  rowOrder,
  toTsv,
  typeLabel,
} from "../src/lib/result-grid";

const column = (name: string, type: string, numeric: boolean): ResultColumn => ({
  name,
  type,
  numeric,
  timestamp: false,
});

/** Builds a result from chunks of columns, as batches arrive. */
function resultOf(columns: ResultColumn[], ...chunks: unknown[][][]): ArrowResult {
  let offset = 0;
  const built = chunks.map((data) => {
    const numRows = data[0]!.length;
    const vectors = data.map((values) => ({ get: (i: number) => values[i] }));
    const chunk = { offset, numRows, vectors: vectors as never };
    offset += numRows;
    return chunk;
  });
  return { columns, chunks: built, numRows: offset };
}

const RESULT = resultOf(
  [column("station", "Utf8", false), column("temp", "Float64", true), column("n", "Int64", true)],
  [
    ["B", "a"],
    [10, null],
    [9n, 100n],
  ],
  [
    ["C", "A"],
    [-20, Number.NaN],
    [20n, 9007199254740993n],
  ],
);

describe("rowOrder", () => {
  it("keeps the order of the query without a sort", () => {
    expect(rowOrder(RESULT, null)).toEqual([0, 1, 2, 3]);
  });

  it("sorts numbers over all chunks and puts blanks last", () => {
    expect(rowOrder(RESULT, { column: 1, descending: false })).toEqual([2, 0, 1, 3]);
    expect(rowOrder(RESULT, { column: 1, descending: true })).toEqual([0, 2, 1, 3]);
  });

  it("sorts 64-bit integers by value and not by text", () => {
    expect(rowOrder(RESULT, { column: 2, descending: false })).toEqual([0, 2, 1, 3]);
  });

  it("sorts text", () => {
    expect(rowOrder(RESULT, { column: 0, descending: false })).toEqual([3, 0, 2, 1]);
  });
});

describe("nextSort", () => {
  it("goes from ascending to descending to none", () => {
    const up = nextSort(null, 1);
    const down = nextSort(up, 1);
    expect(up).toEqual({ column: 1, descending: false });
    expect(down).toEqual({ column: 1, descending: true });
    expect(nextSort(down, 1)).toBeNull();
    expect(nextSort(down, 2)).toEqual({ column: 2, descending: false });
  });
});

describe("bars", () => {
  it("compares a value with the largest absolute value of its column", () => {
    const scales = columnScales(RESULT);
    expect(scales[0]).toBe(0);
    expect(scales[1]).toBe(20);
    expect(barFraction(10, 20)).toBe(0.5);
    expect(barFraction(-20, 20)).toBe(1);
  });

  it("draws no bars for a single row", () => {
    expect(columnScales(resultOf([column("n", "Int64", true)], [[5]]))).toEqual([0]);
  });

  it("draws no bar for a blank value or a column of zeros", () => {
    expect(barFraction(null, 20)).toBe(0);
    expect(barFraction(Number.NaN, 20)).toBe(0);
    expect(barFraction(0, 0)).toBe(0);
  });
});

describe("cells", () => {
  it("reads a cell from the right chunk", () => {
    expect(cellValue(RESULT, 2, 0)).toBe("C");
    expect(cellValue(RESULT, 9, 0)).toBeUndefined();
  });

  it("quotes tabs, line ends and quotes in the copied text", () => {
    const result = resultOf([column("a", "Utf8", false), column("b", "Utf8", false)], [
      ["x\ty", 'say "hi"'],
      [null, "ok"],
    ]);
    expect(toTsv(result)).toBe('a\tb\n"x\ty"\t\n"say ""hi"""\tok');
  });

  it("copies the rows in the order on screen", () => {
    const result = resultOf([column("n", "Int64", true)], [[1, 3]], [[2]]);
    expect(toTsv(result, { column: 0, descending: true })).toBe("n\n3\n2\n1");
  });

  it("shortens only the timestamp type", () => {
    expect(typeLabel("Timestamp<MICROSECOND, UTC>")).toBe("Timestamp");
    expect(typeLabel("List<Utf8>")).toBe("List<Utf8>");
  });
});
