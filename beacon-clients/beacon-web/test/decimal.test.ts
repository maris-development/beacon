import { describe, expect, it } from "vitest";

import { appendChunk, EMPTY_RESULT, type ArrowChunk } from "../src/lib/arrow-result";
import { DecimalValue } from "../src/lib/format";
import { cellText, cellValue, columnScales, rowOrder } from "../src/lib/result-grid";

describe("DecimalValue", () => {
  it("puts the point in the digits, without a loss", () => {
    const text = (digits: string, scale: number) => DecimalValue.of(digits, scale).text;
    expect([text("100", 2), text("-5", 2), text("7", 0), text("7", -2), text("0", -2)]).toEqual(["1.00", "-0.05", "7", "700", "0"]);
    expect(text("12345678901234567890123", 3)).toBe("12345678901234567890.123");
  });
});

describe("decimal and date columns", () => {
  const columns = [
    { name: "c", type: { scale: 2, toString: () => "Decimal[10e+2]" }, values: [1000, 200, null] },
    { name: "d", type: "Date32<DAY>", values: [1704067200000, null, 1704153600000] },
  ];
  const result = appendChunk(EMPTY_RESULT, {
    numRows: 3,
    schema: { fields: columns },
    getChildAt: (i: number) => ({ get: (row: number) => columns[i]!.values[row] }),
  } as unknown as ArrowChunk);

  it("shows and sorts the real values", () => {
    const text = (row: number, c: number) => cellText(cellValue(result, row, c), result.columns[c]!);
    expect([text(0, 0), text(1, 0), text(2, 0), text(0, 1), text(1, 1)]).toEqual(["10.00", "2.00", "", "2024-01-01", ""]);
    expect(rowOrder(result, { column: 0, descending: false })).toEqual([1, 0, 2]);
    expect(columnScales(result)).toEqual([10, 0]);
  });
});
