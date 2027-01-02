/** Sort, scale and copy logic for the results grid. */

import type { ArrowResult, ResultColumn } from "@/lib/arrow-result";
import { DecimalValue, formatCell, formatDay, formatTimestamp } from "@/lib/format";

export interface GridSort {
  column: number;
  descending: boolean;
}

/** The next sort after a click on a header: ascending, descending, none. */
export function nextSort(sort: GridSort | null, column: number): GridSort | null {
  if (sort?.column !== column) return { column, descending: false };
  return sort.descending ? null : { column, descending: true };
}

/** The value of one cell. `row` counts over all chunks. */
export function cellValue(result: ArrowResult, row: number, column: number): unknown {
  for (const chunk of result.chunks) {
    if (row < chunk.offset + chunk.numRows) return chunk.vectors[column]?.get(row - chunk.offset);
  }
  return undefined;
}

export function cellText(value: unknown, column: ResultColumn): string {
  if (column.type.startsWith("Date")) return formatDay(value);
  return column.timestamp ? formatTimestamp(value) : formatCell(value);
}

/** All values of one column, in query order. */
export function columnValues(result: ArrowResult, column: number): unknown[] {
  const values: unknown[] = [];
  for (const chunk of result.chunks) {
    const vector = chunk.vectors[column];
    for (let i = 0; i < chunk.numRows; i++) values.push(vector?.get(i));
  }
  return values;
}

/** True for a value without an order: null or NaN. */
function isBlank(value: unknown): boolean {
  return value === null || value === undefined || Number.isNaN(value);
}

function compare(a: unknown, b: unknown): number {
  const ordered = (v: unknown) =>
    ["number", "bigint", "boolean"].includes(typeof v) || v instanceof Date || v instanceof DecimalValue;
  if (ordered(a) && ordered(b)) {
    const [x, y] = [a as number, b as number];
    return x < y ? -1 : x > y ? 1 : 0;
  }
  const [x, y] = [formatCell(a), formatCell(b)];
  return x < y ? -1 : x > y ? 1 : 0;
}

/** The row numbers in display order. Blank values come last in both directions. */
export function rowOrder(result: ArrowResult, sort: GridSort | null): number[] {
  const rows = Array.from({ length: result.numRows }, (_, i) => i);
  if (!sort) return rows;
  const values = columnValues(result, sort.column);
  const direction = sort.descending ? -1 : 1;
  return rows.sort((a, b) => {
    const [blankA, blankB] = [isBlank(values[a]), isBlank(values[b])];
    if (blankA || blankB) return Number(blankA) - Number(blankB) || a - b;
    return direction * compare(values[a], values[b]) || a - b;
  });
}

/**
 * The largest absolute value of each number column. 0 means no bars. One row
 * has nothing to compare with, so it gets none.
 */
export function columnScales(result: ArrowResult): number[] {
  return result.columns.map((column, c) => {
    if (!column.numeric || result.numRows < 2) return 0;
    let largest = 0;
    for (const value of columnValues(result, c)) {
      const size = isBlank(value) ? 0 : Math.abs(Number(value));
      if (Number.isFinite(size) && size > largest) largest = size;
    }
    return largest;
  });
}

/** The bar of a number cell as a fraction of the cell, 0 to 1. */
export function barFraction(value: unknown, scale: number): number {
  if (scale === 0 || isBlank(value)) return 0;
  return Math.min(1, Math.abs(Number(value)) / scale);
}

/** A short type label. The unit, zone and scale stay in the tooltip. */
export function typeLabel(type: string): string {
  return /^(Timestamp|Date|Decimal)/.exec(type)?.[0] ?? type;
}

function tsvField(text: string): string {
  return /[\t\n\r"]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text;
}

/** All rows in display order as tab-separated text, which a spreadsheet can paste. */
export function toTsv(result: ArrowResult, sort: GridSort | null = null): string {
  const lines = [result.columns.map((column) => tsvField(column.name)).join("\t")];
  for (const row of rowOrder(result, sort)) {
    const fields = result.columns.map((column, c) =>
      tsvField(cellText(cellValue(result, row, c), column)),
    );
    lines.push(fields.join("\t"));
  }
  return lines.join("\n");
}
