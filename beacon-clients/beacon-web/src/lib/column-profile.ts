/** The profile of one column: its range and how full it is. */

import type { ArrowResult } from "@/lib/arrow-result";
import { cellValue } from "@/lib/result-grid";

export interface ColumnProfile {
  rows: number;
  /** Rows without a value. */
  empty: number;
  /** Values that are not a number (NaN), or null for a type without NaN. */
  nan: number | null;
  /** The number of different values, which is an estimate. Null for a nested or binary type. */
  distinct: number | null;
  min: string | null;
  max: string | null;
  /** Null when the column has no numbers. */
  mean: number | null;
}

const NUMBER = /^(U?Int|Float|Decimal)\d+/;
const FLOAT = /^Float\d+$/;
/** Types without a useful order or text. */
const COUNT_ONLY = /^(Large|FixedSize)?(List|Binary)|^(Struct|Map|Union|RunEndEncoded)|^\{/;

/** The query for the profile of a column. It reads the whole column once. */
export function profileSql(table: string, column: string, dataType: string): string {
  // With quotes, a reserved word such as "order" is also a valid name.
  const name = `"${column.replace(/"/g, '""')}"`;
  // NaN counts as the largest number, so it would hide the real maximum.
  const filter = FLOAT.test(dataType) ? ` FILTER (WHERE NOT isnan(${name}))` : "";
  const parts = [`count(*) AS "rows"`, `count(${name}) AS "filled"`];
  if (FLOAT.test(dataType)) parts.push(`count(*) FILTER (WHERE isnan(${name})) AS "nan"`);
  if (!COUNT_ONLY.test(dataType)) {
    parts.push(
      // An exact count keeps all values in the memory of the server.
      `approx_distinct(CAST(${name} AS VARCHAR))${filter} AS "distinct"`,
      `CAST(min(${name})${filter} AS VARCHAR) AS "min"`,
      `CAST(max(${name})${filter} AS VARCHAR) AS "max"`,
    );
  }
  if (NUMBER.test(dataType)) parts.push(`CAST(avg(${name})${filter} AS DOUBLE) AS "mean"`);
  return `SELECT\n  ${parts.join(",\n  ")}\nFROM ${table}`;
}

/** Reads the one row of {@link profileSql}. */
export function parseProfile(result: ArrowResult): ColumnProfile {
  function read(name: string): unknown {
    const column = result.columns.findIndex((c) => c.name === name);
    return column < 0 ? null : (cellValue(result, 0, column) ?? null);
  }
  const number = (name: string) => (read(name) === null ? null : Number(read(name)));
  const text = (name: string) => (read(name) === null ? null : String(read(name)));

  const rows = number("rows") ?? 0;
  const filled = number("filled") ?? 0;
  const nan = number("nan");
  const distinct = number("distinct");
  return {
    rows,
    empty: rows - filled,
    nan,
    // The estimate can be a little higher than the number of values.
    distinct: distinct === null ? null : Math.min(distinct, filled - (nan ?? 0)),
    min: text("min"),
    max: text("max"),
    mean: number("mean"),
  };
}

/** A part as a percentage, which shows 0% and 100% only when they are exact. */
export function formatShare(part: number, total: number): string {
  if (total === 0 || part === 0) return "0%";
  if (part === total) return "100%";
  const percent = (part / total) * 100;
  if (percent < 0.1) return "<0.1%";
  if (percent > 99.9) return ">99.9%";
  return `${percent.toFixed(1)}%`;
}
