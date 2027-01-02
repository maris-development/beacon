/** A sort and filters on all rows of a query, as a new query around it. */

import type { ResultColumn } from "@/lib/arrow-result";
import { splitStatements } from "@/lib/sql-statements";
import { tokenize, wordOf } from "@/lib/sql-tokens";

type ColumnKind = "number" | "float" | "text" | "time" | "date" | "boolean" | "other";

export type FilterOp =
  | ("=" | "<>" | ">" | ">=" | "<" | "<=")
  | ("contains" | "starts" | "day" | "true" | "false" | "empty" | "filled");

/** A column with the name that the server gives it in a query around the query. */
export interface ShapeColumn {
  name: string;
  kind: ColumnKind;
}

export interface ResultFilter {
  column: ShapeColumn;
  op: FilterOp;
  value: string;
}

export interface ResultShape {
  sort: { column: ShapeColumn; descending: boolean } | null;
  filters: readonly ResultFilter[];
}

export const NO_SHAPE: ResultShape = { sort: null, filters: [] };

export const OP_LABELS: Record<FilterOp, string> = {
  "=": "=",
  "<>": "≠",
  ">": ">",
  ">=": "≥",
  "<": "<",
  "<=": "≤",
  contains: "contains",
  starts: "starts with",
  day: "on day",
  true: "is true",
  false: "is false",
  empty: "is empty",
  filled: "is not empty",
};

const NUMBER_OPS: FilterOp[] = [">=", "<=", ">", "<", "=", "<>", "empty", "filled"];

const OPS: Record<ColumnKind, FilterOp[]> = {
  number: NUMBER_OPS,
  float: NUMBER_OPS,
  text: ["contains", "starts", "=", "<>", "empty", "filled"],
  time: [">=", "<", "day", "empty", "filled"],
  date: [">=", "<=", "=", "empty", "filled"],
  boolean: ["true", "false", "empty", "filled"],
  other: ["empty", "filled"],
};

export function opsFor(kind: ColumnKind): FilterOp[] {
  return OPS[kind];
}

export function needsValue(op: FilterOp): boolean {
  return !["true", "false", "empty", "filled"].includes(op);
}

function kindOf(type: string): ColumnKind {
  if (/^Float\d+$/.test(type)) return "float";
  if (/^(Int|Uint)\d+$|^Decimal/.test(type)) return "number";
  if (type.startsWith("Timestamp")) return "time";
  if (type.startsWith("Date")) return "date";
  if (/^(Large)?Utf8|^Dictionary<.*Utf8/.test(type)) return "text";
  return type === "Bool" ? "boolean" : "other";
}

/** The columns as a query around the query sees them. A second `temp` becomes `temp:1`. */
export function shapeColumns(columns: readonly ResultColumn[]): ShapeColumn[] {
  const seen = new Map<string, number>();
  return columns.map(({ name, type }) => {
    const count = seen.get(name) ?? 0;
    seen.set(name, count + 1);
    return { name: count === 0 ? name : `${name}:${count}`, kind: kindOf(type) };
  });
}

/** Why the value does not fit the column, or null. */
export function valueProblem({ column, op, value }: ResultFilter): string | null {
  if (!needsValue(op)) return null;
  const text = value.trim();
  if (column.kind === "number" || column.kind === "float") {
    return /^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(text) ? null : "Write a number, such as 12.5.";
  }
  if (column.kind === "time" || column.kind === "date") {
    const day = op === "day" || column.kind === "date";
    const pattern = day ? /^\d{4}-\d\d-\d\d$/ : /^\d{4}-\d\d-\d\d([ T]\d\d:\d\d(:\d\d(\.\d+)?)?)?$/;
    if (pattern.test(text)) return null;
    return day ? "Write a day, such as 2024-01-31." : "Write a time, such as 2024-01-31 12:00 (UTC).";
  }
  return value === "" ? "Write a text." : null;
}

function literal(text: string): string {
  return `'${text.replace(/'/g, "''")}'`;
}

function filterSql({ column, op, value }: ResultFilter): string {
  const name = `"${column.name.replace(/"/g, '""')}"`;
  const float = column.kind === "float";
  if (op === "empty") return float ? `(${name} IS NULL OR isnan(${name}))` : `${name} IS NULL`;
  if (op === "filled") return float ? `(${name} IS NOT NULL AND NOT isnan(${name}))` : `${name} IS NOT NULL`;
  if (op === "true" || op === "false") return `${name} = ${op}`;
  if (op === "day") return `CAST(${name} AS DATE) = CAST(${literal(value.trim())} AS DATE)`;
  if (op === "contains") return `strpos(lower(CAST(${name} AS VARCHAR)), lower(${literal(value)})) > 0`;
  if (op === "starts") return `starts_with(lower(CAST(${name} AS VARCHAR)), lower(${literal(value)}))`;
  if (column.kind === "time") {
    const time = value.trim().replace("T", " ");
    return `${name} ${op} ${literal(/ \d\d:\d\d$/.test(time) ? `${time}:00` : time)}`;
  }
  if (column.kind === "date") return `${name} ${op} ${literal(value.trim())}`;
  if (column.kind === "text") return `${name} ${op} ${literal(value)}`;
  // The server puts NaN above all numbers.
  return `${name} ${op} ${value.trim()}${float ? ` AND NOT isnan(${name})` : ""}`;
}

/** True for a query that can have another query around it. */
export function canShape(sql: string): boolean {
  const first = tokenize(sql).find((token) => token.kind !== "comment");
  return first?.text === "(" || ["SELECT", "WITH", "VALUES"].includes(wordOf(first));
}

/** True for a query with its own order and no limit. The server drops such an order in a subquery. */
function losesOrder(sql: string): boolean {
  let depth = 0;
  let ordered = false;
  for (const token of tokenize(sql)) {
    if (token.text === "(") depth++;
    if (token.text === ")") depth--;
    if (depth > 0) continue;
    if (wordOf(token) === "ORDER") ordered = true;
    if (["LIMIT", "OFFSET", "FETCH"].includes(wordOf(token))) return false;
  }
  return ordered;
}

/** The largest limit of the server. With it, a subquery keeps its order. */
const KEEP_ORDER = "LIMIT 9223372036854775807";

/** The query for the rows of `sql` with this shape, and at most `limit` rows. */
export function shapeSql(sql: string, { sort, filters }: ResultShape, limit?: number): string {
  const [statement] = splitStatements(sql);
  const inner = statement ? sql.slice(statement.start, statement.end) : sql;
  const lines = ["SELECT * FROM (", inner];
  if (!sort && losesOrder(inner)) lines.push(KEEP_ORDER);
  // The bracket is on its own line, because the query can end with a comment.
  lines.push(") AS result");
  if (filters.length > 0) lines.push(`WHERE ${filters.map(filterSql).join("\n  AND ")}`);
  if (sort) {
    const name = `"${sort.column.name.replace(/"/g, '""')}"`;
    const key = sort.column.kind === "float" ? `CASE WHEN isnan(${name}) THEN NULL ELSE ${name} END` : name;
    lines.push(`ORDER BY ${key} ${sort.descending ? "DESC" : "ASC"} NULLS LAST`);
  }
  if (limit !== undefined) lines.push(`LIMIT ${limit}`);
  return lines.join("\n");
}
