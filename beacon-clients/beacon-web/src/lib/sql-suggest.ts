/** The ranked list of suggestions at the cursor. */

import { sqlIdent, type TableRef } from "@/lib/catalog";
import {
  canMoveUp,
  hasColumn,
  isAttribute,
  matchRank,
  searchColumns,
  sharedColumns,
  toNeedle,
  type MatchRank,
} from "@/lib/column-search";
import { countNames, nameUse, type NameUse } from "@/lib/name-use";
import type { SchemaColumn, TableSchema } from "@/lib/schema";
import { SQL_KEYWORDS, type FnMeta, type SqlMetadata } from "@/lib/sql-completion";
import type { Clause } from "@/lib/sql-clause";
import { resolveTable, type CursorContext, type ScopeTable } from "@/lib/sql-scope";

/** The editor draws each suggestion, and more than this is not useful to read. */
const MAX_COLUMNS = 100;
const MAX_CONDITIONS = 10;

/** How long the list waits for columns that are not in memory. */
const WAIT_MS = 250;

interface Base {
  label: string;
  insert: string;
  /** The offset of the text that the suggestion replaces. */
  start: number;
  /** The place in the list. Lower comes first. */
  order: number;
}

export type Suggestion = Base &
  (
    | { kind: "column"; column: SchemaColumn; table: string | null }
    | { kind: "table" }
    | { kind: "function"; fn: FnMeta }
    | { kind: "keyword" }
    | { kind: "clause"; detail: string }
  );

interface Source {
  /** The name of the table in this query: its alias or its own name. */
  name: string;
  table: TableRef;
}

/**
 * The tables that the name at the cursor can belong to. The first `names` parts
 * of the path are the table. The rest is the column, which can have points too,
 * as in s.temperature.units.
 */
function sourcesAt(context: CursorContext, metadata: SqlMetadata): { sources: Source[]; names: number } {
  const { tree } = metadata;
  const all: Source[] = [];
  for (const { path, alias } of context.tables) {
    const table = resolveTable(path, tree);
    const name = nameInQuery({ path, alias });
    if (table && !all.some((source) => source.name === name)) all.push({ name, table });
  }
  for (let names = 1; names < context.path.length; names++) {
    const before = context.path.slice(0, names);
    const named = names === 1 ? all.find((source) => source.name === before[0]) : undefined;
    const table = named?.table ?? resolveTable(before, tree);
    if (table) return { sources: [{ name: before[names - 1], table }], names };
  }
  return { sources: all, names: 0 };
}

/** Waits for the schemas, but not longer than `WAIT_MS` when other suggestions are ready. */
async function loadSchemas(sources: Source[], metadata: SqlMetadata, wait: boolean): Promise<(TableSchema | null)[]> {
  const results = sources.map((source) => metadata.loadSchema(source.table));
  const schemas = results.map((result) => (result instanceof Promise ? null : result));
  const loading = results.map(async (result, i) => {
    schemas[i] = await result;
  });
  if (results.some((result) => result instanceof Promise)) {
    const timeout = new Promise((resolve) => setTimeout(resolve, WAIT_MS));
    await (wait ? Promise.all(loading) : Promise.race([Promise.all(loading), timeout]));
  }
  return schemas;
}

/**
 * The place in the list. A full name is first, then the names in use, then starts
 * of names in the order of `kindOrder`, then the rest. Attributes come after variables.
 */
function placeOf(rank: MatchRank, kindOrder: number, use = 0, attribute = false): number {
  if (rank === 0) return 0;
  if (use > 0 && canMoveUp(rank)) return 1 / (1 + use);
  return (rank === 1 ? kindOrder : rank + 3) + (attribute ? 0.5 : 0);
}

function nameInQuery({ path, alias }: ScopeTable): string {
  return alias ?? path[path.length - 1];
}

/** Full conditions after ON, and the shared columns in USING. */
async function joinSuggestions(
  clause: Clause & { kind: "on" | "using" },
  context: CursorContext,
  metadata: SqlMetadata,
  use: NameUse,
): Promise<Suggestion[]> {
  const sources: Source[] = [];
  for (const part of [clause.joined, ...clause.others]) {
    const table = resolveTable(part.path, metadata.tree);
    if (table) sources.push({ name: nameInQuery(part), table });
    else if (part === clause.joined) return [];
  }
  const qualifier = context.path.length > 1 ? context.path[0] : null;
  const schemas = await loadSchemas(sources, metadata, qualifier !== null || context.path[0] === "");
  const [joined, ...others] = sources;
  const [joinedSchema, ...otherSchemas] = schemas;
  const text = context.path.slice(qualifier === null ? 0 : 1).join(".");
  const names = [...use.keys()];

  const found = new Map<string, Suggestion>();
  others.forEach((other, i) => {
    const schema = otherSchemas[i];
    if (!schema || !joinedSchema) return;
    if (qualifier !== null && qualifier !== other.name && qualifier !== joined.name) return;
    // The side that the user starts with stays on the left.
    const sides = qualifier === joined.name ? [joined, other] : [other, joined];
    for (const name of sharedColumns(schema, joinedSchema, text, MAX_CONDITIONS, names)) {
      if (clause.done.has(name)) continue;
      const column = sqlIdent(name);
      const label =
        clause.kind === "using" ? column : sides.map((side) => `${sqlIdent(side.name)}.${column}`).join(" = ");
      found.set(label, {
        kind: "clause",
        label,
        insert: label,
        start: context.starts[0],
        order: -1,
        detail: clause.kind === "using" ? "in both tables" : "join",
      });
    }
  });
  return [...found.values()].slice(0, MAX_CONDITIONS);
}

/** The expressions of the SELECT list that need a place in GROUP BY: all in one, then each. */
function groupBySuggestions(
  clause: Clause & { kind: "groupBy" },
  context: CursorContext,
  metadata: SqlMetadata,
): Suggestion[] {
  const needle = toNeedle(context.path.join("."));
  const items = clause.items.filter((item) => !item.calls.some((name) => metadata.aggregates.has(name)));
  const texts = items.map((item) => item.text);
  const all = texts.length > 1 ? [texts.join(", ")] : [];
  const found: Suggestion[] = [];
  for (const text of [...all, ...texts]) {
    const label = text.replace(/\s+/g, " ");
    const at = matchRank(label.toLowerCase(), needle);
    // The full list is useful only from its start.
    if (at === -1 || (text === all[0] && at > 1)) continue;
    const detail = text === all[0] ? "all of SELECT" : "in SELECT";
    found.push({ kind: "clause", label, insert: text, start: context.starts[0], order: -1, detail });
  }
  return found;
}

/** The suggestions that only this JOIN or GROUP BY can have. */
export async function suggestClause(
  context: CursorContext,
  metadata: SqlMetadata,
  used: NameUse = nameUse(),
): Promise<Suggestion[]> {
  const { clause } = context;
  if (!clause) return [];
  if (clause.kind === "groupBy") return groupBySuggestions(clause, context, metadata);
  return joinSuggestions(clause, context, metadata, used);
}

/** Every suggestion at the cursor, in order of use. */
export async function suggest(
  context: CursorContext,
  metadata: SqlMetadata,
  used: NameUse = nameUse(),
): Promise<Suggestion[]> {
  const typed = context.path.join(".");
  // Enter accepts a suggestion, so a short alias must not open the list.
  if (context.newName && typed.length < 2) return [];
  const special = await suggestClause(context, metadata, used);
  // USING takes only names that both tables have, without a table before them.
  if (context.clause?.kind === "using") return special;
  const { sources, names } = context.wantsTable || context.newName
    ? { sources: [], names: 0 }
    : sourcesAt(context, metadata);
  const qualified = names > 0;
  const text = context.path.slice(names).join(".");
  const start = context.starts[names];
  const schemas = await loadSchemas(sources, metadata, qualified);

  // A name in this statement counts as one more use.
  const use = countNames(used, context.names);
  const found: Suggestion[] = special;
  schemas.forEach((schema, s) => {
    if (!schema) return;
    for (const { column, rank } of searchColumns(schema, text, MAX_COLUMNS, use.keys())) {
      // A name that two tables have needs the table before it.
      const shared = schemas.some((other, o) => o !== s && other && hasColumn(other, column.name));
      const prefix = shared ? `${sqlIdent(sources[s].name)}.` : "";
      found.push({
        kind: "column",
        label: column.name,
        insert: prefix + sqlIdent(column.name),
        start,
        order: placeOf(rank, 1, use.get(column.name), isAttribute(column.name)),
        column,
        table: sources.length > 1 ? sources[s].name : null,
      });
    }
  });
  if (qualified) return rank(found);

  const needle = toNeedle(typed);
  function add(label: string, order: number, rest: { kind: "table" | "keyword" } | { kind: "function"; fn: FnMeta }) {
    const at = matchRank(label.toLowerCase(), needle);
    // Outside FROM, a table that the statement names must not go above its columns.
    const counts = rest.kind === "function" || (rest.kind === "table" && context.wantsTable);
    const count = counts ? use.get(label) : 0;
    const insert = rest.kind === "function" ? `${label}($0)` : label;
    if (at !== -1) found.push({ ...rest, label, insert, start: context.starts[0], order: placeOf(at, order, count) });
  }
  if (context.newName) {
    for (const keyword of SQL_KEYWORDS) {
      if (keyword.toLowerCase().startsWith(needle.text)) add(keyword, 1, { kind: "keyword" });
    }
    return found;
  }
  for (const table of metadata.tables) add(table, context.wantsTable ? 1 : 2, { kind: "table" });
  if (context.path.length === 1) {
    for (const fn of metadata.functions) add(fn.name, 3, { kind: "function", fn });
    for (const keyword of SQL_KEYWORDS) add(keyword, 4, { kind: "keyword" });
  }
  return rank(found);
}

/** Sorts by place, and keeps the order of the source inside one place. */
function rank(found: Suggestion[]): Suggestion[] {
  return found.sort((a, b) => a.order - b.order);
}
