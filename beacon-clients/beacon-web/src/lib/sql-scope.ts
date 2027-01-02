/** What the SQL text around the cursor refers to, for the completion. */

import type { CatalogTree, TableRef } from "@/lib/catalog";
import { readClause, type Clause } from "@/lib/sql-clause";
import { isName, nameOf, tokenize, wordOf, type Token } from "@/lib/sql-tokens";

/** A table in a FROM clause, as the query writes it. */
export interface ScopeTable {
  path: string[];
  alias: string | null;
}

export interface CursorContext {
  /** The names before the cursor, as in `s.temp`. The last one can be empty. */
  path: string[];
  /** The offset of each name in `path`. */
  starts: number[];
  /** The end of the text to replace: the cursor, or the closing quote after it. */
  end: number;
  /** The tables of the statement with the cursor. */
  tables: ScopeTable[];
  /** True where a table name must come. */
  wantsTable: boolean;
  /** True where the user can write a new name, such as an alias. */
  newName: boolean;
  /** True inside a name with quotes, which can have spaces. */
  quoted: boolean;
  /** The other names in the statement. */
  names: Set<string>;
  clause: Clause | null;
}

const TABLE_WORDS = ["FROM", "JOIN", "INTO", "UPDATE", "TABLE", "VIEW", "DESCRIBE"];

/** The words that can come after a table and are not its alias. */
const NOT_ALIAS = new Set([
  ...["WHERE", "GROUP", "ORDER", "HAVING", "LIMIT", "OFFSET", "QUALIFY", "WINDOW", "UNION", "EXCEPT"],
  ...["INTERSECT", "JOIN", "LEFT", "RIGHT", "FULL", "INNER", "CROSS", "NATURAL", "ON", "USING"],
  ...["SET", "VALUES", "SELECT", "STORED", "ADD", "RENAME", "IS"],
]);

interface TableClauses {
  tables: ScopeTable[];
  /** The tokens after which a table name must come, and the table that is there. */
  starts: Map<Token, ScopeTable | null>;
  aliases: Set<Token>;
}

function readTables(tokens: Token[]): TableClauses {
  const tables: ScopeTable[] = [];
  const starts = new Map<Token, ScopeTable | null>();
  const aliases = new Set<Token>();
  let i = 0;
  while (i < tokens.length) {
    if (!TABLE_WORDS.includes(wordOf(tokens[i]))) {
      i++;
      continue;
    }
    // One table, or more with commas between them.
    do {
      const before = tokens[i++];
      starts.set(before, null);
      const path: string[] = [];
      while (isName(tokens[i])) {
        path.push(nameOf(tokens[i]));
        i++;
        if (tokens[i]?.text !== ".") break;
        i++;
      }
      if (path.length === 0) break;
      if (wordOf(tokens[i]) === "AS") i++;
      const named = isName(tokens[i]) && !NOT_ALIAS.has(wordOf(tokens[i]));
      const table = { path, alias: named ? nameOf(tokens[i]) : null };
      tables.push(table);
      starts.set(before, table);
      if (named) aliases.add(tokens[i++]);
    } while (tokens[i]?.text === ",");
  }
  return { tables, starts, aliases };
}

function lastIndex(tokens: Token[], test: (token: Token) => boolean): number {
  let i = tokens.length - 1;
  while (i >= 0 && !test(tokens[i])) i--;
  return i;
}

/** Reads the text at `offset`. Null in a comment, a text value or a number. */
export function readCursor(sql: string, offset: number): CursorContext | null {
  const all = tokenize(sql);
  for (const { kind, text, start, end } of all) {
    if (start >= offset || end < offset) continue;
    const open = kind === "comment" ? !text.endsWith("*/") : text.length === 1 || !text.endsWith("'");
    if ((kind === "comment" || kind === "value") && (offset < end || open)) return null;
  }

  const code = all.filter((token) => token.kind !== "comment");
  const first = lastIndex(code, (token) => token.text === ";" && token.end <= offset) + 1;
  const next = code.findIndex((token, i) => i >= first && token.text === ";");
  const tokens = code.slice(first, next < 0 ? undefined : next);

  let i = lastIndex(tokens, (token) => token.start < offset);
  const path: string[] = [];
  const starts: number[] = [];
  let [start, end] = [offset, offset];
  const current = tokens[i];
  let typed: Token | null = null;
  if (isName(current) && offset <= current.end) {
    path.push(nameOf({ ...current, text: sql.slice(current.start, offset) }));
    start = current.start;
    typed = current;
    if (current.kind === "quoted") end = current.end;
    i--;
  } else {
    path.push("");
  }
  starts.push(start);
  // The names before the last one have a point after them, without space.
  while (tokens[i]?.text === "." && tokens[i].end === start && isName(tokens[i - 1])) {
    if (tokens[i - 1].end !== tokens[i].start) break;
    path.unshift(nameOf(tokens[i - 1]));
    start = tokens[i - 1].start;
    starts.unshift(start);
    i -= 2;
  }
  const number = /^\d/.test(sql.slice(start, offset));
  const afterPoint = tokens[i]?.text === "." && tokens[i].end === start;
  if (number || afterPoint) return null;

  const from = readTables(tokens);
  const names = new Set(tokens.filter((token) => isName(token) && token !== typed).map(nameOf));
  const wantsTable = i >= 0 && from.starts.has(tokens[i]);
  const newName = path.length === 1 && (from.aliases.has(current) || wordOf(tokens[i]) === "AS");
  const quoted = typed?.kind === "quoted";
  const clause = readClause(sql, tokens, i, from.starts);
  return { path, starts, end, tables: from.tables, wantsTable, newName, quoted, names, clause };
}

/** All tables that `sql` reads or changes. */
export function tablesIn(sql: string): ScopeTable[] {
  return readTables(tokenize(sql).filter((token) => token.kind !== "comment")).tables;
}

/** All names in `sql`, without the text values and comments. Keywords are names here too. */
export function namesIn(sql: string): Set<string> {
  return new Set(tokenize(sql).filter(isName).map(nameOf));
}

/** The table of the catalog that has this path, or null. */
export function resolveTable(path: readonly string[], tree: CatalogTree): TableRef | null {
  if (path.length === 0 || path.length > 3) return null;
  const { catalog, schema } = tree.defaults;
  const full = [catalog, schema].slice(0, 3 - path.length).concat(path);
  return (
    tree.tables.find((t) => t.name === full[2] && t.schema === full[1] && t.catalog === full[0]) ?? null
  );
}
