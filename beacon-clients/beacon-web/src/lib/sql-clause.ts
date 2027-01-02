/** Reads the JOIN or GROUP BY clause that the cursor is in. */

import type { ScopeTable } from "@/lib/sql-scope";
import { isName, nameOf, wordOf, type Token } from "@/lib/sql-tokens";

/** An expression of the SELECT list, without its alias. */
export interface SelectItem {
  text: string;
  /** The names of the functions that it calls. */
  calls: string[];
}

export type Clause =
  | {
      kind: "on" | "using";
      joined: ScopeTable;
      /** The tables before the JOIN. */
      others: ScopeTable[];
      /** The names that the clause already has. */
      done: Set<string>;
    }
  | { kind: "groupBy"; items: SelectItem[] };

/** A token that can have the next part of a clause after it. */
const BEFORE_PART = new Set(["ON", "AND", "BY", ",", "("]);

/** The words that end the search for the start of a clause. */
const OTHER_CLAUSE = new Set([
  ...["SELECT", "FROM", "JOIN", "WHERE", "HAVING", "LIMIT", "SET", "VALUES", "UNION", "WHEN", "BETWEEN"],
]);

/** The words before a name that is a part of the expression, and not its alias. */
const OPERATORS = new Set([
  ...["NOT", "AND", "OR", "LIKE", "ILIKE", "IS", "IN", "BETWEEN", "CASE", "WHEN", "THEN", "ELSE"],
  ...["INTERVAL", "DISTINCT", "FROM", "DIV", "AT", "TIME"],
]);
const VALUE_WORDS = new Set(["END", "NULL", "TRUE", "FALSE", "UNKNOWN"]);

/**
 * The index of the nearest token before `from` that passes the test, outside
 * brackets. Or the index of the open bracket around `from`, or -1.
 */
function searchBack(tokens: Token[], from: number, test: (token: Token, i: number) => boolean): number {
  let depth = 0;
  for (let i = from; i >= 0; i--) {
    const { text } = tokens[i];
    if (text === ")") depth++;
    else if (text === "(" && depth-- === 0) return i;
    else if (depth === 0 && test(tokens[i], i)) return i;
  }
  return -1;
}

/** The clause at the cursor. `last` is the index of the token before the name at the cursor. */
export function readClause(
  sql: string,
  tokens: Token[],
  last: number,
  starts: ReadonlyMap<Token, ScopeTable | null>,
): Clause | null {
  if (last < 0 || !BEFORE_PART.has(tokens[last].text.toUpperCase())) return null;
  const done = new Set<string>();
  const at = searchBack(tokens, last, (token) => {
    if (["ON", "BY"].includes(wordOf(token)) || OTHER_CLAUSE.has(wordOf(token))) return true;
    if (isName(token)) done.add(nameOf(token));
    return false;
  });
  if (at < 0) return null;

  const separator = tokens[last].text.toUpperCase();
  const word = wordOf(tokens[at]);
  if (word === "ON" && (at === last || separator === "AND")) return readJoin("on", tokens, at, starts, done);
  if (tokens[at].text === "(" && wordOf(tokens[at - 1]) === "USING") {
    return readJoin("using", tokens, at - 1, starts, done);
  }
  if (word === "BY" && wordOf(tokens[at - 1]) === "GROUP" && (at === last || separator === ",")) {
    return readGroupBy(sql, tokens, at, last);
  }
  return null;
}

function readJoin(
  kind: "on" | "using",
  tokens: Token[],
  at: number,
  starts: ReadonlyMap<Token, ScopeTable | null>,
  done: Set<string>,
): Clause | null {
  const tables: (ScopeTable | null)[] = [];
  searchBack(tokens, at - 1, (token) => {
    const table = starts.get(token);
    if (table !== undefined) tables.unshift(table);
    return wordOf(token) === "SELECT";
  });
  // Null is a subquery. Its columns are not known.
  const joined = tables.pop();
  const others = tables.filter((table) => table !== null);
  return joined && others.length > 0 ? { kind, joined, others, done } : null;
}

function readGroupBy(sql: string, tokens: Token[], by: number, last: number): Clause | null {
  const select = searchBack(tokens, by, (token) => wordOf(token) === "SELECT");
  if (wordOf(tokens[select]) !== "SELECT") return null;
  const grouped = new Set(splitList(tokens.slice(by + 1, last + 1)).map((part) => keyOf(part)));
  const items: SelectItem[] = [];
  for (const part of splitList(tokens.slice(select + 1, by))) {
    const item = withoutAlias(part);
    const end = item[item.length - 1];
    // A number is a name for the tokenizer, and a list item without a real name is a constant.
    const named = item.some((token) => isName(token) && !/^\d/.test(token.text));
    const known = named && end.text !== "*" && !item.some((token) => wordOf(token) === "OVER");
    if (!known || grouped.has(keyOf(item))) continue;
    grouped.add(keyOf(item));
    const calls = item.filter((token, i) => isName(token) && item[i + 1]?.text === "(").map(nameOf);
    items.push({ text: sql.slice(item[0].start, end.end), calls });
  }
  return { kind: "groupBy", items };
}

/** The parts of a list with commas. The list ends at the next clause. */
function splitList(tokens: Token[]): Token[][] {
  const parts: Token[][] = [[]];
  let depth = 0;
  for (const token of tokens) {
    if (token.text === "(") depth++;
    if (token.text === ")") depth--;
    if (depth === 0 && ["FROM", "WHERE", "GROUP"].includes(wordOf(token))) break;
    const part = parts[parts.length - 1];
    if (depth === 0 && token.text === ",") parts.push([]);
    else if (part.length > 0 || !["DISTINCT", "ALL"].includes(wordOf(token))) part.push(token);
  }
  return parts.filter((part) => part.length > 0);
}

function withoutAlias(item: Token[]): Token[] {
  const [before, end] = item.slice(-2);
  if (!end || !isName(end)) return item;
  if (wordOf(before) === "AS") return item.slice(0, -2);
  const afterValue =
    before.kind === "value" || before.text === ")" || (isName(before) && !OPERATORS.has(wordOf(before)));
  return afterValue && !VALUE_WORDS.has(wordOf(end)) ? item.slice(0, -1) : item;
}

/** The same for two texts that differ only in spaces and in the case of names. */
function keyOf(item: Token[]): string {
  return item.map((token) => (isName(token) ? nameOf(token) : token.text)).join(" ");
}
