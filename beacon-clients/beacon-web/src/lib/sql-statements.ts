/** Finds the part of the editor text that an action uses. */

import { tokenize, type Token } from "@/lib/sql-tokens";

/** A part of the text, in UTF-16 offsets. */
export interface SqlRange {
  start: number;
  end: number;
}

export interface SqlTarget extends SqlRange {
  /** Null for a selection, else the number of the statement, from 1. */
  statement: number | null;
  /** How many statements the text has. */
  count: number;
}

/** The statements between the `;` signs, without the sign. A part with only comments is not one. */
export function splitStatements(sql: string): SqlRange[] {
  const statements: SqlRange[] = [];
  let part: Token[] = [];
  let lastEnd = -1;
  function close() {
    if (part.some((token) => token.kind !== "comment")) {
      statements.push({ start: part[0].start, end: part[part.length - 1].end });
    }
    part = [];
  }
  for (const token of tokenize(sql)) {
    if (token.kind === "symbol" && token.text === ";") {
      close();
      lastEnd = token.end;
      continue;
    }
    // A comment behind the `;` is about the statement before it.
    const behind = token.kind === "comment" && lastEnd >= 0 && !sql.slice(lastEnd, token.start).includes("\n");
    if (!(part.length === 0 && behind)) part.push(token);
  }
  close();
  return statements;
}

/**
 * The selected text, or else the statement at the cursor. Between two statements,
 * it is the one before the cursor. One selected word is not a query, because a
 * double click or a jump to an error also selects a word.
 */
export function findTarget(sql: string, selection: SqlRange, statements = splitStatements(sql)): SqlTarget | null {
  const count = statements.length;
  const selected = sql.slice(selection.start, selection.end);
  if (selected.trim() && tokenize(selected).filter((token) => token.kind !== "comment").length > 1) {
    const start = selection.start + selected.length - selected.trimStart().length;
    return { start, end: start + selected.trim().length, statement: null, count };
  }
  if (count === 0) return null;
  let index = 0;
  while (index + 1 < count && statements[index + 1].start <= selection.start) index++;
  return { ...statements[index], statement: index + 1, count };
}

/** Where the text of an earlier action is now, or -1 after an edit of it. */
export function findStatement(sql: string, text: string): number {
  const same = splitStatements(sql).find(({ start, end }) => sql.slice(start, end) === text);
  return same ? same.start : sql.indexOf(text);
}
