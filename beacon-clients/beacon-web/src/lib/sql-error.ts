/** Finds the place of a server error in the SQL text. */

/** A part of the SQL text, in UTF-16 offsets. */
export interface SqlErrorMark {
  start: number;
  end: number;
}

interface NameToken extends SqlErrorMark {
  /** The name as the server reads it: lower case, unless it has quotes. */
  name: string;
}

/** Comments and text values, then names. Only names fill a group. */
const TOKENS =
  /--[^\n]*|\/\*[\s\S]*?\*\/|'(?:[^']|'')*'|"((?:[^"]|"")+)"|([\p{L}_][\p{L}\p{N}_$]*)/gu;

/** All names and keywords in `sql`. */
function nameTokens(sql: string): NameToken[] {
  const tokens: NameToken[] = [];
  for (const match of sql.matchAll(TOKENS)) {
    const [text, quoted, plain] = match;
    if (quoted === undefined && plain === undefined) continue;
    tokens.push({
      name: quoted !== undefined ? quoted.replace(/""/g, '"') : plain.toLowerCase(),
      start: match.index,
      end: match.index + text.length,
    });
  }
  return tokens;
}

/** The offset of a server position, which counts characters from 1. A 0 means no position. */
function offsetAt(sql: string, line: number, column: number): number | null {
  if (line < 1 || column < 1) return null;
  let start = 0;
  for (let i = 1; i < line; i++) {
    const next = sql.indexOf("\n", start);
    if (next < 0) return null;
    start = next + 1;
  }
  const before = [...sql.slice(start)].slice(0, column - 1).join("");
  const offset = start + before.length;
  return offset < sql.length ? offset : null;
}

/** The word or the symbol at `start`. An open text value goes to the end of its line. */
function wordAt(sql: string, start: number): SqlErrorMark {
  const word = /^(?:'[^'\n]*'?|"[^"\n]*"?|[\p{L}\p{N}_$]+|.)/su.exec(sql.slice(start));
  return { start, end: start + (word?.[0].length ?? 1) };
}

/** The last word of the text, for an error at its end. */
function lastWord(sql: string): SqlErrorMark[] {
  const word = /([\p{L}\p{N}_$]+|\S)\s*$/u.exec(sql);
  return word ? [{ start: word.index, end: word.index + word[1].length }] : [];
}

/** The uses of a column. `path` can have the table before it, as in `s."Temp"`. */
function columnUses(sql: string, path: string): SqlErrorMark[] {
  const parts = nameTokens(path).map((token) => token.name);
  const tokens = nameTokens(sql);
  return tokens.filter((token, i) => {
    if (token.name !== parts[parts.length - 1]) return false;
    const before = tokens[i - 1];
    const gap = before && sql.slice(before.end, token.start);
    const table = gap?.trim() === "." ? before.name : null;
    // A name after AS is a new name, not a use.
    if (before?.name === "as" && table === null) return false;
    return parts.length > 1 ? table === parts[parts.length - 2] : table === null;
  });
}

/** The uses of a table. The server gives its full name without quotes. */
function tableUses(sql: string, path: string): SqlErrorMark[] {
  return nameTokens(sql).filter((token) => path === token.name || path.endsWith(`.${token.name}`));
}

function functionUses(sql: string, name: string): SqlErrorMark[] {
  return nameTokens(sql).filter(
    (token) => token.name === name.toLowerCase() && /^\s*\(/.test(sql.slice(token.end)),
  );
}

/**
 * The parts of `sql` that the error `message` is about, in text order. Empty
 * when the message has no position and no name that the text contains.
 */
export function locateSqlError(sql: string, message: string): SqlErrorMark[] {
  const position = [...message.matchAll(/ at Line: (\d+), Column: (\d+)/g)].pop();
  if (position) {
    const offset = offsetAt(sql, Number(position[1]), Number(position[2]));
    return offset === null ? [] : [wordAt(sql, offset)];
  }
  if (/found: EOF/.test(message)) return lastWord(sql);
  const column = /No field named (.+?)\.(?=\s|$)/.exec(message);
  if (column) return columnUses(sql, column[1]);
  const table = /table '(.+?)' not found/.exec(message);
  if (table) return tableUses(sql, table[1]);
  const fn = /Invalid function '(.+?)'/.exec(message);
  return fn ? functionUses(sql, fn[1]) : [];
}

/** The line and the column of an offset, from 1. */
export function lineAndColumn(text: string, offset: number): { line: number; column: number } {
  const lines = text.slice(0, offset).split("\n");
  return { line: lines.length, column: [...lines[lines.length - 1]].length + 1 };
}
