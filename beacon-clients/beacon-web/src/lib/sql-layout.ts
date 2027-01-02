/** The layout of SQL text. It changes only the space between words, and the case of keywords. */

interface Token {
  text: string;
  /** The word in upper case, or an empty text for a symbol, a number or a quoted text. */
  word: string;
  /** True when the statement has space before the token. */
  space: boolean;
  /** The comments on the lines before the token. */
  notes: string[];
  /** The comments after the token, on the same line. */
  trailing: string[];
}

/** One level of brackets, or the statement itself. */
interface Frame {
  /** `query` has clauses, `list` has one item on each line, `inline` stays as it is. */
  kind: "query" | "list" | "inline";
  /** The indent of the clauses or the items. */
  indent: number;
  /** The indent of the closing bracket. */
  close: number;
  /** The clause at this point, e.g. SELECT. */
  clause: string;
  /** True when each column of the SELECT goes on its own line. */
  columns: boolean;
  /** Open CASE words. */
  cases: number;
  /** BETWEEN words that wait for their AND. */
  betweens: number;
  /** True before the query of a CREATE statement. */
  ddl: boolean;
}

/** A SELECT list with more characters than this gets one column on each line. */
const LONG_LIST = 60;

const TOKENS =
  /--[^\n]*|\/\*[\s\S]*?\*\/|\$\$[\s\S]*?\$\$|[eE]'(?:[^'\\]|\\[\s\S]|'')*'|'(?:[^']|'')*'|"(?:[^"]|"")*"|([\p{L}_][\p{L}\p{N}_$]*)|\d[\w.]*|\S/gu;

const JOIN_WORDS = ["LEFT", "RIGHT", "FULL", "INNER", "CROSS", "NATURAL", "OUTER", "SEMI", "ANTI"];
const QUERY_START = ["SELECT", "WITH"];
const SET_WORDS = ["UNION", "EXCEPT", "INTERSECT"];

/** The words that get upper case. Words that are common column names, such as LOCATION, stay as they are. */
const KEYWORDS = new Set([
  ...JOIN_WORDS,
  ...QUERY_START,
  ...SET_WORDS,
  ...["FROM", "WHERE", "GROUP", "ORDER", "BY", "HAVING", "LIMIT", "OFFSET", "JOIN", "ON", "USING"],
  ...["AS", "ALL", "DISTINCT", "AND", "OR", "NOT", "IN", "IS", "NULL", "LIKE", "ILIKE", "BETWEEN"],
  ...["EXISTS", "CASE", "WHEN", "THEN", "ELSE", "END", "ASC", "DESC"],
  ...["OVER", "PARTITION", "WITHIN", "FILTER", "CREATE", "EXTERNAL", "MATERIALIZED", "TABLE", "VIEW"],
  ...["STORED", "PARTITIONED", "INSERT", "INTO", "DROP"],
]);

/** The tokens of `sql`, and the comments after the last one. */
function tokenize(sql: string): { tokens: Token[]; notes: string[] } {
  const tokens: Token[] = [];
  let notes: string[] = [];
  let end = 0;
  for (const match of sql.matchAll(TOKENS)) {
    const text = match[0];
    const last = tokens[tokens.length - 1];
    const gap = sql.slice(end, match.index);
    end = match.index + text.length;
    if (text.startsWith("--") || text.startsWith("/*")) {
      const sameLine = last && notes.length === 0 && !gap.includes("\n");
      (sameLine ? last.trailing : notes).push(text.trimEnd());
      continue;
    }
    const word = match[1]?.toUpperCase() ?? "";
    // A word such as LEFT is a function when a bracket follows it.
    const call = JOIN_WORDS.includes(word) && /^\s*\(/.test(sql.slice(end, end + 20));
    const keyword = KEYWORDS.has(word) && !call && last?.text !== ".";
    tokens.push({ text: keyword ? word : text, word, space: gap !== "", notes, trailing: [] });
    notes = [];
  }
  return { tokens, notes };
}

function isLineComment(text: string): boolean {
  return text.startsWith("--");
}

/** True when a table option, such as LOCATION, starts at token `i`. */
function startsOption(tokens: Token[], i: number): boolean {
  const next = tokens[i + 1];
  // A table can have one of these words as its name.
  if (["TABLE", "VIEW", "EXISTS"].includes(tokens[i - 1]?.word)) return false;
  switch (tokens[i].word) {
    case "STORED":
      return next?.word === "AS";
    case "PARTITIONED":
      return next?.word === "BY";
    case "LOCATION":
      return next?.text.startsWith("'") ?? false;
    case "OPTIONS":
      return next?.text === "(";
    default:
      return false;
  }
}

/** True when a clause of a query starts at token `i`. */
function startsClause(tokens: Token[], i: number): boolean {
  const { word } = tokens[i];
  const before = tokens[i - 1];
  const next = tokens[i + 1];
  if (before?.text === ".") return false;
  if (word === "GROUP" || word === "ORDER") return next?.word === "BY";
  if (word === "FROM") {
    return !(before?.word === "DISTINCT" && ["IS", "NOT"].includes(tokens[i - 2]?.word));
  }
  if (SET_WORDS.includes(word)) {
    return ["SELECT", "ALL", "DISTINCT"].includes(next?.word) || (next?.text === "(" && word !== "EXCEPT");
  }
  if (word === "JOIN" || JOIN_WORDS.includes(word)) {
    return next?.text !== "(" && !JOIN_WORDS.includes(before?.word);
  }
  return ["SELECT", "WHERE", "HAVING", "QUALIFY", "LIMIT", "OFFSET"].includes(word);
}

/** True when the SELECT at token `start` has a list that needs more lines, as with comments in it. */
function hasLongList(tokens: Token[], start: number): boolean {
  let depth = 0;
  let length = 0;
  let commas = 0;
  let comments = 0;
  for (let i = start + 1; i < tokens.length; i++) {
    const { text, word, notes, trailing } = tokens[i];
    if (text === "(") depth++;
    if (text === ")" && --depth < 0) break;
    if (depth === 0 && word === "FROM" && startsClause(tokens, i)) break;
    if (depth === 0 && text === ",") commas++;
    comments += notes.length + trailing.filter(isLineComment).length;
    length += text.length + Number(tokens[i].space);
  }
  return commas > 0 && (length > LONG_LIST || comments > 0);
}

/** True for the last word before the list: SELECT, or its DISTINCT or ALL. */
function endsSelectWord(tokens: Token[], i: number): boolean {
  const modifiers = ["DISTINCT", "ALL"];
  if (tokens[i].word === "SELECT") return !modifiers.includes(tokens[i + 1]?.word);
  return tokens[i - 1]?.word === "SELECT" && modifiers.includes(tokens[i].word);
}

function queryFrame(indent: number, close: number, ddl: boolean): Frame {
  return { kind: "query", indent, close, clause: "", columns: false, cases: 0, betweens: 0, ddl };
}

/** The frame of the bracket at token `i`. `line` is the indent of the line it is on. */
function openFrame(tokens: Token[], i: number, parent: Frame, line: number): Frame {
  const frame = queryFrame(line + 2, line, false);
  if (QUERY_START.includes(tokens[i + 1]?.word)) return frame;
  const list = parent.ddl && tokens[i - 1]?.word !== "BY" && tokens[i + 1]?.text !== ")";
  return { ...frame, kind: list ? "list" : "inline" };
}

function layoutTokens(tokens: Token[]): string {
  const frames: Frame[] = [queryFrame(0, 0, tokens[0]?.word === "CREATE")];
  let out = "";
  let line = 0;
  /** The indent of the next token when it goes on a new line. */
  let pending: number | null = null;
  /** True after a line comment, which must be the last text on its line. */
  let mustBreak = false;

  for (let i = 0; i < tokens.length; i++) {
    const { text, word, space, notes, trailing } = tokens[i];
    const frame = frames[frames.length - 1];
    const plain = frame.kind === "query" && frame.cases === 0;
    let breakAt = pending;
    pending = null;

    if (text === ")" && frames.length > 1) {
      frames.pop();
      if (frame.kind !== "inline") breakAt = frame.close;
    } else if (text === "(") {
      // The line of this bracket can start at this token.
      const opened = openFrame(tokens, i, frame, breakAt ?? line);
      frames.push(opened);
      if (opened.kind !== "inline") pending = opened.indent;
    } else if (text === ",") {
      if (frame.kind === "list") pending = frame.indent;
      if (plain && frame.clause === "WITH") pending = frame.indent;
      if (plain && frame.clause === "SELECT" && frame.columns) pending = frame.indent + 2;
    } else if (word === "CASE") {
      frame.cases++;
    } else if (word === "END" && frame.cases > 0) {
      frame.cases--;
    } else if (word === "BETWEEN") {
      frame.betweens++;
    } else if (word === "AND" && frame.betweens > 0) {
      frame.betweens--;
    } else if (plain && frame.ddl && startsOption(tokens, i)) {
      breakAt = frame.indent;
    } else if (plain && word === "WITH" && (!frame.ddl || tokens[i - 1]?.word === "AS")) {
      frame.clause = "WITH";
      frame.ddl = false;
      breakAt = frame.indent;
    } else if (plain && (!frame.ddl || word === "SELECT") && startsClause(tokens, i)) {
      frame.clause = word;
      frame.ddl = false;
      breakAt = frame.indent;
      if (word === "SELECT") frame.columns = hasLongList(tokens, i);
    } else if (plain && (word === "AND" || word === "OR") && !["SELECT", ""].includes(frame.clause)) {
      breakAt = frame.indent + 2;
    }

    if (plain && frame.columns && endsSelectWord(tokens, i)) pending = frame.indent + 2;

    if (breakAt === null && (mustBreak || notes.length > 0)) {
      const level = text === ")" ? frames[frames.length - 1] : frame;
      breakAt = out === "" ? 0 : level.indent + 2;
    }
    if (breakAt !== null) {
      for (const part of [...notes, text]) {
        out += `${out === "" ? "" : "\n"}${" ".repeat(breakAt)}${part}`;
      }
      line = breakAt;
    } else {
      const comma = plain && tokens[i - 1]?.text === ",";
      out += ((space || comma) && out !== "" ? " " : "") + text;
    }
    for (const comment of trailing) out += ` ${comment}`;
    mustBreak = trailing.some(isLineComment);

    if (text === ";" && frames.length === 1) {
      frames[0] = queryFrame(0, 0, tokens[i + 1]?.word === "CREATE");
      pending = 0;
    }
  }
  return out;
}

/** The statement with one clause, column or option on each line. */
export function layoutSql(sql: string): string {
  const { tokens, notes } = tokenize(sql);
  const result = [layoutTokens(tokens), ...notes].filter((part) => part !== "").join("\n");
  return sameParts(sql, result) ? result : sql;
}

/** True when both texts have the same words and comments, and `after` joins no two words. */
function sameParts(before: string, after: string): boolean {
  const [a, b] = [partsOf(before), partsOf(after)];
  return (
    a.length === b.length &&
    a.every(({ text, space }, i) => text === b[i].text && (i === 0 || b[i].space || !space))
  );
}

function partsOf(sql: string): { text: string; space: boolean }[] {
  let end = 0;
  return [...sql.matchAll(TOKENS)].map((match) => {
    const space = match.index > end;
    end = match.index + match[0].length;
    const word = match[1]?.toUpperCase();
    return { text: word !== undefined && KEYWORDS.has(word) ? word : match[0].trimEnd(), space };
  });
}

/** The offset in `after` of the character at `offset` in `before`. Only their space differs. */
export function sameOffset(before: string, after: string, offset: number): number {
  let left = before.slice(0, offset).replace(/\s/g, "").length;
  for (let i = 0; i < after.length; i++) {
    if (left === 0) return i;
    if (/\S/.test(after[i])) left--;
  }
  return after.length;
}

const SECRET_NOTE = "-- Beacon hides secret values as '***'. Enter them again before you run this statement.";

/** The create statement of a table as the text of a query tab. */
export function createStatementText(definition: string): string {
  const text = layoutSql(definition);
  return definition.includes("'***'") ? `${SECRET_NOTE}\n${text}` : text;
}
