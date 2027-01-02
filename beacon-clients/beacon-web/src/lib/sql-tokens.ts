/** Splits SQL text into tokens, also when the text is not complete. */

export interface Token {
  kind: "name" | "quoted" | "value" | "comment" | "symbol";
  text: string;
  start: number;
  end: number;
}

const TOKENS =
  /(--[^\n]*|\/\*[\s\S]*?(?:\*\/|$))|('(?:[^']|'')*'?)|("(?:[^"\n]|"")*"?)|([\p{L}\p{N}_][\p{L}\p{N}_$]*)|\$([\p{L}\p{N}_]*)\$[\s\S]*?\$\5\$|\S/gu;

export function tokenize(sql: string): Token[] {
  return [...sql.matchAll(TOKENS)].map((match) => {
    // A body between `$$` signs is one value.
    const [text, comment, string, quoted, name, tag] = match;
    const value = string || tag !== undefined;
    const kind = comment ? "comment" : value ? "value" : quoted ? "quoted" : name ? "name" : "symbol";
    return { kind, text, start: match.index, end: match.index + text.length };
  });
}

export function isName(token: Token | undefined): token is Token & { kind: "name" | "quoted" } {
  return token?.kind === "name" || token?.kind === "quoted";
}

/** The name as the server reads it: lower case, unless it has quotes. */
export function nameOf(token: Token): string {
  if (token.kind === "name") return token.text.toLowerCase();
  return token.text.replace(/^"|"$/g, "").replace(/""/g, '"');
}

export function wordOf(token: Token | undefined): string {
  return token?.kind === "name" ? token.text.toUpperCase() : "";
}

