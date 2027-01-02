/** A fast search in the columns of a table, which can have more than 100,000. */

import type { SchemaColumn, TableSchema } from "@/lib/schema";

interface ColumnIndex {
  /** The names in lower case, in the order of the columns. */
  lower: string[];
  /** The place of each name. Built on the first need, because it costs more than a search. */
  places: Map<string, number> | null;
}

/**
 * 0 for the full name, 1 for its start, 2 for the start of a word in it, 3 for a
 * part inside a word, 4 for all words of the text in any place.
 */
export type MatchRank = 0 | 1 | 2 | 3 | 4;

export interface ColumnMatch {
  column: SchemaColumn;
  rank: MatchRank;
}

/** The typed text in lower case, and its words. */
export interface Needle {
  text: string;
  words: string[];
}

/** An index lives as long as its schema. */
const indexes = new WeakMap<TableSchema, ColumnIndex>();

function indexOf(schema: TableSchema): ColumnIndex {
  let index = indexes.get(schema);
  if (!index) {
    index = { lower: schema.columns.map((column) => column.name.toLowerCase()), places: null };
    indexes.set(schema, index);
  }
  return index;
}

function placesOf(schema: TableSchema): Map<string, number> {
  const index = indexOf(schema);
  index.places ??= new Map(schema.columns.map((column, i) => [column.name, i]));
  return index.places;
}

export function hasColumn(schema: TableSchema, name: string): boolean {
  return placesOf(schema).has(name);
}

/** An attribute has the name of its variable and a point before its own name. */
export function isAttribute(name: string): boolean {
  return name.includes(".");
}

export function toNeedle(text: string): Needle {
  const lower = text.toLowerCase();
  return { text: lower, words: lower.split(/[\s_.]+/).filter(Boolean) };
}

/** The rank of the needle in `name`, or -1. The name is in lower case. */
export function matchRank(name: string, { text, words }: Needle): -1 | MatchRank {
  const at = name.indexOf(text);
  if (at === 0) return name.length === text.length ? 0 : 1;
  if (at > 0) return /[\p{L}\p{N}]/u.test(name[at - 1]) ? 3 : 2;
  if (words.length < 2) return -1;
  for (const word of words) {
    if (!name.includes(word)) return -1;
  }
  return 4;
}

/** True when a name that the user uses often can move up. Inside a word, a match is too weak. */
export function canMoveUp(rank: MatchRank): boolean {
  return rank !== 3;
}

/** Types of one group can be equal in a join. */
function typeGroup(dataType: string): string {
  if (/^(Large)?Utf8/.test(dataType)) return "text";
  return /^U?(Int|Float|Timestamp|Decimal)/.exec(dataType)?.[1] ?? dataType;
}

/**
 * The columns that both tables have, with the same name and a type of the same
 * group. The `used` names come first. The others are variables only.
 */
export function sharedColumns(
  left: TableSchema,
  right: TableSchema,
  text: string,
  limit: number,
  used: Iterable<string> = [],
): string[] {
  const needle = toNeedle(text);
  const [small, large] = left.columns.length < right.columns.length ? [left, right] : [right, left];
  const found = new Set<string>();
  function add(name: string, column: SchemaColumn | undefined) {
    if (!column || matchRank(name.toLowerCase(), needle) === -1) return;
    const place = placesOf(large).get(name);
    if (place === undefined) return;
    if (typeGroup(large.columns[place].dataType) === typeGroup(column.dataType)) found.add(name);
  }
  for (const name of used) add(name, small.columns[placesOf(small).get(name) ?? -1]);
  for (const column of small.columns) {
    if (found.size >= limit) break;
    if (!isAttribute(column.name)) add(column.name, column);
  }
  return [...found].slice(0, limit);
}

/**
 * The best `limit` columns for `text`, best first. The `used` names come before
 * the others, and variables come before attributes.
 */
export function searchColumns(
  schema: TableSchema,
  text: string,
  limit: number,
  used: Iterable<string> = [],
): ColumnMatch[] {
  const { lower } = indexOf(schema);
  const needle = toNeedle(text);
  const first = new Map<number, ColumnMatch>();
  for (const name of used) {
    const i = placesOf(schema).get(name);
    const rank = i === undefined ? -1 : matchRank(lower[i], needle);
    if (i !== undefined && rank !== -1 && canMoveUp(rank)) first.set(i, { column: schema.columns[i], rank });
  }

  // Two lists for each rank: variables, then attributes.
  const found: ColumnMatch[][] = Array.from({ length: 10 }, () => []);
  for (let i = 0; i < lower.length; i++) {
    const rank = matchRank(lower[i], needle);
    if (rank === -1) continue;
    const list = found[rank * 2 + (isAttribute(lower[i]) ? 1 : 0)];
    if (list.length < limit && !first.has(i)) list.push({ column: schema.columns[i], rank });
  }
  const full = found.splice(0, 2).flat();
  return [...full, ...first.values(), ...found.flat()].slice(0, limit);
}
