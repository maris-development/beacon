/** How much this browser uses each column, table and function in its queries. */

import { namesIn } from "@/lib/sql-scope";

const STORAGE_KEY = "beacon.name-use";

/** Each new query lowers the older counts, so names that are no longer in use go down and out. */
const DECAY = 0.97;
const FORGET_BELOW = 0.05;
const MAX_NAMES = 500;

/** Long statements carry data, and reading them costs time. */
const MAX_SQL_LENGTH = 50_000;

export type NameUse = ReadonlyMap<string, number>;

/** The counts after one more query with these names. */
export function countNames(use: NameUse, names: Iterable<string>): Map<string, number> {
  const next = new Map([...use].map(([name, count]) => [name, count * DECAY]));
  for (const name of names) next.set(name, (next.get(name) ?? 0) + 1);
  const kept = [...next].filter(([, count]) => count >= FORGET_BELOW);
  return new Map(kept.sort((a, b) => b[1] - a[1]).slice(0, MAX_NAMES));
}

function load(): Map<string, number> {
  try {
    const stored: unknown = JSON.parse(localStorage.getItem(STORAGE_KEY) ?? "[]");
    if (!Array.isArray(stored)) return new Map();
    return new Map(
      stored.filter((entry) => typeof entry?.[0] === "string" && Number.isFinite(entry[1])),
    );
  } catch {
    return new Map();
  }
}

let current: Map<string, number> | null = null;

export function nameUse(): NameUse {
  current ??= load();
  return current;
}

/** Counts the names of a query that ran without an error. It keeps no text values. */
export function learnNames(sql: string): void {
  if (sql.length > MAX_SQL_LENGTH) return;
  current = countNames(nameUse(), namesIn(sql));
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify([...current]));
  } catch {
    // Without storage, the counts last until the page closes.
  }
}
