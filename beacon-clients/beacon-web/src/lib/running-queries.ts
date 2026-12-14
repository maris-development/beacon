/** Display helpers for the live query list. */

/** Compact duration label, e.g. 125000 -> "2 m 05 s". */
export function formatDuration(ms: number): string {
  if (!Number.isFinite(ms)) return "—";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return `${(Math.floor(ms / 100) / 10).toFixed(1)} s`;
  const pad = (n: number) => String(n).padStart(2, "0");
  const seconds = Math.floor(ms / 1000);
  if (seconds < 3600) return `${Math.floor(seconds / 60)} m ${pad(seconds % 60)} s`;
  return `${Math.floor(seconds / 3600)} h ${pad(Math.floor((seconds % 3600) / 60))} m`;
}

/** The text of a query: its SQL, or the JSON of a JSON query. */
export function queryText(query: unknown): string {
  if (query && typeof query === "object") {
    const sql = (query as Record<string, unknown>).sql;
    if (typeof sql === "string") return sql;
  }
  return JSON.stringify(query) ?? "";
}
