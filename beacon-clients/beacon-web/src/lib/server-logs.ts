/** Text and levels for the log of the server. */

import type { LogLevel, LogLine } from "@maris-development/beacon-client";

export const LOG_LEVELS: readonly { value: LogLevel; label: string }[] = [
  { value: "error", label: "Errors" },
  { value: "warn", label: "Warnings" },
  { value: "info", label: "Info" },
  { value: "trace", label: "All" },
];

function fieldText(value: unknown): string {
  return typeof value === "string" ? value : JSON.stringify(value);
}

/** The fields as `name=value` parts. */
export function fieldsText(fields: Record<string, unknown>): string {
  return Object.entries(fields)
    .map(([name, value]) => `${name}=${fieldText(value)}`)
    .join(" ");
}

/** The time of a line in the time zone of the browser, with milliseconds. */
export function logTime(time: string): string {
  const date = new Date(time);
  const clock = date.toLocaleTimeString("en-GB");
  return `${clock}.${String(date.getMilliseconds()).padStart(3, "0")}`;
}

/** One line as plain text, for a copy. */
export function lineText({ time, level, target, message, fields, spans }: LogLine): string {
  const scope = spans.map((span) => `${span.name}{${fieldsText(span.fields)}}:`);
  const parts = [time, level.toUpperCase().padStart(5), ...scope, `${target}:`, message];
  return [...parts, fieldsText(fields)].filter(Boolean).join(" ");
}
