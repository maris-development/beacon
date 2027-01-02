/** Error helpers shared across pages. */

import { ApiError } from "@maris-development/beacon-client";

/** Extracts a human-readable message from any thrown value. */
export function errorMessage(err: unknown): string {
  if (err instanceof ApiError) {
    return bodyText(err.body) || `Request failed (HTTP ${err.status})`;
  }
  if (err instanceof Error) return err.message;
  return String(err);
}

/** The text of a response body. The server sends most errors as a JSON string. */
function bodyText(body: string): string {
  try {
    const parsed: unknown = JSON.parse(body);
    return typeof parsed === "string" ? parsed : body;
  } catch {
    return body;
  }
}

/** True when the error is an authentication failure (expired/invalid session). */
export function isUnauthorized(err: unknown): boolean {
  return err instanceof ApiError && err.status === 401;
}
