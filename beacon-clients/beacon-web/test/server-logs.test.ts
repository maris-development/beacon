import { describe, expect, it } from "vitest";

import { fieldsText, lineText } from "../src/lib/server-logs";

describe("log lines", () => {
  it("writes the fields and the spans of a line as text", () => {
    expect(fieldsText({ error: "no table", rows: 7, ok: false })).toBe("error=no table rows=7 ok=false");
    const line = {
      id: 1,
      time: "2027-01-01T10:00:00.000Z",
      level: "warn" as const,
      target: "beacon_core::runtime",
      message: "query failed",
      fields: { rows: 7 },
      spans: [{ name: "query", fields: { query_id: "q" } }],
    };
    expect(lineText(line)).toBe(
      "2027-01-01T10:00:00.000Z  WARN query{query_id=q}: beacon_core::runtime: query failed rows=7",
    );
  });
});
