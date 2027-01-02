import { describe, expect, it } from "vitest";

import { commentSql, takesComments, withComment } from "../src/lib/comments";
import { parseTableSchema } from "../src/lib/schema";

const DEFAULTS = { catalog: "beacon", schema: "public" };
const CTD = { ...DEFAULTS, name: "ctd" };

describe("commentSql", () => {
  it("names the table and the column in full", () => {
    expect(commentSql(CTD, null, " CTD casts ")).toBe(
      "COMMENT ON TABLE beacon.public.ctd IS 'CTD casts'",
    );
    expect(commentSql({ ...CTD, name: "My Casts" }, "TEMP.units", "a")).toBe(
      `COMMENT ON COLUMN beacon.public."My Casts"."TEMP.units" IS 'a'`,
    );
  });

  it("keeps a quote inside the text", () => {
    expect(commentSql(CTD, "temp", "It's'; DROP TABLE ctd; --")).toBe(
      "COMMENT ON COLUMN beacon.public.ctd.temp IS 'It''s''; DROP TABLE ctd; --'",
    );
  });

  it("deletes the comment for an empty text", () => {
    expect(commentSql(CTD, null, "  \n")).toBe("COMMENT ON TABLE beacon.public.ctd IS NULL");
  });
});

describe("takesComments", () => {
  it("leaves out the metadata tables only", () => {
    expect(takesComments(CTD, DEFAULTS)).toBe(true);
    expect(takesComments({ ...CTD, schema: "system" }, DEFAULTS)).toBe(false);
    expect(takesComments({ ...CTD, schema: "information_schema" }, DEFAULTS)).toBe(false);
    expect(takesComments({ ...CTD, catalog: "lake", schema: "system" }, DEFAULTS)).toBe(true);
    expect(takesComments({ ...CTD, catalog: "lake", schema: "information_schema" }, DEFAULTS)).toBe(false);
  });
});

describe("the comments of a schema", () => {
  const schema = parseTableSchema({
    fields: [
      { name: "depth", data_type: "Float64", nullable: true, metadata: { comment: "Unit: m" } },
      { name: "temp", data_type: "Float64", nullable: true, metadata: {} },
    ],
    metadata: { comment: "CTD casts" },
  });

  it("come from the metadata", () => {
    expect(schema.comment).toBe("CTD casts");
    expect(schema.columns.map((column) => column.comment)).toEqual(["Unit: m", ""]);
    expect(parseTableSchema(null)).toEqual({ comment: "", columns: [] });
  });

  it("change for the edited part only", () => {
    expect(withComment(schema, null, " new ")).toEqual({ ...schema, comment: "new" });
    const columns = withComment(schema, "temp", "Unit: degC").columns;
    expect(columns.map((column) => column.comment)).toEqual(["Unit: m", "Unit: degC"]);
  });
});
