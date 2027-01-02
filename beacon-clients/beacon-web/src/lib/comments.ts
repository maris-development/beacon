/** Table and column comments, which Beacon stores with `COMMENT ON`. */

import {
  isSystemSchema,
  sqlIdent,
  type CatalogDefaults,
  type TableRef,
} from "@/lib/catalog";
import type { TableSchema } from "@/lib/schema";

/** True for a table that can have comments. Beacon's metadata tables cannot. */
export function takesComments(table: TableRef, defaults: CatalogDefaults): boolean {
  if (table.schema.toLowerCase() === "information_schema") return false;
  return table.catalog !== defaults.catalog || !isSystemSchema(table.schema);
}

/** Sets the comment of a table, or of `column`. An empty text deletes it. */
export function commentSql(table: TableRef, column: string | null, text: string): string {
  const path = [table.catalog, table.schema, table.name, ...(column === null ? [] : [column])];
  const comment = text.trim();
  return [
    "COMMENT ON",
    column === null ? "TABLE" : "COLUMN",
    path.map(sqlIdent).join("."),
    "IS",
    comment === "" ? "NULL" : `'${comment.replace(/'/g, "''")}'`,
  ].join(" ");
}

/** The schema with the new comment, so the page does not load a wide schema again. */
export function withComment(schema: TableSchema, column: string | null, text: string): TableSchema {
  const comment = text.trim();
  if (column === null) return { ...schema, comment };
  return {
    ...schema,
    columns: schema.columns.map((c) => (c.name === column ? { ...c, comment } : c)),
  };
}
