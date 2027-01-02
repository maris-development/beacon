/**
 * What the SQL editor completes, and where it comes from.
 *
 * The suggestions are the runtime's live metadata:
 * - table names, including the `catalog.schema.table` path of every catalog and
 *   schema (from `catalogs`), so tables outside the default schema —
 *   `beacon.system`, `information_schema`, attached remotes — are reachable too,
 * - scalar, aggregate, and window functions (from `functions`), inserted with a
 *   `(` and documented with their signature, description, and parameters. Table
 *   functions (`read_parquet`, …) are absent: DataFusion does not catalog UDTFs,
 *   so the server has no list to serve,
 * - SQL keywords,
 * - the columns of the tables that the statement names. A beacon table can carry
 *   100K+ columns, so a schema loads only when a query names its table, stays in
 *   memory, and the search returns a short list (see `column-search`).
 */

import * as React from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";

import { useBeacon } from "@/lib/beacon-context";
import {
  isDefaultSchema,
  refKey,
  sqlName,
  useCatalogTree,
  type CatalogTree,
  type TableRef,
} from "@/lib/catalog";
import { HISTORY_MARKER } from "@/lib/query-history";
import { parseTableSchema, type TableSchema } from "@/lib/schema";

/** Parsed function metadata used to build completions and their documentation. */
export interface FnMeta {
  name: string;
  description?: string;
  returnType?: string;
  params: { name: string; dataType?: string; description?: string }[];
}

/** Everything the editor's completion provider offers. */
export interface SqlMetadata {
  /** Table names as they would be written in SQL (qualified when they must be). */
  tables: string[];
  functions: FnMeta[];
  /** The names of the aggregate functions. */
  aggregates: ReadonlySet<string>;
  tree: CatalogTree;
  /** The columns of a table: at once when they are in memory. Null when the server refuses. */
  loadSchema: (table: TableRef) => TableSchema | null | Promise<TableSchema | null>;
}

/** The aggregates that the editor knows when the server gives no list. */
const BASE_AGGREGATES = ["count", "sum", "avg", "mean", "min", "max", "median"];

const AGGREGATES_SQL = `${HISTORY_MARKER} SELECT DISTINCT routine_name FROM information_schema.routines WHERE function_type = 'AGGREGATE'`;

export const EMPTY_METADATA: SqlMetadata = {
  tables: [],
  functions: [],
  aggregates: new Set(BASE_AGGREGATES),
  tree: { defaults: { catalog: "", schema: "" }, catalogs: [], tables: [] },
  loadSchema: () => null,
};

/** The columns in memory are good for this time. After it, they load again in the background. */
const SCHEMA_FRESH_MS = 5 * 60_000;
const SCHEMA_KEEP_MS = 30 * 60_000;
/** The time before a new try for a table without a readable schema. */
const SCHEMA_RETRY_MS = 30_000;

function useSchemaLoader(): SqlMetadata["loadSchema"] {
  const beacon = useBeacon();
  const queryClient = useQueryClient();
  return React.useCallback(
    (table: TableRef) => {
      const queryKey = ["table-schema", refKey(table)];
      const state = queryClient.getQueryState<TableSchema>(queryKey);
      if (state?.status === "error" && Date.now() - state.errorUpdatedAt < SCHEMA_RETRY_MS) return null;
      const load = queryClient
        .fetchQuery({
          queryKey,
          queryFn: async () =>
            parseTableSchema(
              await beacon.tableSchema(table.name, { catalog: table.catalog, schema: table.schema }),
            ),
          staleTime: SCHEMA_FRESH_MS,
          gcTime: SCHEMA_KEEP_MS,
        })
        .catch(() => null);
      return state?.data ?? load;
    },
    [beacon, queryClient],
  );
}

/** Pull a function name out of a metadata object (the API isn't uniform). */
function fnName(o: Record<string, unknown>): string | undefined {
  const v = o.function_name ?? o.name ?? o.function ?? o.id;
  return typeof v === "string" ? v : undefined;
}

/** True for the API's placeholder text, which we don't want to render as docs. */
export function isPlaceholder(s: string | undefined): boolean {
  return !s || /^No (documentation|description) available$/i.test(s);
}

/** Parse a raw `/api/functions` entry into {@link FnMeta}. */
function parseFn(o: Record<string, unknown>): FnMeta | null {
  const name = fnName(o);
  if (!name) return null;
  const rawParams = Array.isArray(o.params) ? (o.params as Record<string, unknown>[]) : [];
  return {
    name,
    description: typeof o.description === "string" ? o.description : undefined,
    returnType: typeof o.return_type === "string" ? o.return_type : undefined,
    params: rawParams.map((p) => ({
      name: typeof p.name === "string" ? p.name : "",
      dataType: typeof p.data_type === "string" ? p.data_type : undefined,
      description: typeof p.description === "string" ? p.description : undefined,
    })),
  };
}

/** `name(a: T, b: U) → R`, the signature line of a function's documentation. */
export function fnSignature(fn: FnMeta): string {
  const params = fn.params
    .map((p) => (p.dataType ? `${p.name}: ${p.dataType}` : p.name))
    .join(", ");
  return `${fn.name}(${params})${fn.returnType ? ` → ${fn.returnType}` : ""}`;
}

/** A function's documentation as markdown, for the suggestion's detail pane. */
export function fnDocumentation(fn: FnMeta): string {
  const lines = [`\`\`\`\n${fnSignature(fn)}\n\`\`\``];
  if (!isPlaceholder(fn.description)) lines.push(fn.description as string);
  const documented = fn.params.filter((p) => p.name && !isPlaceholder(p.description));
  if (documented.length > 0) {
    lines.push(documented.map((p) => `- \`${p.name}\` — ${p.description}`).join("\n"));
  }
  return lines.join("\n\n");
}

/**
 * Loads the metadata the completion provider offers.
 *
 * The catalog tree is names only, and the function catalog is a few hundred
 * entries fetched once per session. Columns load when a query names their table.
 */
export function useSqlMetadata(enabled = true): SqlMetadata {
  const beacon = useBeacon();
  const { tree } = useCatalogTree(enabled);
  const loadSchema = useSchemaLoader();

  const fnQuery = useQuery({
    queryKey: ["sql-function-docs"],
    queryFn: async () => {
      const functions = await beacon.functions<Record<string, unknown>[]>();
      const seen = new Set<string>();
      const out: FnMeta[] = [];
      for (const o of functions) {
        const fn = parseFn(o);
        if (!fn || seen.has(fn.name)) continue;
        seen.add(fn.name);
        out.push(fn);
      }
      return out.sort((a, b) => a.name.localeCompare(b.name));
    },
    staleTime: 60_000,
    enabled,
  });

  const aggregateQuery = useQuery({
    queryKey: ["sql-aggregates"],
    queryFn: async () => {
      const { rows } = await beacon.query({ sql: AGGREGATES_SQL });
      return rows.map((row) => String((row as Record<string, unknown>).routine_name));
    },
    staleTime: Infinity,
    enabled,
  });

  return React.useMemo(() => {
    if (!enabled) return EMPTY_METADATA;
    // A table in the default schema completes bare; anything else completes as
    // the qualified name that would actually resolve.
    const tables = tree.tables.map((table) =>
      isDefaultSchema(table, tree.defaults) ? table.name : sqlName(table, tree.defaults),
    );
    const aggregates = new Set([...BASE_AGGREGATES, ...(aggregateQuery.data ?? [])]);
    return { tables, functions: fnQuery.data ?? [], aggregates, tree, loadSchema };
  }, [enabled, tree, fnQuery.data, aggregateQuery.data, loadSchema]);
}

/**
 * The keywords offered alongside the metadata. Monaco's SQL mode is a tokenizer
 * only — it highlights keywords but suggests nothing — so the list lives here.
 */
export const SQL_KEYWORDS = [
  "SELECT", "FROM", "WHERE", "GROUP BY", "ORDER BY", "HAVING", "LIMIT", "OFFSET",
  "JOIN", "INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "CROSS JOIN", "ON", "USING",
  "AS", "AND", "OR", "NOT", "IN", "IS NULL", "IS NOT NULL", "BETWEEN", "LIKE", "ILIKE",
  "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "UNION", "UNION ALL",
  "INTERSECT", "EXCEPT", "WITH", "ASC", "DESC", "NULLS FIRST", "NULLS LAST",
  "CREATE TABLE", "CREATE VIEW", "CREATE MATERIALIZED VIEW", "CREATE EXTERNAL TABLE",
  "STORED AS", "LOCATION", "OPTIONS", "INSERT INTO", "VALUES", "UPDATE", "SET",
  "DELETE FROM", "DROP TABLE", "ALTER TABLE", "REFRESH", "EXPLAIN", "ANALYZE",
  "SHOW TABLES", "SHOW TABLES FROM", "SHOW CATALOGS", "COMMENT ON TABLE", "COMMENT ON COLUMN", "DESCRIBE",
];
