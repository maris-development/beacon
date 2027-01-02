import { describe, expect, it } from "vitest";

import type { CatalogTree, TableRef } from "../src/lib/catalog";
import { matchRank, searchColumns, sharedColumns, toNeedle } from "../src/lib/column-search";
import { countNames, learnNames, nameUse } from "../src/lib/name-use";
import type { TableSchema } from "../src/lib/schema";
import type { SqlMetadata } from "../src/lib/sql-completion";
import { namesIn, readCursor, resolveTable, tablesIn } from "../src/lib/sql-scope";
import { suggest } from "../src/lib/sql-suggest";

function schemaOf(names: string[]): TableSchema {
  return { comment: "", columns: names.map((name) => ({ name, dataType: "Float64", comment: "" })) };
}

const schema = (...names: string[]) => schemaOf(names);

const table = (name: string, schemaName = "public"): TableRef => ({
  catalog: "beacon",
  schema: schemaName,
  name,
});

const tree: CatalogTree = {
  defaults: { catalog: "beacon", schema: "public" },
  catalogs: [],
  tables: [table("stations"), table("casts"), table("My Table"), table("plugins", "system")],
};

/** Reads the text at the `|` mark. */
function cursor(marked: string) {
  return readCursor(marked.replace("|", ""), marked.indexOf("|"));
}

describe("searchColumns", () => {
  it("puts a match at the start first, then at a word, then inside a word", () => {
    const columns = schema("salinity", "x_unit", "unit_a", "community", "a.unit");
    const names = searchColumns(columns, "UNIT", 10).map((match) => match.column.name);
    expect(names).toEqual(["unit_a", "x_unit", "a.unit", "community"]);
    expect(searchColumns(columns, "", 2).map((m) => m.column.name)).toEqual(["salinity", "x_unit"]);
    expect(matchRank("abc", toNeedle("z"))).toBe(-1);
  });

  it("finds the full name after many longer names", () => {
    const names = Array.from({ length: 500 }, (_, i) => `temperature_${i}`);
    expect(searchColumns(schemaOf([...names, "Temp"]), "temp", 100)[0].column.name).toBe("Temp");
  });

  it("finds all words of the text, in any place", () => {
    const columns = schema("temp", "temperature_0042.valid_max", "max_temp", "time");
    for (const typed of ["temp max", "temp_max", "MAX.temp"]) {
      const names = searchColumns(columns, typed, 10).map((match) => match.column.name);
      expect(new Set(names)).toEqual(new Set(["temperature_0042.valid_max", "max_temp"]));
    }
    expect(searchColumns(columns, "temp depth", 10)).toEqual([]);
  });

  it("puts variables before attributes", () => {
    const columns = schema("temp", "temp.units", "temp_qc", "temp_qc.units", "sea.temp", "sea_temp");
    const names = searchColumns(columns, "tem", 10).map((match) => match.column.name);
    expect(names).toEqual(["temp", "temp_qc", "temp.units", "temp_qc.units", "sea_temp", "sea.temp"]);
  });

  it("puts used names first, but not when the match is weak", () => {
    const names = Array.from({ length: 500 }, (_, i) => `temp_${i}`);
    const columns = schemaOf([...names, "attempt"]);
    const found = searchColumns(columns, "temp", 3, ["temp_400", "attempt", "other"]);
    expect(found.map((match) => match.column.name)).toEqual(["temp_400", "temp_0", "temp_1"]);
  });

  it("searches 130,000 columns in a short time", () => {
    const names = Array.from({ length: 130_000 }, (_, i) => `temperature_${i}.valid_min`);
    const wide = schemaOf([...names, "Zebra"]);
    searchColumns(wide, "a", 100);
    const started = performance.now();
    expect(searchColumns(wide, "zeb", 100)).toHaveLength(1);
    expect(searchColumns(wide, "valid", 100)).toHaveLength(100);
    // The normal time is about 10 ms. The limit leaves room for a slow computer.
    expect(performance.now() - started).toBeLessThan(250);
  });
});

describe("readCursor", () => {
  it("finds the typed name and the tables of the statement", () => {
    const context = cursor("SELECT 1 FROM a; SELECT s.te| FROM stations AS s, casts c WHERE x = 1");
    expect(context).toMatchObject({ path: ["s", "te"], starts: [24, 26], end: 28, wantsTable: false });
    expect(context?.tables).toEqual([
      { path: ["stations"], alias: "s" },
      { path: ["casts"], alias: "c" },
    ]);
  });

  it("knows where a table must come", () => {
    for (const sql of ["SELECT * FROM |", "SELECT * FROM sta|", "SELECT * FROM a, |", "SELECT 1 FROM a JOIN beacon.sy|"]) {
      expect(cursor(sql)?.wantsTable).toBe(true);
    }
    expect(cursor("SELECT a, | FROM t")?.wantsTable).toBe(false);
    expect(cursor("SELECT a FROM t WHERE |")?.wantsTable).toBe(false);
  });

  it("reads a name with quotes, and replaces its closing quote", () => {
    expect(cursor('SELECT "My co|" FROM t')).toMatchObject({ path: ["My co"], starts: [7], end: 14 });
    expect(cursor('SELECT "|" FROM t')).toMatchObject({ path: [""], starts: [7], end: 9 });
  });

  it("knows a name with quotes, and the other names", () => {
    const context = cursor('SELECT lat, "temp m|" FROM t');
    expect(context).toMatchObject({ path: ["temp m"], quoted: true });
    expect([...context!.names]).toEqual(["select", "lat", "from", "t"]);
    expect(cursor('SELECT "a" |')?.quoted).toBe(false);
  });

  it("gives nothing in a text, a comment or a number", () => {
    for (const sql of ["SELECT 'a|b'", "SELECT 'a|", "SELECT 1 -- te|", "/* a | */ SELECT 1", "SELECT 1.|", "SELECT f(x).|"]) {
      expect(cursor(sql)).toBeNull();
    }
    expect(cursor("SELECT 'a' |")).not.toBeNull();
  });
});

describe("tables", () => {
  it("reads the tables of each kind of statement", () => {
    const paths = (sql: string) => tablesIn(sql).map((t) => t.path.join("."));
    expect(paths('SELECT * FROM A LEFT JOIN beacon.system."P q" ON 1 = 1 WHERE b IN (SELECT 1 FROM c)')).toEqual([
      "a",
      "beacon.system.P q",
      "c",
    ]);
    expect(paths("INSERT INTO t SELECT 1 -- FROM x")).toEqual(["t"]);
    expect(tablesIn("SELECT * FROM a WHERE b")[0].alias).toBeNull();
  });

  it("resolves a path in the catalog", () => {
    expect(resolveTable(["stations"], tree)?.name).toBe("stations");
    expect(resolveTable(["system", "plugins"], tree)?.schema).toBe("system");
    expect(resolveTable(["beacon", "system", "plugins"], tree)?.name).toBe("plugins");
    expect(resolveTable(["plugins"], tree)).toBeNull();
  });
});

describe("name use", () => {
  it("reads names and no text values", () => {
    expect([...namesIn("SELECT Temp, \"Sea Temp\" FROM t WHERE x = 'secret' -- note")]).toEqual([
      ...["select", "temp", "Sea Temp", "from", "t", "where", "x"],
    ]);
  });

  it("counts a name for each query, and forgets old names", () => {
    let use = countNames(new Map(), ["old", "a"]);
    use = countNames(use, ["a", "b"]);
    expect([...use.keys()]).toEqual(["a", "b", "old"]);
    for (let i = 0; i < 150; i++) use = countNames(use, ["b"]);
    expect([...use.keys()]).toEqual(["b"]);
  });

  it("learns without storage", () => {
    learnNames("SELECT learned_name FROM t");
    expect(nameUse().get("learned_name")).toBe(1);
  });
});

describe("suggest", () => {
  const schemas: Record<string, TableSchema> = {
    stations: schema("station", "temp", "temp.units", "Sea Temp", "discount"),
    casts: schema("station", "depth"),
  };
  const metadata = (load?: SqlMetadata["loadSchema"]): SqlMetadata => ({
    tables: ["stations", "casts", "beacon.system.plugins"],
    functions: [{ name: "count", params: [] }],
    aggregates: new Set(["count", "avg"]),
    tree,
    loadSchema: load ?? ((ref) => schemas[ref.name] ?? null),
  });
  async function at(marked: string, load?: SqlMetadata["loadSchema"], used = new Map<string, number>()) {
    return (await suggest(cursor(marked)!, metadata(load), used)).map((s) => `${s.kind}:${s.insert}`);
  }

  it("puts columns first, and a good function before a weak column", async () => {
    expect((await at("SELECT te| FROM stations")).slice(0, 2)).toEqual(["column:temp", 'column:"temp.units"']);
    expect(await at("SELECT count| FROM stations")).toEqual(["function:count($0)", "column:discount"]);
    expect((await at("SELECT 1 AS a, from|"))[0]).toBe("keyword:FROM");
  });

  it("gives only the columns of the named table", async () => {
    expect(await at("SELECT c.| FROM stations s JOIN casts c")).toEqual(["column:station", "column:depth"]);
    expect(await at("SELECT stations.sea| FROM stations")).toEqual(['column:"Sea Temp"']);
  });

  it("finds a column with a point in its name", async () => {
    for (const typed of ["temp.un", "s.temp.un", "stations.temp."]) {
      expect(await at(`SELECT ${typed}| FROM stations s`)).toEqual(['column:"temp.units"']);
    }
  });

  it("puts the table before a name that two tables have", async () => {
    const found = await at("SELECT stat| FROM stations s JOIN casts c");
    expect(found.slice(0, 2)).toEqual(["column:s.station", "column:c.station"]);
  });

  it("gives full conditions after ON", async () => {
    const join = "clause:s.station = c.station";
    expect((await at("SELECT 1 FROM stations s JOIN casts c ON |"))[0]).toBe(join);
    expect((await at("SELECT 1 FROM stations s JOIN casts c ON sta|"))[0]).toBe(join);
    expect((await at("SELECT 1 FROM stations s JOIN casts c ON s.|"))[0]).toBe(join);
    expect((await at("SELECT 1 FROM stations s JOIN casts c ON c.sta|"))[0]).toBe("clause:c.station = s.station");
    expect((await at("SELECT 1 FROM stations JOIN casts ON |"))[0]).toBe("clause:stations.station = casts.station");
  });

  it("gives a join condition only once, and only with known tables", async () => {
    for (const sql of [
      "SELECT 1 FROM stations s JOIN casts c ON s.station = c.station AND |",
      "SELECT 1 FROM stations s JOIN casts c ON s.station = c.station WHERE temp > 1 AND |",
      "SELECT 1 FROM stations s JOIN (SELECT * FROM casts) c ON |",
      "SELECT 1 FROM stations s, casts c WHERE |",
    ]) {
      expect((await at(sql)).filter((s) => s.startsWith("clause"))).toEqual([]);
    }
    const inner = await at("SELECT 1 FROM x WHERE a IN (SELECT 1 FROM stations s JOIN casts c ON |)");
    expect(inner[0]).toBe("clause:s.station = c.station");
  });

  it("needs a type of the same group for a join", () => {
    const typed = (dataType: string): TableSchema => ({
      comment: "",
      columns: [{ name: "id", dataType, comment: "" }],
    });
    expect(sharedColumns(typed("Utf8"), typed("LargeUtf8"), "", 10)).toEqual(["id"]);
    expect(sharedColumns(typed("Int32"), typed("Utf8"), "", 10)).toEqual([]);
    expect(sharedColumns(typed("Int32"), typed("UInt64"), "", 10)).toEqual(["id"]);
  });

  it("gives only the shared names in USING", async () => {
    expect(await at("SELECT 1 FROM stations s JOIN casts c USING (|)")).toEqual(["clause:station"]);
    expect(await at("SELECT 1 FROM stations s JOIN casts c USING (te|)")).toEqual([]);
  });

  it("gives the SELECT list without aggregates after GROUP BY", async () => {
    const clauses = async (sql: string) =>
      (await at(sql)).filter((s) => s.startsWith("clause")).map((s) => s.slice(7));
    const select = "SELECT station, date_trunc('day', t) AS day, COUNT(*) AS n, round(avg(temp), 1) FROM stations";
    expect(await clauses(`${select} GROUP BY |`)).toEqual([
      "station, date_trunc('day', t)",
      "station",
      "date_trunc('day', t)",
    ]);
    expect(await clauses(`${select} GROUP BY Station, |`)).toEqual(["date_trunc('day', t)"]);
    expect(await clauses(`${select} GROUP BY da|`)).toEqual(["date_trunc('day', t)"]);
    expect(await clauses(`${select} ORDER BY |`)).toEqual([]);
    expect(await clauses("SELECT DISTINCT a b, CASE WHEN x THEN 1 END, *, 5, sum(y) OVER (), t.\"C d\" FROM t GROUP BY |")).toEqual([
      'a, CASE WHEN x THEN 1 END, t."C d"',
      "a",
      "CASE WHEN x THEN 1 END",
      't."C d"',
    ]);
  });

  it("gives tables and no columns after FROM", async () => {
    const found = await at("SELECT * FROM sta|");
    expect(found[0]).toBe("table:stations");
    expect(found.some((s) => s.startsWith("column"))).toBe(false);
    expect(await at("SELECT * FROM beacon.sys|")).toEqual(["table:beacon.system.plugins"]);
  });

  it("does not replace a new alias", async () => {
    for (const sql of ["SELECT 1 FROM stations s|", "SELECT 1 FROM stations AS te|", "SELECT temp AS te| FROM stations"]) {
      expect(await at(sql)).toEqual([]);
    }
    expect(await at("SELECT 1 FROM stations whe|")).toEqual(["keyword:WHERE", "keyword:WHEN"]);
  });

  it("puts names in use first", async () => {
    const used = new Map([["depth", 1], ["count", 5]]);
    expect((await at("SELECT c.| FROM casts c", undefined, used))[0]).toBe("column:depth");
    // The count is higher than each column that starts with the text.
    expect((await at("SELECT co| FROM stations", undefined, used))[0]).toBe("function:count($0)");
    expect((await at("SELECT te| FROM stations WHERE temp > 1 AND \"temp.units\" = 'C'"))[0]).toBe("column:temp");
    expect((await at("SELECT disco| FROM stations WHERE discount > 1"))[0]).toBe("column:discount");
  });

  it("does not wait long for columns that load", async () => {
    const never = () => new Promise<TableSchema | null>(() => {});
    expect(await at("SELECT count| FROM stations", never)).toEqual(["function:count($0)"]);
    const soon = async () => schemas.stations;
    expect((await at("SELECT te| FROM stations", soon))[0]).toBe("column:temp");
  });
});
