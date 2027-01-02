import { describe, expect, it } from "vitest";

import type { ArrowChunk } from "../src/lib/arrow-result";
import { EMPTY_PANEL, QueryPanels } from "../src/lib/query-panels";
import { shapeSql } from "../src/lib/result-shape";

/** A batch with one number column. */
function batch(numRows: number): ArrowChunk {
  return {
    numRows,
    schema: { fields: [{ name: "n", type: "Int64" }] },
    getChildAt: () => ({ get: (i: number) => i }),
  } as never;
}

/** A query that waits for the test before each batch. */
class FakeQuery {
  signal!: AbortSignal;
  private wake: (() => void) | null = null;
  private readonly queue: (ArrowChunk | Error | null)[] = [];

  constructor(readonly queryId: string) {}

  /** Sends a batch, an error, or null for the end. */
  async send(item: ArrowChunk | Error | null): Promise<void> {
    this.queue.push(item);
    this.wake?.();
    await settle();
  }

  async *batches(): AsyncGenerator<ArrowChunk> {
    this.signal.addEventListener("abort", () => this.wake?.());
    for (;;) {
      while (this.queue.length === 0 && !this.signal.aborted) {
        await new Promise<void>((resolve) => (this.wake = resolve));
      }
      if (this.signal.aborted) throw new DOMException("Stopped", "AbortError");
      const item = this.queue.shift()!;
      if (item === null) return;
      if (item instanceof Error) throw item;
      yield item;
    }
  }
}

const settle = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

/** A store on a fake server, which starts one query for each SQL text. */
function setup() {
  const queries = new Map<string, FakeQuery>();
  const client = {
    queryBatches: async (sql: string, signal: AbortSignal) => {
      const query = new FakeQuery(`id-${sql}`);
      query.signal = signal;
      queries.set(sql, query);
      return { queryId: query.queryId, batches: query.batches() };
    },
    queryMetrics: async () => ({ input_rows: 7, input_bytes: 70 }),
    explainQuery: async (sql: string) => ({ plan: sql }),
    explainAnalyzeQuery: async () => {
      throw new Error("bad plan");
    },
    queryRaw: async () => new Response("a,b"),
  };
  const panels = new QueryPanels(client as never);
  const start = async (id: string, sql: string, limit = 500) => {
    void panels.run(id, sql, limit);
    await settle();
    return queries.get(sql)!;
  };
  return { panels, start, queries };
}

describe("QueryPanels", () => {
  it("fills a tab while another tab starts and ends its own query", async () => {
    const { panels, start } = setup();
    const a = await start("a", "A");
    await a.send(batch(2));
    const b = await start("b", "B");
    await b.send(new Error("no table"));
    expect(panels.get("b")).toMatchObject({ busy: null, error: "no table", result: null });
    expect(panels.get("a")).toMatchObject({ busy: "run", error: null });
    expect(a.signal.aborted).toBe(false);

    await a.send(batch(3));
    await a.send(null);
    expect(panels.get("a").busy).toBeNull();
    expect(panels.get("a").result).toMatchObject({
      sql: "A",
      queryId: "id-A",
      truncated: false,
      read: { rows: 7, bytes: 70 },
    });
    expect(panels.get("a").result?.view.numRows).toBe(5);
  });

  it("stops the query at the row limit and keeps the live numbers", async () => {
    const { panels, start } = setup();
    const a = await start("a", "A", 4);
    panels.keepRead("a", { rows: 1, bytes: 2 });
    await a.send(batch(9));
    expect(a.signal.aborted).toBe(true);
    expect(panels.get("a").result).toMatchObject({ truncated: true, read: { rows: 1, bytes: 2 } });
    expect(panels.get("a").result?.view.numRows).toBe(4);
    expect(panels.get("a").error).toBeNull();
  });

  it("does not stop a result that has exactly the limit", async () => {
    const { panels, start } = setup();
    const a = await start("a", "A", 4);
    await a.send(batch(4));
    await a.send(null);
    expect(panels.get("a").result?.truncated).toBe(false);
  });

  it("keeps the rows of a query that the user stops", async () => {
    const { panels, start } = setup();
    const a = await start("a", "A");
    await a.send(batch(2));
    panels.cancel("a");
    await settle();
    expect(panels.get("a")).toMatchObject({ busy: null, error: null });
    expect(panels.get("a").result).toMatchObject({ cancelled: true });
    expect(panels.get("a").result?.view.numRows).toBe(2);
  });

  it("stops the old query of a tab, which then changes nothing", async () => {
    const { panels, start } = setup();
    const old = await start("a", "A");
    await panels.explain("a", "B", false);
    await settle();
    expect(old.signal.aborted).toBe(true);
    expect(panels.get("a")).toMatchObject({ busy: null, mode: "explain", plan: { plan: "B" }, error: null });
  });

  it("shows the error of a plan, and returns a download as a file", async () => {
    const { panels } = setup();
    await panels.explain("a", "A", true);
    expect(panels.get("a")).toMatchObject({ busy: null, analyzed: true, error: "bad plan" });
    const blob = await panels.download("a", "A", "csv");
    expect(await blob?.text()).toBe("a,b");
    expect(panels.get("a").error).toBeNull();
  });

  it("shows a statement without rows as an empty result", async () => {
    const { panels, start } = setup();
    const a = await start("a", "A");
    await a.send(null);
    expect(panels.get("a").result?.view.numRows).toBe(0);
  });

  it("stops and forgets a closed tab", async () => {
    const { panels, start } = setup();
    const a = await start("a", "A");
    await a.send(batch(2));
    panels.closeAll();
    await settle();
    expect(a.signal.aborted).toBe(true);
    expect(panels.get("a")).toBe(EMPTY_PANEL);
    expect(panels.snapshot().size).toBe(0);
  });

  it("tells the page about each change", async () => {
    const { panels } = setup();
    let changes = 0;
    const stop = panels.subscribe(() => changes++);
    await panels.explain("a", "A", false);
    expect(changes).toBe(3);
    stop();
    panels.setChart("a", null);
    expect(changes).toBe(3);
  });
});

describe("QueryPanels with a sort or filters", () => {
  const shape = { sort: { column: { name: "n", kind: "number" as const }, descending: true }, filters: [] };
  const text = shapeSql("A", shape, 501);

  async function shaped() {
    const { panels, start, queries } = setup();
    const first = await start("a", "A");
    await first.send(batch(3));
    await first.send(null);
    void panels.run("a", "A", 500, shape);
    await settle();
    return { panels, query: queries.get(text)! };
  }

  it("keeps the old rows until the new ones arrive", async () => {
    const { panels, query } = await shaped();
    expect(panels.get("a")).toMatchObject({ busy: "run", result: { view: { numRows: 3 } } });
    await query.send(batch(501));
    expect(panels.get("a").result).toMatchObject({ sql: "A", shape, truncated: true, view: { numRows: 500 } });
  });

  it("keeps the old rows after an error or a stop", async () => {
    const failed = await shaped();
    await failed.query.send(new Error("bad cast"));
    expect(failed.panels.get("a")).toMatchObject({ busy: null, error: null, shapeError: "bad cast", result: { view: { numRows: 3 } } });
    const stopped = await shaped();
    stopped.panels.cancel("a");
    await settle();
    const { busy, result } = stopped.panels.get("a");
    expect([busy, result?.shape, result?.cancelled, result?.view.numRows]).toEqual([null, undefined, undefined, 3]);
  });
});
