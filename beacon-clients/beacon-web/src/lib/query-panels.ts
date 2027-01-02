/**
 * The results of the open query tabs.
 *
 * The panels live outside the editor page, so a query continues and its rows stay
 * when the user opens another tab or another page. Each tab does one action at a
 * time: a new action stops the one before it. Tabs do not wait for each other.
 */

import type { BeaconClient } from "@maris-development/beacon-client";

import { appendChunk, EMPTY_RESULT, type ArrowResult } from "@/lib/arrow-result";
import { errorMessage } from "@/lib/errors";
import { learnNames } from "@/lib/name-use";
import type { QueryRead } from "@/lib/query-progress";
import type { ChartConfig } from "@/lib/result-chart";
import { shapeSql, type ResultShape } from "@/lib/result-shape";

export type Action = "run" | "explain" | "analyze" | "download";

export interface RunResult {
  /** The query of these rows. The editor can hold a newer text. */
  sql: string;
  /** The sort and the filters that the server did on these rows. */
  shape?: ResultShape;
  /** The query stops after this number of rows. */
  rowLimit: number;
  /** The rows that have streamed in so far, kept in Arrow's columnar form. */
  view: ArrowResult;
  queryId: string | null;
  elapsedMs: number;
  /** What the scans read, when the server reported it. */
  read?: QueryRead;
  /** True when the row limit was hit and the query was stopped early. */
  truncated: boolean;
  /** True when the user cancelled the query mid-stream. */
  cancelled?: boolean;
}

export interface QueryPanel {
  busy: Action | null;
  /** The SQL and the start of the last action, for the live numbers. */
  live: { sql: string; started: number; shape?: ResultShape } | null;
  mode: "results" | "explain";
  result: RunResult | null;
  plan: unknown;
  analyzed: boolean;
  error: string | null;
  /** Why the last sort or filter failed. The rows before it stay. */
  shapeError: string | null;
  /** The chart of the user, for results with the columns of `key`. */
  chart: { key: string; config: ChartConfig } | null;
}

export const EMPTY_PANEL: QueryPanel = {
  busy: null,
  live: null,
  mode: "results",
  result: null,
  plan: null,
  analyzed: false,
  error: null,
  shapeError: null,
  chart: null,
};

type PanelClient = Pick<
  BeaconClient,
  "queryBatches" | "queryMetrics" | "explainQuery" | "explainAnalyzeQuery" | "queryRaw"
>;

export class QueryPanels {
  private panels: ReadonlyMap<string, QueryPanel> = new Map();
  private readonly running = new Map<string, AbortController>();
  private readonly reads = new Map<string, QueryRead>();
  private readonly listeners = new Set<() => void>();

  constructor(private readonly client: PanelClient) {}

  readonly subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  };

  /** All panels by tab id. Each change gives a new map. */
  readonly snapshot = (): ReadonlyMap<string, QueryPanel> => this.panels;

  get(id: string): QueryPanel {
    return this.panels.get(id) ?? EMPTY_PANEL;
  }

  /**
   * Runs `sql` and keeps the first `rowLimit` rows, which show while they arrive.
   * With a `shape`, the server sorts and filters all rows of `sql` first, and the
   * rows of before stay until the new ones arrive.
   */
  async run(id: string, sql: string, rowLimit: number, shape?: ResultShape): Promise<void> {
    // One row more than the limit shows that there are more.
    const text = shape ? shapeSql(sql, shape, rowLimit + 1) : sql;
    const patch = shape ? {} : { result: null };
    const controller = this.begin(id, "run", text, { mode: "results", ...patch }, shape);
    const started = performance.now();
    let result: RunResult | null = null;
    const show = (next: RunResult) => {
      result = next;
      this.update(id, { result });
    };
    try {
      const { queryId, batches } = await this.client.queryBatches(text, controller.signal);
      let view = EMPTY_RESULT;
      let truncated = false;
      const current = (): RunResult => ({
        sql,
        shape,
        rowLimit,
        view,
        queryId,
        elapsedMs: performance.now() - started,
        truncated,
      });
      for await (const batch of batches) {
        if (!this.owns(id, controller)) return;
        truncated = batch.numRows > rowLimit - view.numRows;
        view = appendChunk(view, batch, rowLimit);
        show(current());
        if (truncated) {
          controller.abort();
          break;
        }
      }
      if (!this.owns(id, controller)) return;
      // A statement such as DDL gives no batch, and shows as a result without rows.
      const done: RunResult = result ?? current();
      if (!shape) learnNames(sql);
      // The server stores no numbers for a query that stopped early.
      show(truncated ? { ...done, read: this.reads.get(id) } : done);
      if (!truncated && queryId) void this.loadRead(id, queryId);
    } catch (error) {
      if (!this.owns(id, controller)) return;
      const partial = result as RunResult | null;
      if (!controller.signal.aborted) {
        const message = errorMessage(error);
        this.update(id, shape ? { shapeError: message } : { result: null, error: message });
      } else if (partial && !partial.truncated) {
        show({ ...partial, cancelled: true, read: this.reads.get(id) });
      }
    } finally {
      this.end(id, controller);
    }
  }

  /** Shows the plan of `sql`. With `analyze`, the server also runs the query. */
  async explain(id: string, sql: string, analyze: boolean): Promise<void> {
    const controller = this.begin(id, analyze ? "analyze" : "explain", sql, {
      mode: "explain",
      analyzed: analyze,
      plan: null,
    });
    try {
      const plan = analyze
        ? await this.client.explainAnalyzeQuery(sql, controller.signal)
        : await this.client.explainQuery(sql, controller.signal);
      if (this.owns(id, controller)) this.update(id, { plan });
    } catch (error) {
      this.fail(id, controller, error);
    } finally {
      this.end(id, controller);
    }
  }

  /** The result of `sql` as a file, or null when it failed or stopped. */
  async download(
    id: string,
    sql: string,
    format: Parameters<PanelClient["queryRaw"]>[1],
  ): Promise<Blob | null> {
    const controller = this.begin(id, "download", sql, {});
    try {
      const response = await this.client.queryRaw(sql, format, controller.signal);
      const blob = await response.blob();
      return this.owns(id, controller) ? blob : null;
    } catch (error) {
      this.fail(id, controller, error);
      return null;
    } finally {
      this.end(id, controller);
    }
  }

  /** Stops the action of a tab. The rows so far stay. */
  cancel(id: string): void {
    this.running.get(id)?.abort();
  }

  /** Stops the action of a closed tab and forgets its results. */
  close(id: string): void {
    this.cancel(id);
    this.running.delete(id);
    this.reads.delete(id);
    const panels = new Map(this.panels);
    panels.delete(id);
    this.publish(panels);
  }

  closeAll(): void {
    for (const id of [...this.panels.keys()]) this.close(id);
  }

  setChart(id: string, chart: QueryPanel["chart"]): void {
    this.update(id, { chart });
  }

  /** Keeps the last live numbers, for a query that stops early. */
  keepRead(id: string, read: QueryRead): void {
    if (this.running.has(id)) this.reads.set(id, read);
  }

  private begin(
    id: string,
    action: Action,
    sql: string,
    patch: Partial<QueryPanel>,
    shape?: ResultShape,
  ): AbortController {
    this.cancel(id);
    const controller = new AbortController();
    this.running.set(id, controller);
    this.reads.delete(id);
    const live = { sql, started: performance.now(), shape };
    this.update(id, { busy: action, live, error: null, shapeError: null, ...patch });
    return controller;
  }

  /** False when a newer action took the tab, or when the tab closed. */
  private owns(id: string, controller: AbortController): boolean {
    return this.running.get(id) === controller;
  }

  private end(id: string, controller: AbortController): void {
    if (!this.owns(id, controller)) return;
    this.running.delete(id);
    this.update(id, { busy: null });
  }

  /** Shows an error, unless the user stopped the action. */
  private fail(id: string, controller: AbortController, error: unknown): void {
    if (this.owns(id, controller) && !controller.signal.aborted) {
      this.update(id, { error: errorMessage(error) });
    }
  }

  /** Adds the final read numbers to the result of `queryId`. */
  private async loadRead(id: string, queryId: string): Promise<void> {
    try {
      const metrics = await this.client.queryMetrics(queryId);
      const { result } = this.get(id);
      if (result?.queryId !== queryId) return;
      const read = { rows: metrics.input_rows, bytes: metrics.input_bytes };
      this.update(id, { result: { ...result, read } });
    } catch {
      // The result is complete without these numbers.
    }
  }

  private update(id: string, patch: Partial<QueryPanel>): void {
    this.publish(new Map(this.panels).set(id, { ...this.get(id), ...patch }));
  }

  private publish(panels: ReadonlyMap<string, QueryPanel>): void {
    this.panels = panels;
    for (const listener of this.listeners) listener();
  }
}
