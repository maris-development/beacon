import * as React from "react";
import { useLocation, useNavigate } from "react-router-dom";
import {
  AlertCircle,
  AlignLeft,
  Bookmark,
  Copy,
  Download,
  FolderOpen,
  Gauge,
  Loader2,
  Network,
  Play,
  Square,
  Trash2,
} from "lucide-react";

import { firstRows, type ArrowResult } from "@/lib/arrow-result";
import { useBeacon } from "@/lib/beacon-context";
import { EMPTY_PANEL, type Action, type RunResult } from "@/lib/query-panels";
import { useQueryPanels } from "@/lib/query-panels-context";
import { lineAndColumn, locateSqlError, type SqlErrorMark } from "@/lib/sql-error";
import { findStatement, findTarget, type SqlTarget } from "@/lib/sql-statements";
import { errorMessage } from "@/lib/errors";
import { copyText } from "@/lib/clipboard";
import { cn } from "@/lib/utils";
import { formatBytes, formatRows } from "@/lib/format";
import { readSummary, type QueryRead } from "@/lib/query-progress";
import { columnsKey } from "@/lib/result-chart";
import { toTsv, type GridSort } from "@/lib/result-grid";
import { canShape, NO_SHAPE, shapeColumns, shapeSql, type ResultShape } from "@/lib/result-shape";
import { formatDuration } from "@/lib/running-queries";
import {
  deleteSavedQuery,
  listSavedQueries,
  saveQuery,
  type SavedQuery,
} from "@/lib/saved-queries";
import { DataPanel } from "@/components/data-panel";
import {
  disposeEditorModel,
  SqlEditor,
  type SqlEditorHandle,
} from "@/components/sql-editor-lazy";
import { QueryTabs } from "@/components/query-tabs";
import { useQueryTabs } from "@/lib/query-tabs";
import { ResultChart } from "@/components/result-chart";
import { ResultFilters, type FilterDraft } from "@/components/result-filters";
import { ResultsGrid } from "@/components/results-grid";
import { LiveQueryStats } from "@/components/live-query-stats";
import { PlanView } from "@/components/plan-view";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Segmented } from "@/components/ui/segmented";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

interface DownloadFormat {
  format: "csv" | "parquet" | "arrow" | "netcdf";
  label: string;
  ext: string;
}

/** Output formats offered in the Download menu (see SDK `OutputFormat`). */
const DOWNLOAD_FORMATS: DownloadFormat[] = [
  { format: "csv", label: "CSV", ext: "csv" },
  { format: "parquet", label: "Parquet", ext: "parquet" },
  { format: "arrow", label: "Arrow IPC", ext: "arrow" },
  { format: "netcdf", label: "NetCDF", ext: "nc" },
];

/**
 * How many rows to render for a result preview. Once this many have streamed in
 * the query is aborted, so a `SELECT *` over a huge table fills the grid quickly
 * instead of downloading (and buffering) the entire result.
 */
const PREVIEW_ROW_LIMIT = 500;

/** The rows that a chart can load. The grid shows the first {@link PREVIEW_ROW_LIMIT}. */
const CHART_ROW_LIMIT = 10_000;

type ResultView = "table" | "chart";

const RESULT_VIEWS: readonly { value: ResultView; label: string }[] = [
  { value: "table", label: "Table" },
  { value: "chart", label: "Chart" },
];

const RESULT_VIEW_KEY = "beacon-web.result-view";

/** Tooltip note on the buttons that cancel whatever else is running. */
const SUPERSEDES_TITLE = "Cancels the query that is still running, if any.";

/** What the results header says while each action is in flight. */
const BUSY_LABEL: Record<Action, string> = {
  run: "Running…",
  explain: "Explaining…",
  analyze: "Analyzing…",
  download: "Preparing download…",
};

const NO_MARKS: readonly SqlErrorMark[] = [];

export function WorkbenchPage() {
  const location = useLocation();
  const navigate = useNavigate();
  const editorRef = React.useRef<SqlEditorHandle>(null);
  // Open queries, one per tab, kept in local storage so they survive leaving the
  // page (and the browser).
  const queryTabs = useQueryTabs();
  const { active, activeId, setSql: setTabSql, open: openTab, close: closeTab } = queryTabs;
  const sql = active.sql;
  const setSql = React.useCallback(
    (next: string) => setTabSql(activeId, next),
    [setTabSql, activeId],
  );

  const [panels, allPanels] = useQueryPanels();
  const { busy, live, mode, result, plan, analyzed, error, shapeError, chart } =
    allPanels.get(activeId) ?? EMPTY_PANEL;
  const busyTabs = React.useMemo(
    () => new Set([...allPanels].filter(([, panel]) => panel.busy).map(([id]) => id)),
    [allPanels],
  );
  const keepRead = React.useCallback(
    (read: QueryRead) => panels.keepRead(activeId, read),
    [panels, activeId],
  );
  const [resultView, setResultView] = React.useState<ResultView>(() =>
    localStorage.getItem(RESULT_VIEW_KEY) === "chart" ? "chart" : "table",
  );
  const resultKey = React.useMemo(() => (result ? columnsKey(result.view) : ""), [result]);
  const gridRows = React.useMemo(
    () => result && firstRows(result.view, PREVIEW_ROW_LIMIT),
    [result],
  );

  // The marks belong to the statement that failed, so an edit of it removes them.
  const failedSql = error ? live?.sql : undefined;
  const errorMarks = React.useMemo(() => {
    if (!error || failedSql === undefined) return NO_MARKS;
    const at = findStatement(sql, failedSql);
    if (at < 0) return NO_MARKS;
    return locateSqlError(failedSql, error).map(({ start, end }) => ({
      start: start + at,
      end: end + at,
    }));
  }, [error, failedSql, sql]);
  const errorPlace = errorMarks.length > 0 ? lineAndColumn(sql, errorMarks[0].start) : null;

  const running = busy === "run";

  // A sort in the browser belongs to one result, and only to one with all rows.
  const [localSort, setLocalSort] = React.useState<{ of: string | null; sort: GridSort | null } | null>(null);
  const [draft, setDraft] = React.useState<{ tab: string; filter: FilterDraft } | null>(null);
  const shapeable = React.useMemo(() => result !== null && canShape(result.sql), [result?.sql]);
  const columns = React.useMemo(() => (result ? shapeColumns(result.view.columns) : []), [resultKey]);
  const complete = result !== null && !running && !result.truncated && !result.cancelled;
  // While a new shape runs, the headers and the filters already show it.
  const shape = (running ? live?.shape : undefined) ?? result?.shape ?? NO_SHAPE;
  const sortHere = result !== null && localSort !== null && localSort.of === result.queryId;
  const gridSort = sortHere ? localSort.sort : gridSortOf(shape);
  const filtered = new Set(
    columns.flatMap((column, i) => (shape.filters.some((f) => f.column.name === column.name) ? [i] : [])),
  );
  const filterDraft = draft?.tab === activeId ? draft.filter : null;
  const setFilterDraft = (filter: FilterDraft | null) => setDraft(filter && { tab: activeId, filter });

  function gridSortOf({ sort }: ResultShape): GridSort | null {
    const column = columns.findIndex(({ name }) => name === sort?.column.name);
    return sort && column >= 0 ? { column, descending: sort.descending } : null;
  }

  /** The sort and the filters that the user sees now. */
  function shownShape(): ResultShape {
    // A result without rows has no columns, so its sort comes from the shape.
    if (!sortHere) return shape;
    const sort = gridSort && { column: columns[gridSort.column]!, descending: gridSort.descending };
    return { ...shape, sort };
  }

  function applyShape(next: ResultShape) {
    if (!result) return;
    setLocalSort(null);
    const plain = next.sort === null && next.filters.length === 0;
    void panels.run(activeId, result.sql, result.rowLimit, plain ? undefined : next);
  }

  /** Sorts here when all rows are here, because that needs no query. */
  function changeSort(next: GridSort | null) {
    if (!result) return;
    const needsServer = !complete || (next === null && shape.sort !== null);
    if (shapeable && needsServer) {
      const sort = next && { column: columns[next.column]!, descending: next.descending };
      applyShape({ ...shape, sort });
    } else {
      setLocalSort({ of: result.queryId, sort: next });
    }
  }
  const explaining = busy === "explain";
  const analyzing = busy === "analyze";
  const downloading = busy === "download";

  // Another page (e.g. Datasets → "Query") can open the editor pre-filled by
  // navigating to `/query` with `{ state: { sql } }`. It lands in a tab of its
  // own rather than overwriting whatever was being written.
  const handedOver = (location.state as { sql?: string } | null)?.sql;
  const handedOverRef = React.useRef<string | null>(null);
  React.useEffect(() => {
    if (!handedOver) {
      handedOverRef.current = null;
      return;
    }
    if (handedOverRef.current === handedOver) return;
    handedOverRef.current = handedOver;
    openTab(handedOver);
    // Without the state, a return to this page does not open the query again.
    navigate(location.pathname, { replace: true, state: null });
  }, [handedOver, openTab, navigate, location.pathname]);

  const [saveOpen, setSaveOpen] = React.useState(false);
  const [savedOpen, setSavedOpen] = React.useState(false);
  const [metricsId, setMetricsId] = React.useState<string | null>(null);

  const [targetLabel, setTargetLabel] = React.useState<string | null>(null);
  const showTarget = React.useCallback(
    (target: SqlTarget | null) => setTargetLabel(labelOf(target)),
    [],
  );

  /** Starts an action with the selection or the statement at the cursor, if there is one. */
  function start(action: (text: string) => void) {
    // Before the editor has mounted there is no cursor.
    const target = editorRef.current?.target() ?? findTarget(sql, { start: 0, end: 0 });
    if (target) action(sql.slice(target.start, target.end));
  }
  const run = () => start((text) => void panels.run(activeId, text, PREVIEW_ROW_LIMIT));
  const explain = () => start((text) => void panels.explain(activeId, text, false));
  const analyze = () => start((text) => void panels.explain(activeId, text, true));
  const cancel = () => panels.cancel(activeId);

  function changeResultView(next: ResultView) {
    setResultView(next);
    localStorage.setItem(RESULT_VIEW_KEY, next);
  }

  function download(format: DownloadFormat["format"], ext: string) {
    start(async (text) => {
      const blob = await panels.download(activeId, text, format);
      if (!blob) return;
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = `beacon-result.${ext}`;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
    });
  }

  /** Closing a tab drops its editor model too, undo history and all. */
  const closeWithModel = React.useCallback(
    (id: string) => {
      panels.close(id);
      closeTab(id);
      void disposeEditorModel(id);
    },
    [closeTab, panels],
  );

  /** Shows `text` in a tab of its own, or in the tab that already has it. */
  function showInTab(text: string, title: string): string {
    const shown = queryTabs.tabs.find((tab) => tab.sql === text);
    if (!shown) return openTab(text, title);
    queryTabs.select(shown.id);
    return shown.id;
  }

  function previewTable(text: string, title: string) {
    void panels.run(showInTab(text, title), text, PREVIEW_ROW_LIMIT);
  }

  function insert(textToInsert: string) {
    if (editorRef.current) {
      editorRef.current.insert(textToInsert);
    } else {
      // Before the editor has mounted there is no cursor to insert at.
      setSql(sql ? `${sql} ${textToInsert}` : textToInsert);
    }
  }

  return (
    <div className="flex h-full min-h-0">
      <div className="w-64 shrink-0">
        <DataPanel onInsert={insert} onOpen={showInTab} onPreview={previewTable} />
      </div>

      <div className="flex min-h-0 min-w-0 flex-1 flex-col">
        <QueryTabs {...queryTabs} close={closeWithModel} busy={busyTabs} />

        {/* Toolbar */}
        <div className="flex flex-wrap items-center gap-2 border-b bg-card px-4 py-2">
          {running ? (
            <Button onClick={cancel} variant="destructive" size="sm" className="gap-1.5">
              <Square className="h-4 w-4" />
              Stop
            </Button>
          ) : (
            <Button onClick={run} size="sm" className="gap-1.5" title={SUPERSEDES_TITLE}>
              <Play className="h-4 w-4" />
              Run
            </Button>
          )}
          <Button
            onClick={explain}
            disabled={explaining}
            variant="outline"
            size="sm"
            className="gap-1.5"
            title={SUPERSEDES_TITLE}
          >
            {explaining ? (
              <Loader2 className="h-4 w-4 animate-spin" />
            ) : (
              <Network className="h-4 w-4" />
            )}
            Explain
          </Button>
          {analyzing ? (
            <Button
              onClick={cancel}
              variant="destructive"
              size="sm"
              className="gap-1.5"
              title="Stop the running EXPLAIN ANALYZE"
            >
              <Square className="h-4 w-4" />
              Stop
            </Button>
          ) : (
            <Button
              onClick={analyze}
              variant="outline"
              size="sm"
              className="gap-1.5"
              title={`Run the query and show its plan with execution metrics. ${SUPERSEDES_TITLE}`}
            >
              <Gauge className="h-4 w-4" />
              Analyze
            </Button>
          )}
          <span
            className={cn(
              "whitespace-nowrap text-xs text-muted-foreground",
              targetLabel === null && "hidden xl:inline",
            )}
            title="Run, Explain, Analyze and Download use this part of the text"
          >
            {targetLabel ?? "⌘/Ctrl + Enter"}
          </span>

          <div className="ml-auto flex items-center gap-2">
            <Button
              variant="ghost"
              size="sm"
              onClick={() => editorRef.current?.format()}
              aria-label="Format"
              title="Format the SQL (Shift + Alt + F)"
              className="gap-1.5"
            >
              <AlignLeft className="h-4 w-4" />
              <span className="hidden xl:inline">Format</span>
            </Button>
            <Button
              variant="ghost"
              size="sm"
              onClick={() => setSaveOpen(true)}
              aria-label="Save"
              title="Save this query"
              className="gap-1.5"
            >
              <Bookmark className="h-4 w-4" />
              <span className="hidden xl:inline">Save</span>
            </Button>
            <Button
              variant="ghost"
              size="sm"
              onClick={() => setSavedOpen(true)}
              aria-label="Saved"
              title="Open a saved query"
              className="gap-1.5"
            >
              <FolderOpen className="h-4 w-4" />
              <span className="hidden xl:inline">Saved</span>
            </Button>
            <DropdownMenu>
              <DropdownMenuTrigger asChild>
                <Button variant="outline" size="sm" disabled={downloading} className="gap-1.5">
                  {downloading ? (
                    <Loader2 className="h-4 w-4 animate-spin" />
                  ) : (
                    <Download className="h-4 w-4" />
                  )}
                  Download
                </Button>
              </DropdownMenuTrigger>
              <DropdownMenuContent align="end">
                {DOWNLOAD_FORMATS.map((f) => (
                  <DropdownMenuItem key={f.format} onClick={() => download(f.format, f.ext)}>
                    {f.label} (.{f.ext})
                  </DropdownMenuItem>
                ))}
              </DropdownMenuContent>
            </DropdownMenu>
          </div>
        </div>

        {/* Editor */}
        <div className="h-[38%] min-h-[120px] border-b">
          <SqlEditor
            ref={editorRef}
            modelKey={activeId}
            value={sql}
            onChange={setSql}
            onRun={run}
            onTargetChange={showTarget}
            errorMarks={errorMarks}
            errorText={error ?? undefined}
          />
        </div>

        {/* Results / plan header */}
        <div className="flex min-h-9 flex-wrap items-center gap-x-3 gap-y-1 border-b px-4 py-1.5 text-xs">
          <span className="font-semibold">{mode === "explain" ? "Query plan" : "Results"}</span>
          {mode === "results" && result && (
            <Segmented
              label="Result view"
              value={resultView}
              options={RESULT_VIEWS}
              onChange={changeResultView}
            />
          )}
          {/* One indicator for the one action in flight. It names that action, so
              a slow query says which of them the server is still working on. */}
          {busy && (
            <span className="flex items-center gap-1.5 text-muted-foreground">
              <Loader2 className="h-3 w-3 animate-spin" />
              {BUSY_LABEL[busy]}
            </span>
          )}
          {busy && live && (
            <LiveQueryStats
              key={live.started}
              sql={live.sql}
              started={live.started}
              onRead={keepRead}
            />
          )}
          {mode === "results" && result && (
            <>
              <span className="text-muted-foreground">
                {rowsLabel(result, resultView, shapeable)}
                {result.cancelled && " (cancelled)"}
              </span>
              {!running &&
                resultView === "chart" &&
                result.truncated &&
                result.rowLimit < CHART_ROW_LIMIT && (
                  <Button
                    variant="outline"
                    size="sm"
                    className="h-6"
                    title="Runs the query again"
                    onClick={() => void panels.run(activeId, result.sql, CHART_ROW_LIMIT, result.shape)}
                  >
                    Load up to {CHART_ROW_LIMIT.toLocaleString("en-US")}
                  </Button>
                )}
              {!running && (
                <span className="whitespace-nowrap tabular-nums text-muted-foreground">
                  <span className="text-foreground">{formatDuration(result.elapsedMs)}</span>
                  {result.read && readSummary(result.read, result.elapsedMs) && (
                    <> · {readSummary(result.read, result.elapsedMs)}</>
                  )}
                </span>
              )}
              {!running && resultView === "table" && gridRows && gridRows.numRows > 0 && (
                <CopyRowsButton result={gridRows} sort={sortHere ? gridSort : null} />
              )}
              {result.queryId && (
                <button
                  type="button"
                  onClick={() => setMetricsId(result.queryId)}
                  title="View execution metrics"
                  className="flex items-center gap-1 font-mono text-[11px] text-muted-foreground hover:text-foreground"
                >
                  <Gauge className="h-3.5 w-3.5" />
                  {result.queryId}
                </button>
              )}
            </>
          )}
          {mode === "explain" && plan != null && (
            <span className="text-muted-foreground">
              {analyzed ? "physical plan · execution metrics" : "logical plan"}
            </span>
          )}
        </div>

        {mode === "results" && result && !error && (shape.filters.length > 0 || filterDraft || shapeError) && (
          <ResultFilters
            filters={shape.filters}
            draft={filterDraft}
            onDraftChange={setFilterDraft}
            onChange={(filters) => applyShape({ ...shownShape(), filters })}
            onOpenQuery={() => showInTab(shapeSql(result.sql, shownShape()), "Filtered")}
            error={shapeError}
          />
        )}

        {/* Body */}
        <div className="min-h-0 flex-1 overflow-auto bg-card">
          {error ? (
            <div className="m-4 flex items-start gap-2 rounded-md border border-destructive/30 bg-destructive/10 p-3 text-sm text-destructive">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <div className="min-w-0 space-y-1.5">
                <pre className="overflow-auto whitespace-pre-wrap break-words font-mono text-xs">
                  {error}
                </pre>
                {errorPlace && (
                  <button
                    type="button"
                    onClick={() => editorRef.current?.select(errorMarks[0])}
                    className="rounded text-xs font-medium underline underline-offset-2 outline-none focus-visible:ring-2 focus-visible:ring-ring"
                  >
                    Go to line {errorPlace.line}, column {errorPlace.column}
                  </button>
                )}
              </div>
            </div>
          ) : mode === "explain" ? (
            plan != null ? (
              <PlanView plan={plan} analyzed={analyzed} />
            ) : explaining || analyzing ? (
              <Empty>
                <Loader2 className="mr-2 inline h-4 w-4 animate-spin" />
                {analyzing ? "Analyzing…" : "Explaining…"}
              </Empty>
            ) : (
              <Empty>Run Explain to see the query plan.</Empty>
            )
          ) : result && resultView === "chart" ? (
            <ResultChart
              result={result.view}
              config={chart?.key === resultKey ? chart.config : null}
              onConfigChange={(config) => panels.setChart(activeId, { key: resultKey, config })}
            />
          ) : result && gridRows ? (
            <div className={cn(running && live?.shape !== result.shape && "opacity-60")}>
              <ResultsGrid
                key={activeId}
                result={gridRows}
                sort={gridSort}
                sortHere={sortHere}
                onSortChange={changeSort}
                sortHint={sortHint(complete, shapeable)}
                onFilter={shapeable ? (c) => setFilterDraft({ index: null, column: columns[c]! }) : undefined}
                filtered={filtered}
                emptyText={shape.filters.length > 0 ? "No rows match the filters." : undefined}
              />
            </div>
          ) : running ? (
            <Empty>
              <Loader2 className="mr-2 inline h-4 w-4 animate-spin" />
              Running…
            </Empty>
          ) : (
            <Empty>Run a query to see results.</Empty>
          )}
        </div>
      </div>

      <QueryMetricsDialog queryId={metricsId} onClose={() => setMetricsId(null)} />
      <SaveQueryDialog open={saveOpen} onOpenChange={setSaveOpen} sql={sql} />
      <SavedQueriesDialog
        open={savedOpen}
        onOpenChange={setSavedOpen}
        onLoad={(q) => {
          setSql(q.sql);
          setSavedOpen(false);
        }}
      />
    </div>
  );
}

/** Names the part that runs, when it is not all of the text. */
function labelOf(target: SqlTarget | null): string | null {
  if (!target) return null;
  if (target.statement === null) return "Selection";
  return target.count > 1 ? `Statement ${target.statement} of ${target.count}` : null;
}

/** How many rows the panel shows, and what it leaves out. */
function rowsLabel(
  { view, rowLimit, truncated, shape }: RunResult,
  shown: ResultView,
  shapeable: boolean,
): string {
  if (shown === "table" && view.numRows > PREVIEW_ROW_LIMIT) {
    return `First ${PREVIEW_ROW_LIMIT} rows. The chart has ${formatRows(view.numRows)}.`;
  }
  if (!truncated) return formatRows(view.numRows);
  const first = `First ${rowLimit.toLocaleString("en-US")} rows.`;
  return shown === "chart"
    ? `${first} The chart leaves out the rest.`
    : shape?.sort
      ? `First ${rowLimit.toLocaleString("en-US")} rows of the sorted result.`
      : shapeable
        ? first
        : `${first} The query stopped, and a sort uses these rows only.`;
}

/** What a click on a header does. */
function sortHint(complete: boolean, shapeable: boolean): string {
  if (complete) return "Click to sort";
  return shapeable ? "Click to sort all rows. This runs the query again." : "Click to sort the loaded rows";
}

/** Copies the loaded rows as tab-separated text. */
function CopyRowsButton({ result, sort }: { result: ArrowResult; sort: GridSort | null }) {
  const [label, setLabel] = React.useState("Copy rows");
  React.useEffect(() => {
    if (label === "Copy rows") return;
    const timer = setTimeout(() => setLabel("Copy rows"), 1200);
    return () => clearTimeout(timer);
  }, [label]);
  return (
    <button
      type="button"
      onClick={async () => setLabel((await copyText(toTsv(result, sort))) ? "Copied" : "Copy failed")}
      title="Copy the loaded rows for a spreadsheet"
      className="ml-auto flex items-center gap-1 text-muted-foreground hover:text-foreground"
    >
      <Copy className="h-3.5 w-3.5" />
      {label}
    </button>
  );
}

function Empty({ children }: { children: React.ReactNode }) {
  return (
    <div className="flex h-full items-center justify-center text-sm text-muted-foreground">
      {children}
    </div>
  );
}

interface QueryMetrics {
  input_rows?: number;
  input_bytes?: number;
  result_num_rows?: number;
  result_size_in_bytes?: number;
  [key: string]: unknown;
}

/** Fetches and shows `/api/query/metrics/{id}` for a completed query. */
function QueryMetricsDialog({
  queryId,
  onClose,
}: {
  queryId: string | null;
  onClose: () => void;
}) {
  const beacon = useBeacon();
  const [data, setData] = React.useState<QueryMetrics | null>(null);
  const [error, setError] = React.useState<string | null>(null);
  const [loading, setLoading] = React.useState(false);

  React.useEffect(() => {
    if (!queryId) return;
    setData(null);
    setError(null);
    setLoading(true);
    let cancelled = false;
    beacon
      .queryMetrics(queryId)
      .then((m) => !cancelled && setData(m as QueryMetrics))
      .catch((e) => !cancelled && setError(errorMessage(e)))
      .finally(() => !cancelled && setLoading(false));
    return () => {
      cancelled = true;
    };
  }, [queryId, beacon]);

  // Known scalar fields surfaced as tiles; anything else is shown as raw JSON.
  const known = ["input_rows", "input_bytes", "result_num_rows", "result_size_in_bytes"];
  const extras = data
    ? Object.fromEntries(Object.entries(data).filter(([k]) => !known.includes(k)))
    : {};

  return (
    <Dialog open={queryId != null} onOpenChange={(o) => !o && onClose()}>
      <DialogContent className="max-w-lg">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <Gauge className="h-4 w-4" /> Query metrics
          </DialogTitle>
          <DialogDescription className="font-mono text-[11px]">{queryId}</DialogDescription>
        </DialogHeader>

        {loading && (
          <div className="flex items-center gap-2 py-4 text-sm text-muted-foreground">
            <Loader2 className="h-4 w-4 animate-spin" /> Loading metrics…
          </div>
        )}
        {error && <p className="text-sm text-destructive">{error}</p>}
        {data && (
          <div className="space-y-3">
            <div className="grid grid-cols-2 gap-3">
              <MetricTile label="Input rows" value={(data.input_rows ?? 0).toLocaleString()} />
              <MetricTile label="Input bytes" value={formatBytes(data.input_bytes ?? 0)} />
              <MetricTile label="Result rows" value={(data.result_num_rows ?? 0).toLocaleString()} />
              <MetricTile label="Result size" value={formatBytes(data.result_size_in_bytes ?? 0)} />
            </div>
            {Object.keys(extras).length > 0 && (
              <pre className="max-h-48 overflow-auto rounded-md bg-secondary/50 p-3 font-mono text-xs">
                {JSON.stringify(extras, null, 2)}
              </pre>
            )}
          </div>
        )}
      </DialogContent>
    </Dialog>
  );
}

function MetricTile({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-md border bg-card p-3">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="mt-0.5 text-lg font-semibold tabular-nums">{value}</div>
    </div>
  );
}

function SaveQueryDialog({
  open,
  onOpenChange,
  sql,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  sql: string;
}) {
  const [name, setName] = React.useState("");

  React.useEffect(() => {
    if (open) setName("");
  }, [open]);

  function submit() {
    const trimmed = name.trim();
    if (!trimmed) return;
    saveQuery(trimmed, sql);
    onOpenChange(false);
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-w-md">
        <DialogHeader>
          <DialogTitle>Save query</DialogTitle>
          <DialogDescription>
            Saved queries are stored in this browser. Reusing a name overwrites it.
          </DialogDescription>
        </DialogHeader>
        <div className="space-y-1.5">
          <Input
            autoFocus
            value={name}
            onChange={(e) => setName(e.target.value)}
            onKeyDown={(e) => e.key === "Enter" && submit()}
            placeholder="Query name"
          />
        </div>
        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button onClick={submit} disabled={!name.trim()}>
            <Bookmark className="h-4 w-4" /> Save
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

function SavedQueriesDialog({
  open,
  onOpenChange,
  onLoad,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  onLoad: (q: SavedQuery) => void;
}) {
  const [queries, setQueries] = React.useState<SavedQuery[]>([]);

  React.useEffect(() => {
    if (open) setQueries(listSavedQueries());
  }, [open]);

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent className="max-h-[80vh] max-w-2xl overflow-y-auto">
        <DialogHeader>
          <DialogTitle>Saved queries</DialogTitle>
          <DialogDescription>Load a saved query into the editor.</DialogDescription>
        </DialogHeader>
        {queries.length === 0 ? (
          <p className="py-6 text-center text-sm text-muted-foreground">
            No saved queries yet. Use <span className="font-medium">Save</span> to add one.
          </p>
        ) : (
          <div className="space-y-2">
            {queries.map((q) => (
              <div
                key={q.id}
                className="flex items-start gap-3 rounded-md border p-2.5 hover:bg-secondary/40"
              >
                <button
                  type="button"
                  onClick={() => onLoad(q)}
                  className="min-w-0 flex-1 text-left"
                >
                  <div className="text-sm font-medium">{q.name}</div>
                  <div className="truncate font-mono text-xs text-muted-foreground">{q.sql}</div>
                </button>
                <Button variant="outline" size="sm" onClick={() => onLoad(q)}>
                  Load
                </Button>
                <Button
                  variant="ghost"
                  size="icon"
                  className="h-8 w-8 text-destructive hover:bg-destructive/10 hover:text-destructive"
                  onClick={() => setQueries(deleteSavedQuery(q.id))}
                  aria-label={`Delete ${q.name}`}
                >
                  <Trash2 className="h-4 w-4" />
                </Button>
              </div>
            ))}
          </div>
        )}
      </DialogContent>
    </Dialog>
  );
}
