import * as React from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { ArrowDown, ArrowUp, Loader2, RefreshCw, Search, SquareArrowOutUpRight } from "lucide-react";
import { useNavigate } from "react-router-dom";

import { cn } from "@/lib/utils";
import { useBeacon } from "@/lib/beacon-context";
import { errorMessage } from "@/lib/errors";
import { formatBytes, formatRows } from "@/lib/format";
import {
  historySql,
  sqlText,
  toHistoryEntry,
  toPlan,
  type HistoryEntry,
  type HistorySort,
} from "@/lib/query-history";
import { formatDuration, queryText } from "@/lib/running-queries";
import { InfoBanner } from "@/components/info-banner";
import { PlanGraph } from "@/components/plan-graph";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

export const PAGE_SIZE = 50;
/** Wait after the last key before the search runs. */
const SEARCH_DELAY_MS = 300;

/** The text and the page size of a searched list. */
export function useHistorySearch(initial = "") {
  const [input, setInput] = React.useState(initial);
  const [search, setSearch] = React.useState(initial);
  const [limit, setLimit] = React.useState(PAGE_SIZE);
  React.useEffect(() => {
    const timer = setTimeout(() => {
      setSearch(input);
      setLimit(PAGE_SIZE);
    }, SEARCH_DELAY_MS);
    return () => clearTimeout(timer);
  }, [input]);
  return { input, setInput, search, limit, setLimit };
}

/** The finished queries, with a search, a sort and the details of each query. */
export function QueryHistory() {
  const beacon = useBeacon();
  const [sort, setSort] = React.useState<HistorySort>("finished_at");
  const [descending, setDescending] = React.useState(true);
  const { input, setInput, search, limit, setLimit } = useHistorySearch();
  const [selected, setSelected] = React.useState<HistoryEntry | null>(null);

  const historyQuery = useQuery({
    queryKey: ["query-history", sort, descending, search, limit],
    queryFn: async ({ signal }) => {
      const sql = historySql({ sort, descending, search, limit });
      const { rows } = await beacon.query({ sql }, { signal });
      return rows.map((row) => toHistoryEntry(row as Record<string, unknown>));
    },
    placeholderData: keepPreviousData,
  });
  const loaded = historyQuery.data ?? [];
  const entries = loaded.slice(0, limit);

  function sortBy(column: HistorySort) {
    setDescending(column === sort ? !descending : true);
    setSort(column);
    setLimit(PAGE_SIZE);
  }

  const sortState = { sort, descending, onSort: sortBy };

  return (
    <>
      <InfoBanner>
        Beacon records each query that completes. The Failed tab shows the queries with an error.
        The editor stops a query after the first 500 rows, so a longer result is not in the list.
      </InfoBanner>
      <SearchBar
        value={input}
        onChange={setInput}
        label="Search query text or user"
        busy={historyQuery.isFetching}
        onRefresh={() => void historyQuery.refetch()}
      />

      {historyQuery.isLoading && (
        <div className="flex items-center gap-2 text-sm text-muted-foreground">
          <Loader2 className="h-4 w-4 animate-spin" /> Loading history…
        </div>
      )}
      {historyQuery.isError && (
        <div className="mb-3 text-sm text-destructive">{errorMessage(historyQuery.error)}</div>
      )}
      {historyQuery.isSuccess && entries.length === 0 && (
        <Card className="p-8 text-center text-sm text-muted-foreground">
          {search.trim() ? "No query matches." : "No finished queries yet."}
        </Card>
      )}

      {entries.length > 0 && (
        <Card className="overflow-x-auto">
          <Table>
            <TableHeader>
              <TableRow>
                <SortHead column="finished_at" {...sortState}>
                  Finished
                </SortHead>
                <TableHead>User</TableHead>
                <SortHead column="execution_time_ms" right {...sortState}>
                  Duration
                </SortHead>
                <SortHead column="result_num_rows" right {...sortState}>
                  Rows
                </SortHead>
                <SortHead column="result_size_in_bytes" right {...sortState}>
                  Size
                </SortHead>
                <TableHead className="w-full min-w-[12rem]">Query</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {entries.map((entry, i) => (
                <TableRow
                  // A query id can occur twice: CREATE TABLE AS records two rows.
                  key={`${entry.queryId}-${i}`}
                  className="cursor-pointer"
                  onClick={() => setSelected(entry)}
                >
                  <TableCell
                    className="whitespace-nowrap tabular-nums"
                    title={entry.finishedAt.toISOString()}
                  >
                    {entry.finishedAt.toLocaleString()}
                  </TableCell>
                  <TableCell className="whitespace-nowrap">{entry.username}</TableCell>
                  <TableCell className="whitespace-nowrap text-right tabular-nums">
                    {formatDuration(entry.durationMs)}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">
                    {entry.rows.toLocaleString("en-US")}
                  </TableCell>
                  <TableCell className="whitespace-nowrap text-right tabular-nums">
                    {formatBytes(entry.bytes)}
                  </TableCell>
                  <TableCell className="max-w-0">
                    {/* The button gives keyboard users the same action as the row. */}
                    <button
                      type="button"
                      title="Show the details"
                      className="block w-full truncate rounded text-left font-mono text-xs outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      {queryText(entry.query)}
                    </button>
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </Card>
      )}
      {loaded.length > limit && (
        <Button
          variant="outline"
          size="sm"
          className="mt-3"
          disabled={historyQuery.isFetching}
          onClick={() => setLimit(limit + PAGE_SIZE)}
        >
          Show more
        </Button>
      )}

      <HistoryDetails entry={selected} onClose={() => setSelected(null)} />
    </>
  );
}

/** The search field and the refresh button above a list. */
export function SearchBar({
  value,
  onChange,
  label,
  busy,
  onRefresh,
}: {
  value: string;
  onChange: (value: string) => void;
  label: string;
  busy: boolean;
  onRefresh: () => void;
}) {
  return (
    <div className="mb-3 flex items-center gap-2">
      <div className="relative w-full max-w-sm">
        <Search className="absolute left-2.5 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" />
        <Input
          value={value}
          onChange={(e) => onChange(e.target.value)}
          placeholder={label}
          aria-label={label}
          className="h-8 pl-8"
        />
      </div>
      <Button variant="outline" size="sm" className="ml-auto" aria-label="Refresh" onClick={onRefresh}>
        <RefreshCw className={cn(busy && "animate-spin")} />
      </Button>
    </div>
  );
}

/** The text of a query, as the user sent it. */
export function QueryText({ query }: { query: unknown }) {
  return (
    <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-words rounded-md border bg-secondary/40 p-3 font-mono text-xs">
      {sqlText(query) ?? JSON.stringify(query, null, 2)}
    </pre>
  );
}

/** The id of a query, and the button that opens its SQL in the editor. */
export function QueryFooter({ queryId, query }: { queryId: string; query: unknown }) {
  const navigate = useNavigate();
  const sql = sqlText(query);
  return (
    <DialogFooter>
      <span className="mr-auto self-center font-mono text-[11px] text-muted-foreground">{queryId}</span>
      {sql !== null && (
        <Button size="sm" onClick={() => navigate("/query", { state: { sql } })}>
          <SquareArrowOutUpRight /> Open in editor
        </Button>
      )}
    </DialogFooter>
  );
}

function SortHead({
  column,
  sort,
  descending,
  onSort,
  right = false,
  children,
}: {
  column: HistorySort;
  sort: HistorySort;
  descending: boolean;
  onSort: (column: HistorySort) => void;
  right?: boolean;
  children: React.ReactNode;
}) {
  const active = column === sort;
  const Icon = descending ? ArrowDown : ArrowUp;
  return (
    <TableHead
      aria-sort={active ? (descending ? "descending" : "ascending") : undefined}
      className={cn(right && "text-right")}
    >
      <button
        type="button"
        onClick={() => onSort(column)}
        className={cn(
          "inline-flex items-center gap-1 rounded outline-none hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring",
          active && "text-foreground",
        )}
      >
        {children}
        {active && <Icon className="h-3 w-3" />}
      </button>
    </TableHead>
  );
}

/** One finished query: its text, its numbers, its files and its plan. */
export function HistoryDetails({ entry, onClose }: { entry: HistoryEntry | null; onClose: () => void }) {
  const beacon = useBeacon();
  const metricsQuery = useQuery({
    queryKey: ["query-metrics", entry?.queryId],
    queryFn: async () => (await beacon.queryMetrics(entry!.queryId)) as Record<string, unknown>,
    enabled: entry !== null,
  });
  const nodeMetrics = metricsQuery.data?.node_metrics;
  const plan = React.useMemo(() => toPlan(nodeMetrics), [nodeMetrics]);
  const files = Array.isArray(metricsQuery.data?.file_paths)
    ? (metricsQuery.data.file_paths as unknown[])
    : [];

  return (
    <Dialog open={entry !== null} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="max-h-[90vh] max-w-5xl grid-cols-1 overflow-y-auto">
        {entry && (
          <>
            <DialogHeader>
              <DialogTitle>Query details</DialogTitle>
              <DialogDescription>
                {entry.username} · {entry.finishedAt.toLocaleString()} ·{" "}
                {formatDuration(entry.durationMs)} · {formatRows(entry.rows)} ·{" "}
                {formatBytes(entry.bytes)}
              </DialogDescription>
            </DialogHeader>
            <QueryText query={entry.query} />
            {files.length > 0 && (
              <details className="text-xs">
                <summary className="cursor-pointer text-muted-foreground">
                  {files.length} {files.length === 1 ? "file" : "files"}
                </summary>
                <ul className="mt-1 max-h-32 overflow-auto font-mono">
                  {files.map((file, i) => (
                    <li key={i} className="break-all">
                      {String(file)}
                    </li>
                  ))}
                </ul>
              </details>
            )}
            {metricsQuery.isLoading && (
              <div className="flex items-center gap-2 text-sm text-muted-foreground">
                <Loader2 className="h-4 w-4 animate-spin" /> Loading the plan…
              </div>
            )}
            {metricsQuery.isError && (
              <p className="text-sm text-destructive">{errorMessage(metricsQuery.error)}</p>
            )}
            {plan && (
              <div>
                <p className="mb-2 text-xs text-muted-foreground">
                  Orange shows the slow operators. Link width shows rows. The bar shows the share of
                  compute time.
                </p>
                <div className="h-[380px] overflow-hidden rounded-md border">
                  <PlanGraph root={plan} />
                </div>
              </div>
            )}
            <QueryFooter queryId={entry.queryId} query={entry.query} />
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}
