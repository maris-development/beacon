import * as React from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { Loader2, RefreshCw } from "lucide-react";

import {
  RANGES,
  bucketLabel,
  bucketsSql,
  rangeStart,
  toBuckets,
  toNumbers,
  totalsSql,
  type Bucket,
  type DashboardRange,
} from "@/lib/dashboard";
import { useBeacon } from "@/lib/beacon-context";
import { errorMessage } from "@/lib/errors";
import { formatCompact, formatRows } from "@/lib/format";
import { historySql, toHistoryEntry, type HistoryEntry } from "@/lib/query-history";
import { formatDuration, queryText } from "@/lib/running-queries";
import { cn } from "@/lib/utils";
import { HistoryDetails } from "@/components/query-history";
import { TimeChart } from "@/components/time-chart";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { Segmented } from "@/components/ui/segmented";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

const SLOWEST = 10;

/** Charts of the finished queries, and the slowest of them. */
export function QueryDashboard() {
  const beacon = useBeacon();
  const [range, setRange] = React.useState<DashboardRange>(RANGES[1]!);
  const [hover, setHover] = React.useState<number | null>(null);
  const [selected, setSelected] = React.useState<HistoryEntry | null>(null);

  // No timer: the server stores a row for each read of the history.
  const dashboardQuery = useQuery({
    queryKey: ["query-dashboard", range.id],
    queryFn: async ({ signal }) => {
      const since = rangeStart(range, Date.now());
      const read = async (sql: string) =>
        (await beacon.query({ sql }, { signal })).rows as Record<string, unknown>[];
      const [buckets, totals, slowest] = await Promise.all([
        read(bucketsSql(range, since)),
        read(totalsSql(since)),
        read(
          historySql({
            sort: "execution_time_ms",
            descending: true,
            search: "",
            limit: SLOWEST,
            since,
          }),
        ),
      ]);
      return {
        range,
        buckets: toBuckets(buckets, range, since),
        totals: toNumbers(totals[0]),
        slowest: slowest.slice(0, SLOWEST).map(toHistoryEntry),
      };
    },
    placeholderData: keepPreviousData,
    refetchOnWindowFocus: false,
  });
  const data = dashboardQuery.data;

  function chooseRange(next: DashboardRange) {
    setHover(null);
    setRange(next);
  }

  return (
    <>
      <div className="mb-4 flex flex-wrap items-center gap-2">
        <Segmented
          label="Time range"
          value={range.id}
          options={RANGES.map(({ id, label }) => ({ value: id, label }))}
          onChange={(id) => chooseRange(RANGES.find((option) => option.id === id)!)}
        />
        <p className="text-xs text-muted-foreground">
          Only queries that completed. A failed or stopped query is not here.
        </p>
        <Button
          variant="outline"
          size="sm"
          className="ml-auto"
          aria-label="Refresh"
          onClick={() => dashboardQuery.refetch()}
        >
          <RefreshCw className={cn(dashboardQuery.isFetching && "animate-spin")} />
        </Button>
      </div>

      {dashboardQuery.isLoading && (
        <div className="flex items-center gap-2 text-sm text-muted-foreground">
          <Loader2 className="h-4 w-4 animate-spin" /> Loading the dashboard…
        </div>
      )}
      {dashboardQuery.isError && (
        <div className="mb-3 text-sm text-destructive">{errorMessage(dashboardQuery.error)}</div>
      )}

      {data && (
        <div className={cn("space-y-4", dashboardQuery.isPlaceholderData && "opacity-60")}>
          <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">
            <Tile label="Queries" value={data.totals.queries.toLocaleString("en-US")} />
            <Tile label="Median duration" value={durationText(data.totals.medianMs)} />
            <Tile label="95% finish within" value={durationText(data.totals.p95Ms)} />
            <Tile label="Rows read" value={formatCompact(data.totals.inputRows)} />
          </div>
          <Charts data={data} hover={hover} onHover={setHover} />
          <SlowestQueries entries={data.slowest} onSelect={setSelected} />
        </div>
      )}
      <HistoryDetails entry={selected} onClose={() => setSelected(null)} />
    </>
  );
}

function durationText(ms: number | null): string {
  return ms === null ? "—" : formatDuration(ms);
}

function Tile({ label, value }: { label: string; value: string }) {
  return (
    <Card className="p-4">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="mt-1 text-2xl font-semibold">{value}</div>
    </Card>
  );
}

interface ChartsProps {
  data: { range: DashboardRange; buckets: Bucket[] };
  hover: number | null;
  onHover: (index: number | null) => void;
}

function Charts({ data: { range, buckets }, hover, onHover }: ChartsProps) {
  const last = buckets.length - 1;
  const shared = {
    labels: buckets.map((bucket) => bucketLabel(bucket.start, range)),
    longLabels: buckets.map(
      (bucket, i) => bucketLabel(bucket.start, range, true) + (i === last ? " (so far)" : ""),
    ),
    hover,
    onHover,
  };
  return (
    <Card className="p-4">
      <div className="grid gap-x-6 gap-y-4 xl:grid-cols-3">
        <TimeChart
          {...shared}
          title="Queries"
          kind="bar"
          whole
          format={formatCompact}
          series={[
            {
              label: "queries",
              values: buckets.map((bucket) => bucket.queries),
              color: "hsl(var(--primary))",
            },
          ]}
        />
        <TimeChart
          {...shared}
          title="Duration"
          kind="line"
          format={formatDuration}
          series={[
            {
              label: "95%",
              values: buckets.map((bucket) => bucket.p95Ms),
              color: "hsl(var(--chart-2))",
            },
            {
              label: "median",
              values: buckets.map((bucket) => bucket.medianMs),
              color: "hsl(var(--primary))",
            },
          ]}
        />
        <TimeChart
          {...shared}
          title="Rows read"
          kind="bar"
          whole
          format={formatCompact}
          series={[
            {
              label: "rows",
              values: buckets.map((bucket) => bucket.inputRows),
              color: "hsl(var(--primary))",
            },
          ]}
        />
      </div>
      <details className="mt-3 text-xs">
        <summary className="w-fit cursor-pointer text-muted-foreground hover:text-foreground">
          Show as a table
        </summary>
        <div className="mt-2 max-h-72 overflow-auto rounded-md border">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Start</TableHead>
                <TableHead className="text-right">Queries</TableHead>
                <TableHead className="text-right">Median</TableHead>
                <TableHead className="text-right">95%</TableHead>
                <TableHead className="text-right">Rows read</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {buckets.map((bucket, i) => (
                <TableRow key={bucket.start} className="tabular-nums">
                  <TableCell className="py-1">{shared.longLabels[i]}</TableCell>
                  <TableCell className="py-1 text-right">{bucket.queries}</TableCell>
                  <TableCell className="py-1 text-right">{durationText(bucket.medianMs)}</TableCell>
                  <TableCell className="py-1 text-right">{durationText(bucket.p95Ms)}</TableCell>
                  <TableCell className="py-1 text-right">
                    {bucket.inputRows.toLocaleString("en-US")}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      </details>
    </Card>
  );
}

function SlowestQueries({
  entries,
  onSelect,
}: {
  entries: HistoryEntry[];
  onSelect: (entry: HistoryEntry) => void;
}) {
  const longest = entries[0]?.durationMs ?? 0;
  return (
    <Card className="overflow-hidden">
      <h3 className="px-4 pb-2 pt-4 text-xs font-semibold">Slowest queries</h3>
      {entries.length === 0 ? (
        <p className="px-4 pb-4 text-sm text-muted-foreground">No query finished in this period.</p>
      ) : (
        <ul>
          {entries.map((entry, i) => (
            <li key={`${entry.queryId}-${i}`} className="border-t">
              <button
                type="button"
                onClick={() => onSelect(entry)}
                className="flex w-full items-center gap-4 px-4 py-1.5 text-left text-xs outline-none hover:bg-accent focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
              >
                <span className="w-28 shrink-0">
                  <span className="tabular-nums">{formatDuration(entry.durationMs)}</span>
                  <span className="mt-0.5 block h-1 rounded-full bg-secondary">
                    <span
                      className="block h-full rounded-full bg-primary"
                      style={{ width: `${longest > 0 ? (entry.durationMs / longest) * 100 : 0}%` }}
                    />
                  </span>
                </span>
                <span className="min-w-0 flex-1 truncate font-mono">{queryText(entry.query)}</span>
                <span className="hidden shrink-0 text-muted-foreground sm:inline">
                  {formatRows(entry.rows)} · {entry.username} · {entry.finishedAt.toLocaleString()}
                </span>
              </button>
            </li>
          ))}
        </ul>
      )}
    </Card>
  );
}
