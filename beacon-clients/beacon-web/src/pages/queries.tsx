import * as React from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Loader2, OctagonX, Pause, Play, RefreshCw } from "lucide-react";
import type { RunningQuery, RunningQueryState } from "@maris-development/beacon-client";

import { useBeacon } from "@/lib/beacon-context";
import { errorMessage } from "@/lib/errors";
import { formatDuration, queryText } from "@/lib/running-queries";
import { PageContainer } from "@/components/app-shell";
import { InfoBanner } from "@/components/info-banner";
import { Badge, type BadgeProps } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

/** Interval between two reads of the list. */
const REFRESH_MS = 2000;

const STATE_BADGE: Record<RunningQueryState, BadgeProps["variant"]> = {
  planning: "muted",
  running: "success",
  cancelling: "destructive",
};

export function QueriesPage() {
  const beacon = useBeacon();
  const qc = useQueryClient();
  const [live, setLive] = React.useState(true);
  const [actionError, setActionError] = React.useState<string | null>(null);
  const [expanded, setExpanded] = React.useState<string | null>(null);

  const queriesQuery = useQuery({
    queryKey: ["running-queries"],
    queryFn: () => beacon.admin.listRunningQueries(),
    refetchInterval: live ? REFRESH_MS : false,
  });

  const cancelMutation = useMutation({
    mutationFn: (queryId: string) => beacon.admin.cancelQuery(queryId),
    onSettled: () => qc.invalidateQueries({ queryKey: ["running-queries"] }),
    onError: (e) => setActionError(errorMessage(e)),
  });

  const queries = queriesQuery.data ?? [];

  function cancel(query: RunningQuery) {
    setActionError(null);
    const text = queryText(query.query);
    const short = text.length > 200 ? `${text.slice(0, 200)}…` : text;
    if (confirm(`Stop this query of ${query.username}?\n\n${short}`)) {
      cancelMutation.mutate(query.query_id);
    }
  }

  return (
    <PageContainer
      title="Queries"
      description="The queries that run now."
      actions={
        <div className="flex items-center gap-2">
          <Button variant="outline" size="sm" onClick={() => setLive((v) => !v)}>
            {live ? <Pause className="h-4 w-4" /> : <Play className="h-4 w-4" />}
            {live ? "Pause" : "Resume"}
          </Button>
          <Button
            variant="outline"
            size="sm"
            aria-label="Refresh"
            onClick={() => queriesQuery.refetch()}
          >
            <RefreshCw className={queriesQuery.isFetching ? "h-4 w-4 animate-spin" : "h-4 w-4"} />
          </Button>
        </div>
      }
    >
      <InfoBanner>
        A stopped query fails with the error <code>query cancelled</code>. A client that
        disconnects stops its own query, but a statement that changes data or tables completes.
        Only the super-user can see and stop queries.
      </InfoBanner>
      {actionError && (
        <div className="mb-4 rounded-md border border-destructive/30 bg-destructive/10 p-3 text-sm text-destructive">
          {actionError}
        </div>
      )}

      {queriesQuery.isLoading && (
        <div className="flex items-center gap-2 text-sm text-muted-foreground">
          <Loader2 className="h-4 w-4 animate-spin" /> Loading queries…
        </div>
      )}
      {queriesQuery.isError && (
        <div className="text-sm text-destructive">{errorMessage(queriesQuery.error)}</div>
      )}
      {queriesQuery.isSuccess && queries.length === 0 && (
        <Card className="p-8 text-center text-sm text-muted-foreground">No query runs now.</Card>
      )}

      {queries.length > 0 && (
        <Card className="overflow-x-auto">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>State</TableHead>
                <TableHead>User</TableHead>
                <TableHead className="text-right">Elapsed</TableHead>
                <TableHead className="text-right">CPU time</TableHead>
                <TableHead className="text-right">Rows</TableHead>
                <TableHead className="w-full">Query</TableHead>
                <TableHead />
              </TableRow>
            </TableHeader>
            <TableBody>
              {queries.map((query) => {
                const text = queryText(query.query);
                const open = expanded === query.query_id;
                return (
                  <TableRow key={query.query_id}>
                    <TableCell>
                      <Badge variant={STATE_BADGE[query.state] ?? "muted"}>{query.state}</Badge>
                    </TableCell>
                    <TableCell className="whitespace-nowrap">{query.username}</TableCell>
                    <TableCell
                      className="whitespace-nowrap text-right tabular-nums"
                      title={`Started ${query.started_at}`}
                    >
                      {formatDuration(query.elapsed_ms)}
                    </TableCell>
                    <TableCell className="whitespace-nowrap text-right tabular-nums">
                      {formatDuration(query.cpu_time_ms)}
                    </TableCell>
                    <TableCell className="text-right tabular-nums">
                      {query.result_num_rows.toLocaleString("en-US")}
                    </TableCell>
                    <TableCell className="max-w-0">
                      <button
                        type="button"
                        aria-expanded={open}
                        title={open ? "Show less" : "Show the full query"}
                        onClick={() => setExpanded(open ? null : query.query_id)}
                        className={
                          open
                            ? "block w-full whitespace-pre-wrap break-words text-left font-mono text-xs"
                            : "block w-full truncate text-left font-mono text-xs"
                        }
                      >
                        {text}
                      </button>
                      {open && (
                        <div className="mt-1 font-mono text-[11px] text-muted-foreground">
                          {query.query_id} · started {query.started_at}
                        </div>
                      )}
                    </TableCell>
                    <TableCell>
                      <Button
                        variant="destructive"
                        size="sm"
                        disabled={query.state === "cancelling" || cancelMutation.isPending}
                        onClick={() => cancel(query)}
                      >
                        <OctagonX className="h-4 w-4" /> Stop
                      </Button>
                    </TableCell>
                  </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </Card>
      )}
    </PageContainer>
  );
}
