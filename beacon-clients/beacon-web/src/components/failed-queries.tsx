import * as React from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { Loader2 } from "lucide-react";
import { Link } from "react-router-dom";

import { useBeacon } from "@/lib/beacon-context";
import { errorMessage } from "@/lib/errors";
import { failedSql, toFailedQuery, type FailedQuery } from "@/lib/query-history";
import { formatDuration, queryText } from "@/lib/running-queries";
import { InfoBanner } from "@/components/info-banner";
import {
  PAGE_SIZE,
  QueryFooter,
  QueryText,
  SearchBar,
  useHistorySearch,
} from "@/components/query-history";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

/** The queries that ended with an error, newest first. */
export function FailedQueries() {
  const beacon = useBeacon();
  const { input, setInput, search, limit, setLimit } = useHistorySearch();
  const [selected, setSelected] = React.useState<FailedQuery | null>(null);

  const failedQuery = useQuery({
    queryKey: ["failed-queries", search, limit],
    queryFn: async ({ signal }) => {
      const { rows } = await beacon.query({ sql: failedSql(search, limit) }, { signal });
      return rows.map((row) => toFailedQuery(row as Record<string, unknown>));
    },
    placeholderData: keepPreviousData,
  });
  const loaded = failedQuery.data ?? [];

  return (
    <>
      <InfoBanner>
        Beacon records each query that ends with an error, for all users. A query that a user or an
        administrator stops is not in the list.
      </InfoBanner>
      <SearchBar
        value={input}
        onChange={setInput}
        label="Search query text, user or error"
        busy={failedQuery.isFetching}
        onRefresh={() => void failedQuery.refetch()}
      />
      {failedQuery.isLoading && (
        <div className="flex items-center gap-2 text-sm text-muted-foreground">
          <Loader2 className="h-4 w-4 animate-spin" /> Loading failed queries…
        </div>
      )}
      {failedQuery.isError && (
        <div className="mb-3 text-sm text-destructive">{errorMessage(failedQuery.error)}</div>
      )}
      {failedQuery.isSuccess && loaded.length === 0 && (
        <Card className="p-8 text-center text-sm text-muted-foreground">
          {search.trim() ? "No failed query matches." : "No failed queries."}
        </Card>
      )}

      {loaded.length > 0 && (
        <Card className="overflow-x-auto">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Failed</TableHead>
                <TableHead>User</TableHead>
                <TableHead className="text-right">Duration</TableHead>
                <TableHead className="w-1/2 min-w-[14rem]">Error</TableHead>
                <TableHead className="w-1/2 min-w-[12rem]">Query</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {loaded.slice(0, limit).map((failed) => (
                <TableRow
                  key={failed.queryId}
                  className="cursor-pointer"
                  onClick={() => setSelected(failed)}
                >
                  <TableCell
                    className="whitespace-nowrap tabular-nums"
                    title={failed.failedAt.toISOString()}
                  >
                    {failed.failedAt.toLocaleString()}
                  </TableCell>
                  <TableCell className="whitespace-nowrap">{failed.username}</TableCell>
                  <TableCell className="whitespace-nowrap text-right tabular-nums">
                    {formatDuration(failed.durationMs)}
                  </TableCell>
                  <TableCell className="max-w-0 truncate text-destructive">{failed.error}</TableCell>
                  <TableCell className="max-w-0">
                    {/* The button gives keyboard users the same action as the row. */}
                    <button
                      type="button"
                      title="Show the details"
                      className="block w-full truncate rounded text-left font-mono text-xs outline-none focus-visible:ring-2 focus-visible:ring-ring"
                    >
                      {queryText(failed.query)}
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
          disabled={failedQuery.isFetching}
          onClick={() => setLimit(limit + PAGE_SIZE)}
        >
          Show more
        </Button>
      )}

      <FailedDetails failed={selected} onClose={() => setSelected(null)} />
    </>
  );
}

/** One failed query: its text and its full error. */
function FailedDetails({ failed, onClose }: { failed: FailedQuery | null; onClose: () => void }) {
  return (
    <Dialog open={failed !== null} onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="max-h-[90vh] max-w-3xl grid-cols-1 overflow-y-auto">
        {failed && (
          <>
            <DialogHeader>
              <DialogTitle>Failed query</DialogTitle>
              <DialogDescription>
                {failed.username} · {failed.failedAt.toLocaleString()} ·{" "}
                {formatDuration(failed.durationMs)}
              </DialogDescription>
            </DialogHeader>
            <pre className="max-h-60 overflow-auto whitespace-pre-wrap break-words rounded-md border border-destructive/40 bg-destructive/10 p-3 font-mono text-xs text-destructive">
              {failed.error}
            </pre>
            <QueryText query={failed.query} />
            <Link
              to={`/server?tab=logs&search=${failed.queryId}`}
              className="justify-self-start rounded text-xs text-primary outline-none hover:underline focus-visible:ring-2 focus-visible:ring-ring"
            >
              Show the log lines of this query
            </Link>
            <QueryFooter queryId={failed.queryId} query={failed.query} />
          </>
        )}
      </DialogContent>
    </Dialog>
  );
}
