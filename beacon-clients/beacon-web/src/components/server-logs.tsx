import * as React from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import type { LogLevel, LogLine } from "@maris-development/beacon-client";
import { ChevronRight, Copy, Loader2, Pause, Play } from "lucide-react";

import { useBeacon } from "@/lib/beacon-context";
import { copyText } from "@/lib/clipboard";
import { errorMessage } from "@/lib/errors";
import { fieldsText, lineText, LOG_LEVELS, logTime } from "@/lib/server-logs";
import { cn } from "@/lib/utils";
import { InfoBanner } from "@/components/info-banner";
import { SearchBar, useHistorySearch } from "@/components/query-history";
import { Button } from "@/components/ui/button";
import { Card } from "@/components/ui/card";
import { CheckboxField } from "@/components/ui/checkbox-field";
import { Segmented } from "@/components/ui/segmented";

/** Interval between two reads of the log. */
const REFRESH_MS = 2000;
const PAGE_LINES = 200;

const LEVEL_COLOR: Record<LogLevel, string> = {
  error: "text-destructive",
  warn: "text-warning",
  info: "text-primary",
  debug: "text-muted-foreground",
  trace: "text-muted-foreground",
};

/** The newest lines of the server log, newest first. */
export function ServerLogs({ initialSearch }: { initialSearch: string }) {
  const beacon = useBeacon();
  const [level, setLevel] = React.useState<LogLevel>("info");
  const [requests, setRequests] = React.useState(false);
  const [live, setLive] = React.useState(true);
  const [pages, setPages] = React.useState(1);
  const [open, setOpen] = React.useState<number | null>(null);
  const { input, setInput, search } = useHistorySearch(initialSearch);
  const limit = pages * PAGE_LINES;

  const logsQuery = useQuery({
    queryKey: ["server-logs", level, requests, search, limit],
    // One line more than the page shows that there are more.
    queryFn: ({ signal }) =>
      beacon.admin.listLogs({ level, requests, search, limit: limit + 1, signal }),
    refetchInterval: live ? REFRESH_MS : false,
    placeholderData: keepPreviousData,
  });
  const loaded = logsQuery.data ?? [];
  const lines = loaded.slice(0, limit);

  return (
    <>
      <InfoBanner>
        The newest 10,000 log lines since the start of the server. The log file or the output of the
        container has the older lines. A log line can contain the text of a query.
      </InfoBanner>
      <SearchBar
        value={input}
        onChange={setInput}
        label="Search message, module or query ID"
        busy={logsQuery.isFetching && !live}
        onRefresh={() => void logsQuery.refetch()}
      />
      <div className="mb-3 flex flex-wrap items-center gap-3">
        <Segmented label="Level" value={level} options={LOG_LEVELS} onChange={setLevel} />
        <CheckboxField checked={requests} onChange={setRequests} label="HTTP requests" />
        <Button variant="outline" size="sm" className="ml-auto" onClick={() => setLive(!live)}>
          {live ? <Pause /> : <Play />}
          {live ? "Pause" : "Resume"}
        </Button>
        <Button
          variant="outline"
          size="sm"
          disabled={lines.length === 0}
          title="Copy these lines, oldest first"
          onClick={() => void copyText([...lines].reverse().map(lineText).join("\n"))}
        >
          <Copy /> Copy
        </Button>
      </div>

      {logsQuery.isLoading && (
        <div className="flex items-center gap-2 text-sm text-muted-foreground">
          <Loader2 className="h-4 w-4 animate-spin" /> Loading the log…
        </div>
      )}
      {logsQuery.isError && (
        <div className="mb-3 text-sm text-destructive">{errorMessage(logsQuery.error)}</div>
      )}
      {logsQuery.isSuccess && lines.length === 0 && (
        <Card className="p-8 text-center text-sm text-muted-foreground">No log line matches.</Card>
      )}
      {lines.length > 0 && (
        <Card className="overflow-hidden py-1 font-mono text-xs">
          {lines.map((line) => (
            <LogRow
              key={line.id}
              line={line}
              open={line.id === open}
              onToggle={() => setOpen(line.id === open ? null : line.id)}
            />
          ))}
        </Card>
      )}
      {loaded.length > limit && (
        <Button variant="outline" size="sm" className="mt-3" onClick={() => setPages(pages + 1)}>
          Show more
        </Button>
      )}
    </>
  );
}

function LogRow({ line, open, onToggle }: { line: LogLine; open: boolean; onToggle: () => void }) {
  return (
    <div className={cn(open && "bg-accent/40")}>
      <button
        type="button"
        aria-expanded={open}
        onClick={onToggle}
        className="flex w-full items-baseline gap-3 px-3 py-0.5 text-left leading-5 outline-none hover:bg-accent/60 focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring"
      >
        <ChevronRight
          className={cn("h-3 w-3 shrink-0 self-center text-muted-foreground", open && "rotate-90")}
        />
        <span className="shrink-0 tabular-nums text-muted-foreground" title={line.time}>
          {logTime(line.time)}
        </span>
        <span className={cn("w-10 shrink-0 font-semibold uppercase", LEVEL_COLOR[line.level])}>
          {line.level}
        </span>
        <span className="min-w-0 truncate">
          {line.message || line.target}{" "}
          <span className="text-muted-foreground">{fieldsText(line.fields)}</span>
        </span>
      </button>
      {open && (
        <dl className="space-y-1 px-3 pb-2 pl-9">
          <LogFact name="time" value={new Date(line.time).toLocaleString()} />
          <LogFact name="module" value={line.target} />
          {line.message && <LogFact name="message" value={line.message} />}
          {Object.entries(line.fields).map(([name, value]) => (
            <LogFact key={name} name={name} value={value} />
          ))}
          {line.spans.map(
            (span, i) =>
              Object.keys(span.fields).length > 0 && (
                <LogFact key={i} name={span.name} value={fieldsText(span.fields)} />
              ),
          )}
        </dl>
      )}
    </div>
  );
}

function LogFact({ name, value }: { name: string; value: unknown }) {
  return (
    <div className="flex gap-3">
      <dt className="w-28 shrink-0 truncate text-muted-foreground" title={name}>
        {name}
      </dt>
      <dd className="min-w-0 whitespace-pre-wrap break-words">
        {typeof value === "string" ? value : JSON.stringify(value)}
      </dd>
    </div>
  );
}
