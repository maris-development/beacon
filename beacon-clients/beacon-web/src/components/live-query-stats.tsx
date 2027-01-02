import * as React from "react";

import { useBeaconSession } from "@/lib/beacon-context";
import { findOwnQuery, readSummary, type QueryRead } from "@/lib/query-progress";
import { formatDuration } from "@/lib/running-queries";

const CLOCK_MS = 100;
/** A short query ends before the first read of the list. */
const POLL_MS = 400;

interface LiveQueryStatsProps {
  sql: string;
  /** The start, from `performance.now()`. */
  started: number;
  onRead: (read: QueryRead) => void;
}

/** The time of the query that runs now, and what it has read so far. */
export function LiveQueryStats({ sql, started, onRead }: LiveQueryStatsProps) {
  const { client, connection } = useBeaconSession();
  const username = connection?.username;
  const [now, setNow] = React.useState(() => performance.now());
  const [sample, setSample] = React.useState<{ read: QueryRead; elapsedMs: number } | null>(null);

  React.useEffect(() => {
    const clock = setInterval(() => setNow(performance.now()), CLOCK_MS);
    return () => clearInterval(clock);
  }, []);

  React.useEffect(() => {
    let stopped = false;
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      try {
        const queries = (await client?.admin.listRunningQueries()) ?? [];
        if (stopped) return;
        const own = findOwnQuery(queries, { sql, username, elapsedMs: performance.now() - started });
        if (own) {
          const read = { rows: own.input_rows ?? 0, bytes: own.input_bytes ?? 0 };
          setSample({ read, elapsedMs: own.elapsed_ms });
          onRead(read);
        }
      } catch {
        // The clock continues without the numbers of the server.
        return;
      }
      if (!stopped) timer = setTimeout(poll, POLL_MS);
    }
    timer = setTimeout(poll, POLL_MS);
    return () => {
      stopped = true;
      clearTimeout(timer);
    };
  }, [client, username, sql, started, onRead]);

  return (
    <span className="whitespace-nowrap tabular-nums text-muted-foreground">
      <span className="text-foreground">{formatDuration(Math.max(0, now - started))}</span>
      {sample && readSummary(sample.read, sample.elapsedMs) && (
        <> · {readSummary(sample.read, sample.elapsedMs)}</>
      )}
    </span>
  );
}
