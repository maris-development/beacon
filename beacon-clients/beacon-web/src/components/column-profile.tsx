import * as React from "react";
import { useQuery } from "@tanstack/react-query";
import { Loader2, RefreshCw, SquareTerminal } from "lucide-react";
import { useNavigate } from "react-router-dom";

import { resultFromTable } from "@/lib/arrow-result";
import { useBeacon } from "@/lib/beacon-context";
import { refKey, sqlName, type CatalogDefaults, type TableRef } from "@/lib/catalog";
import { formatShare, parseProfile, profileSql, type ColumnProfile } from "@/lib/column-profile";
import { errorMessage } from "@/lib/errors";
import type { SchemaColumn } from "@/lib/schema";
import { LiveQueryStats } from "@/components/live-query-stats";
import { Button } from "@/components/ui/button";

const COUNT = new Intl.NumberFormat("en-US");
const MEAN = new Intl.NumberFormat("en-US", { maximumSignificantDigits: 6 });

interface ColumnProfileViewProps {
  table: TableRef;
  defaults: CatalogDefaults;
  column: SchemaColumn;
}

/** Runs the profile query when it opens. To close it stops the query. */
export function ColumnProfileView({ table, defaults, column }: ColumnProfileViewProps) {
  const beacon = useBeacon();
  const navigate = useNavigate();
  const sql = profileSql(sqlName(table, defaults), column.name, column.dataType);
  const profile = useQuery({
    queryKey: ["column-profile", refKey(table), column.name, column.dataType],
    queryFn: async ({ signal }) => parseProfile(resultFromTable(await beacon.queryArrow(sql, signal))),
    // The query can read a lot of data, so only the user starts it again.
    staleTime: Number.POSITIVE_INFINITY,
  });

  if (profile.isFetching) return <ProfileProgress sql={sql} />;
  return (
    <div className="flex items-start gap-4 py-1.5">
      <div className="min-w-0 flex-1">
        {profile.isError ? (
          <p className="text-xs text-destructive">{errorMessage(profile.error)}</p>
        ) : (
          profile.data && <ProfileNumbers profile={profile.data} />
        )}
      </div>
      <div className="flex shrink-0 items-center gap-1">
        <Button
          size="sm"
          variant="ghost"
          title="Read the column again"
          onClick={() => void profile.refetch()}
        >
          <RefreshCw /> Refresh
        </Button>
        <Button
          size="sm"
          variant="ghost"
          title="Open this query in the query editor"
          onClick={() => navigate("/query", { state: { sql } })}
        >
          <SquareTerminal /> Edit query
        </Button>
      </div>
    </div>
  );
}

function ignoreRead() {}

function ProfileProgress({ sql }: { sql: string }) {
  const [started] = React.useState(() => performance.now());
  return (
    <div className="flex items-center gap-2 py-2 text-xs text-muted-foreground">
      <Loader2 className="h-3.5 w-3.5 animate-spin" /> Reading the column…
      <LiveQueryStats sql={sql} started={started} onRead={ignoreRead} />
    </div>
  );
}

function ProfileNumbers({ profile }: { profile: ColumnProfile }) {
  const { rows, empty, nan, distinct, min, max, mean } = profile;
  return (
    <dl className="flex flex-wrap gap-x-8 gap-y-2">
      <Fact label="Rows" value={COUNT.format(rows)} />
      <Fact label="Empty" value={COUNT.format(empty)} note={formatShare(empty, rows)} />
      {nan !== null && (
        <Fact
          label="NaN"
          title="Not a number. The other values leave these out."
          value={COUNT.format(nan)}
          note={formatShare(nan, rows)}
        />
      )}
      {distinct !== null && (
        <Fact
          label="Distinct"
          title="An estimate of the number of different values"
          value={`≈ ${COUNT.format(distinct)}`}
        />
      )}
      {min !== null && <Fact label="Min" value={min} />}
      {max !== null && <Fact label="Max" value={max} />}
      {mean !== null && <Fact label="Mean" value={MEAN.format(mean)} />}
    </dl>
  );
}

interface FactProps {
  label: string;
  value: string;
  note?: string;
  title?: string;
}

function Fact({ label, value, note, title }: FactProps) {
  return (
    <div className="min-w-0 max-w-xs">
      <dt title={title} className="text-[11px] text-muted-foreground">
        {label}
      </dt>
      <dd className="truncate font-mono text-[13px] tabular-nums" title={value}>
        {value === "" ? '""' : value}
        {note && <span className="ml-1.5 text-xs text-muted-foreground">{note}</span>}
      </dd>
    </div>
  );
}
