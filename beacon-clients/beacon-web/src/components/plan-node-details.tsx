import * as React from "react";

import {
  formatMetric,
  formatValue,
  humanizeKey,
  otherFields,
  type RawNode,
} from "@/lib/plan";

/** Everything the plan says about one operator, apart from its rows and time. */
export function PlanNodeDetails({ node }: { node: RawNode }) {
  const fields = otherFields(node);
  const details = typeof node.Details === "string" ? node.Details : null;
  const extras =
    node.Extras && typeof node.Extras === "object"
      ? (node.Extras as Record<string, unknown>)
      : null;
  if (fields.length === 0 && !details && !extras) return null;

  return (
    <div className="space-y-2 font-mono text-xs">
      {fields.length > 0 && (
        <div className="space-y-0.5">
          {fields.map(([key, value]) => (
            <div key={key} className="flex gap-1.5">
              <span className="shrink-0 text-muted-foreground">{key}:</span>
              <span className="break-all text-foreground">{formatValue(value)}</span>
            </div>
          ))}
        </div>
      )}
      {details && (
        <pre className="overflow-x-auto whitespace-pre-wrap break-words rounded bg-secondary/60 px-2 py-1 text-[11px] leading-relaxed text-muted-foreground">
          {details}
        </pre>
      )}
      {extras && <PlanExtras extras={extras} />}
    </div>
  );
}

/** Renders a node's `Extras` metric bag as a compact definition grid. */
function PlanExtras({ extras }: { extras: Record<string, unknown> }) {
  // Drop the raw epoch timestamps (already surfaced as the wall time) and split
  // the rest so the many all-zero counters don't drown the signal.
  const entries = Object.entries(extras).filter(([k]) => !k.endsWith("_timestamp"));
  const shown = entries.filter(([, v]) => !(typeof v === "number" && v === 0));
  const zeroCount = entries.length - shown.length;
  if (shown.length === 0 && zeroCount === 0) return null;

  return (
    <div>
      <div className="mb-1 text-[11px] font-medium text-muted-foreground">Metrics</div>
      <dl className="grid grid-cols-[auto_1fr] gap-x-4 gap-y-0.5">
        {shown.map(([key, value]) => (
          <React.Fragment key={key}>
            <dt className="truncate text-muted-foreground" title={key}>
              {humanizeKey(key)}
            </dt>
            <dd className="break-all font-medium text-foreground">{formatMetric(key, value)}</dd>
          </React.Fragment>
        ))}
      </dl>
      {zeroCount > 0 && (
        <div className="mt-1 text-[11px] text-muted-foreground">
          +{zeroCount} zero-valued metric{zeroCount === 1 ? "" : "s"}
        </div>
      )}
    </div>
  );
}
