import * as React from "react";
import { ChevronRight } from "lucide-react";

import { cn } from "@/lib/utils";
import { childPlans, formatTime, formatValue, nodeType, wallTimeMs, type RawNode } from "@/lib/plan";
import { PlanNodeDetails } from "@/components/plan-node-details";

/** The plan as a collapsible text tree, with every field and metric. */
export function PlanTree({ root }: { root: RawNode }) {
  return (
    <div className="p-4 font-mono text-xs">
      <PlanNode node={root} depth={0} />
    </div>
  );
}

function PlanNode({ node, depth }: { node: RawNode; depth: number }) {
  const [open, setOpen] = React.useState(depth < 3);
  const children = childPlans(node);
  const actualRows = node["Actual Rows"];
  const actualTime = node["Actual Total Time"]; // operator compute time (ms)
  const wallMs = wallTimeMs(node.Extras); // wall time from start/end timestamps

  return (
    <div className={cn(depth > 0 && "ml-3 border-l border-border pl-3")}>
      <div className="flex items-start gap-1 py-0.5">
        <button
          type="button"
          onClick={() => setOpen((o) => !o)}
          className={cn(
            "mt-0.5 flex h-4 w-4 shrink-0 items-center justify-center text-muted-foreground",
            children.length === 0 && "invisible",
          )}
          aria-label={open ? "Collapse" : "Expand"}
        >
          <ChevronRight className={cn("h-3.5 w-3.5 transition-transform", open && "rotate-90")} />
        </button>
        <div className="min-w-0">
          <span className="rounded bg-primary/10 px-1.5 py-0.5 font-medium text-primary">
            {nodeType(node)}
          </span>
          {actualRows !== undefined && (
            <span className="ml-1.5 rounded bg-secondary px-1.5 py-0.5 text-[11px] text-muted-foreground">
              {formatValue(actualRows)} rows
            </span>
          )}
          {actualTime !== undefined && (
            <span
              className="ml-1.5 rounded bg-secondary px-1.5 py-0.5 text-[11px] font-medium text-foreground"
              title="Operator compute time (elapsed_compute)"
            >
              compute {formatTime(actualTime)}
            </span>
          )}
          {wallMs !== undefined && (
            <span
              className="ml-1.5 rounded bg-secondary px-1.5 py-0.5 text-[11px] font-medium text-foreground"
              title="Wall-clock time (end − start timestamp)"
            >
              wall {formatTime(wallMs)}
            </span>
          )}
          {open && (
            <div className="mt-1">
              <PlanNodeDetails node={node} />
            </div>
          )}
        </div>
      </div>

      {open && children.length > 0 && (
        <div className="mt-0.5">
          {children.map((child, i) => (
            <PlanNode key={i} node={child} depth={depth + 1} />
          ))}
        </div>
      )}
    </div>
  );
}
