import * as React from "react";
import {
  Cloud,
  Cpu,
  Flag,
  Flame,
  HardDrive,
  Maximize,
  Shuffle,
  X,
  ZoomIn,
  ZoomOut,
  type LucideIcon,
} from "lucide-react";

import { cn } from "@/lib/utils";
import { formatRows } from "@/lib/format";
import {
  NODE_HEIGHT,
  NODE_WIDTH,
  formatTime,
  layoutPlan,
  wallTimeMs,
  type PlanGraphLink,
  type PlanGraphNode,
  type PlanGraphStage,
  type RawNode,
  type StageKind,
} from "@/lib/plan";
import { Button } from "@/components/ui/button";
import { PlanNodeDetails } from "@/components/plan-node-details";

const MIN_ZOOM = 0.25;
const MAX_ZOOM = 1.5;

const STAGES: Record<StageKind, { label: string; icon: LucideIcon; hint: string }> = {
  read: { label: "Read", icon: HardDrive, hint: "Reads or makes the source rows" },
  network: { label: "Network", icon: Cloud, hint: "Reads rows from a remote server" },
  compute: { label: "Compute", icon: Cpu, hint: "Filters, joins, groups and sorts rows" },
  exchange: { label: "Exchange", icon: Shuffle, hint: "Moves rows between the CPU threads" },
  output: { label: "Output", icon: Flag, hint: "Returns or writes the rows" },
};

/**
 * The plan as a Sankey-style flow from left to right: one card per operator,
 * inside blocks for the stages, and links whose width shows the rows that go to
 * the next operator. A click opens the details.
 */
export function PlanGraph({ root }: { root: RawNode }) {
  const layout = React.useMemo(() => layoutPlan(root), [root]);
  const [zoom, setZoom] = React.useState(1);
  const [selectedId, setSelectedId] = React.useState<number | null>(null);
  const viewport = React.useRef<HTMLDivElement>(null);
  const selected = selectedId === null ? undefined : layout.nodes[selectedId];

  React.useEffect(() => setSelectedId(null), [layout]);

  function zoomTo(value: number) {
    setZoom(Math.min(MAX_ZOOM, Math.max(MIN_ZOOM, value)));
  }

  /** A wide plan that fits in height scrolls sideways with a plain mouse wheel. */
  function scrollSideways(event: React.WheelEvent<HTMLDivElement>) {
    const el = event.currentTarget;
    if (event.deltaX === 0 && el.scrollHeight <= el.clientHeight) el.scrollLeft += event.deltaY;
  }

  function fit() {
    const el = viewport.current;
    if (!el) return;
    zoomTo(Math.min(1, el.clientWidth / layout.width, el.clientHeight / layout.height));
  }

  return (
    <div className="flex h-full min-h-0">
      <div className="relative min-w-0 flex-1">
        <div ref={viewport} onWheel={scrollSideways} className="flex h-full overflow-auto">
          <div
            className="relative m-auto shrink-0"
            style={{ width: layout.width * zoom, height: layout.height * zoom }}
          >
            <div
              className="absolute left-0 top-0 origin-top-left"
              style={{
                width: layout.width,
                height: layout.height,
                transform: `scale(${zoom})`,
              }}
            >
              {layout.stages.map((stage) => (
                <StageBlock key={stage.id} stage={stage} />
              ))}
              <svg width={layout.width} height={layout.height} className="absolute inset-0" aria-hidden>
                {layout.links.map((link) => (
                  <Link
                    key={link.from}
                    link={link}
                    active={selectedId === link.from || selectedId === link.to}
                  />
                ))}
              </svg>
              {layout.nodes.map((node) => (
                <NodeCard
                  key={node.id}
                  node={node}
                  selected={node.id === selectedId}
                  onSelect={() => setSelectedId(node.id === selectedId ? null : node.id)}
                />
              ))}
            </div>
          </div>
        </div>

        <div className="absolute bottom-3 left-3 flex rounded-md border bg-background">
          <ZoomButton label="Zoom out" onClick={() => zoomTo(zoom / 1.25)}>
            <ZoomOut />
          </ZoomButton>
          <ZoomButton label="Zoom in" onClick={() => zoomTo(zoom * 1.25)}>
            <ZoomIn />
          </ZoomButton>
          <ZoomButton label="Fit the plan in the view" onClick={fit}>
            <Maximize />
          </ZoomButton>
        </div>
      </div>

      {selected && (
        <aside className="w-80 shrink-0 overflow-auto border-l p-4">
          <div className="mb-3 flex items-start justify-between gap-2">
            <h3 className="min-w-0 break-words text-sm font-semibold">{selected.type}</h3>
            <Button
              variant="ghost"
              size="icon"
              className="h-6 w-6 shrink-0"
              onClick={() => setSelectedId(null)}
              aria-label="Close details"
            >
              <X />
            </Button>
          </div>
          <NodeStats node={selected} />
          <PlanNodeDetails node={selected.raw} />
        </aside>
      )}
    </div>
  );
}

function ZoomButton({
  label,
  onClick,
  children,
}: {
  label: string;
  onClick: () => void;
  children: React.ReactNode;
}) {
  return (
    <Button variant="ghost" size="icon" className="h-7 w-7" onClick={onClick} title={label} aria-label={label}>
      {children}
    </Button>
  );
}

function StageBlock({ stage }: { stage: PlanGraphStage }) {
  const { label, icon: Icon, hint } = STAGES[stage.kind];
  return (
    <div
      title={hint}
      className="absolute rounded-lg border border-dashed bg-muted/50"
      style={{ left: stage.x, top: stage.y, width: stage.width, height: stage.height }}
    >
      <div className="sticky left-0 flex h-[26px] w-max items-center gap-1.5 px-3 text-[11px] font-medium text-muted-foreground">
        <Icon className="h-3 w-3 shrink-0" />
        {label}
        {stage.share !== undefined && (
          <span className="font-normal tabular-nums">· {(stage.share * 100).toFixed(0)}% of time</span>
        )}
      </div>
    </div>
  );
}

function Link({ link, active }: { link: PlanGraphLink; active: boolean }) {
  const { fromX, fromY, toX, toY, width, rows } = link;
  const middle = (fromX + toX) / 2;
  // The label sits on the side that the link does not curve to.
  const below = toY < fromY - 1;
  return (
    <g>
      <path
        d={`M${fromX},${fromY} C${middle},${fromY} ${middle},${toY} ${toX},${toY}`}
        fill="none"
        strokeWidth={width}
        className={cn("transition-colors", active ? "stroke-primary/60" : "stroke-primary/30")}
      />
      {rows !== undefined && (
        <text
          x={fromX + 6}
          y={below ? fromY + width / 2 + 13 : fromY - width / 2 - 5}
          className="fill-muted-foreground text-[11px] tabular-nums"
        >
          {formatRows(rows)}
        </text>
      )}
    </g>
  );
}

function NodeCard({
  node,
  selected,
  onSelect,
}: {
  node: PlanGraphNode;
  selected: boolean;
  onSelect: () => void;
}) {
  return (
    <button
      type="button"
      onClick={onSelect}
      aria-pressed={selected}
      title={node.summary ? `${node.type}\n${node.summary}` : node.type}
      className={cn(
        "absolute flex flex-col justify-center overflow-hidden rounded-md border px-3 text-left outline-none transition-colors hover:border-primary/60 focus-visible:ring-2 focus-visible:ring-ring",
        node.slow ? "border-warning bg-warning-soft hover:border-warning" : "bg-background",
        selected && "border-primary ring-1 ring-primary",
      )}
      style={{ left: node.x, top: node.y, width: NODE_WIDTH, height: NODE_HEIGHT }}
    >
      <span className="flex w-full items-baseline justify-between gap-2">
        <span className="flex min-w-0 items-center gap-1 text-xs font-semibold">
          {node.slow && <Flame aria-label="Slow" className="h-3 w-3 shrink-0 text-warning" />}
          <span className="truncate">{node.type}</span>
        </span>
        {node.timeMs !== undefined && (
          <span className="shrink-0 text-[11px] tabular-nums text-muted-foreground">
            {formatTime(node.timeMs)}
          </span>
        )}
      </span>
      {node.summary && (
        <span className="w-full truncate font-mono text-[11px] text-muted-foreground">
          {node.summary}
        </span>
      )}
      {node.share !== undefined && (
        <span className="mt-1.5 block h-1 w-full shrink-0 overflow-hidden rounded-full bg-secondary">
          <span
            className={cn("block h-full rounded-full", node.slow ? "bg-warning" : "bg-primary")}
            style={{ width: `${node.share * 100}%` }}
          />
        </span>
      )}
    </button>
  );
}

/** Rows, compute time and wall time of the selected operator. */
function NodeStats({ node }: { node: PlanGraphNode }) {
  const wallMs = wallTimeMs(node.raw.Extras);
  const stats: [string, string][] = [];
  if (node.rows !== undefined) stats.push(["Rows", node.rows.toLocaleString()]);
  if (node.timeMs !== undefined) {
    stats.push(["Compute", `${formatTime(node.timeMs)} (${((node.share ?? 0) * 100).toFixed(1)}%)`]);
  }
  if (wallMs !== undefined) stats.push(["Wall", formatTime(wallMs)]);
  if (stats.length === 0) return null;
  return (
    <dl className="mb-3 grid grid-cols-[auto_1fr] gap-x-4 gap-y-1 text-xs">
      {stats.map(([label, value]) => (
        <React.Fragment key={label}>
          <dt className="text-muted-foreground">{label}</dt>
          <dd className="font-medium tabular-nums">{value}</dd>
        </React.Fragment>
      ))}
    </dl>
  );
}
