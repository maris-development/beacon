import * as React from "react";

import { cn } from "@/lib/utils";
import { axisTicks, lineRuns } from "@/lib/dashboard";
import { useSize } from "@/lib/use-size";

export interface ChartSeries {
  label: string;
  values: (number | null)[];
  /** A theme color, e.g. `hsl(var(--primary))`. */
  color: string;
}

interface TimeChartProps {
  title: string;
  kind: "bar" | "line";
  series: ChartSeries[];
  /** One label for each position, for the axis and for the tooltip. */
  labels: string[];
  longLabels: string[];
  format: (value: number) => string;
  /** True for counts, which have no fractions on the axis. */
  whole?: boolean;
  /** The position under the pointer. All charts of a page share it. */
  hover: number | null;
  onHover: (index: number | null) => void;
}

const HEIGHT = 168;
const TOP = 10;
const BOTTOM = 22;
const LEFT = 52;
const RIGHT = 8;
const MAX_BAR = 24;
/** The least space for one label on the time axis. */
const LABEL_SPACE = 76;

/** A bar with a round top and a flat base. */
export function barPath(x: number, y: number, width: number, height: number): string {
  const r = Math.min(4, width / 2, height);
  return `M${x},${y + height}v${-(height - r)}q0,${-r} ${r},${-r}h${width - 2 * r}q${r},0 ${r},${r}v${height - r}z`;
}

/** Bars or lines over time, with a shared hover line and a tooltip. */
export function TimeChart({
  title,
  kind,
  series,
  labels,
  longLabels,
  format,
  whole,
  hover,
  onHover,
}: TimeChartProps) {
  const [ref, { width }] = useSize();
  const largest = Math.max(0, ...series.flatMap((s) => s.values.map((value) => value ?? 0)));
  const ticks = axisTicks(largest, whole);
  const top = ticks[ticks.length - 1]!;
  const plotWidth = Math.max(0, width - LEFT - RIGHT);
  const plotHeight = HEIGHT - TOP - BOTTOM;
  const step = plotWidth / labels.length;
  const centerX = (i: number) => LEFT + step * (i + 0.5);
  const valueY = (value: number) => TOP + plotHeight * (1 - value / top);
  const labelEvery = Math.max(1, Math.ceil(LABEL_SPACE / Math.max(step, 1)));

  function handleMove(event: React.PointerEvent<SVGSVGElement>) {
    const x = event.clientX - event.currentTarget.getBoundingClientRect().left - LEFT;
    const index = Math.floor(x / step);
    onHover(index >= 0 && index < labels.length ? index : null);
  }

  return (
    <div>
      <div className="mb-1 flex items-center gap-3 text-xs">
        <h3 className="font-semibold">{title}</h3>
        {series.length > 1 &&
          series.map((s) => (
            <span key={s.label} className="flex items-center gap-1.5 text-muted-foreground">
              <span className="h-0.5 w-3 rounded-full" style={{ background: s.color }} />
              {s.label}
            </span>
          ))}
      </div>
      <div ref={ref} className="relative" style={{ height: HEIGHT }}>
        {width > 0 && (
          <svg
            width={width}
            height={HEIGHT}
            role="img"
            aria-label={`${title} over time. The table below has the values.`}
            onPointerMove={handleMove}
            onPointerLeave={() => onHover(null)}
          >
            {ticks.map((tick) => (
              <g key={tick}>
                <line
                  x1={LEFT}
                  x2={width - RIGHT}
                  y1={valueY(tick)}
                  y2={valueY(tick)}
                  className="stroke-border"
                />
                <text
                  x={LEFT - 8}
                  y={valueY(tick) + 4}
                  textAnchor="end"
                  className="fill-muted-foreground text-[11px] tabular-nums"
                >
                  {format(tick)}
                </text>
              </g>
            ))}
            {labels.map(
              (label, i) =>
                i % labelEvery === 0 && (
                  <text
                    key={i}
                    x={centerX(i)}
                    y={HEIGHT - 6}
                    textAnchor={i === 0 ? "start" : "middle"}
                    dx={i === 0 ? -step / 2 : 0}
                    className="fill-muted-foreground text-[11px] tabular-nums"
                  >
                    {label}
                  </text>
                ),
            )}
            {hover !== null && (
              <rect
                x={LEFT + step * hover}
                y={TOP}
                width={step}
                height={plotHeight}
                className="fill-accent"
              />
            )}
            {kind === "bar"
              ? series.map((s) => <Bars key={s.label} series={s} step={step} y={valueY} />)
              : series.map((s) => (
                  <Line key={s.label} series={s} x={centerX} y={valueY} hover={hover} />
                ))}
          </svg>
        )}
        {hover !== null && width > 0 && (
          <div
            className={cn(
              "pointer-events-none absolute top-1 z-10 whitespace-nowrap rounded-md border bg-popover px-2.5 py-1.5 text-xs text-popover-foreground shadow-md",
            )}
            style={
              hover < labels.length / 2
                ? { left: centerX(hover) + step / 2 + 6 }
                : { right: width - centerX(hover) + step / 2 + 6 }
            }
          >
            <div className="text-muted-foreground">{longLabels[hover]}</div>
            {series.map((s) => {
              const value = s.values[hover];
              return (
                <div key={s.label} className="flex items-center gap-1.5">
                  <span className="h-2 w-2 rounded-sm" style={{ background: s.color }} />
                  <span className="font-semibold tabular-nums">
                    {value === null || value === undefined ? "—" : format(value)}
                  </span>
                  <span className="text-muted-foreground">{s.label}</span>
                </div>
              );
            })}
          </div>
        )}
      </div>
    </div>
  );
}

function Bars({
  series,
  step,
  y,
}: {
  series: ChartSeries;
  step: number;
  y: (value: number) => number;
}) {
  const width = Math.max(1, Math.min(MAX_BAR, step - 2));
  return (
    <>
      {series.values.map((value, i) => {
        if (!value) return null;
        // A small value next to a large one stays visible.
        const height = Math.max(2, y(0) - y(value));
        const x = LEFT + step * (i + 0.5) - width / 2;
        return <path key={i} d={barPath(x, y(0) - height, width, height)} fill={series.color} />;
      })}
    </>
  );
}

function Line({
  series,
  x,
  y,
  hover,
}: {
  series: ChartSeries;
  x: (index: number) => number;
  y: (value: number) => number;
  hover: number | null;
}) {
  const runs = lineRuns(series.values);
  // A point with empty neighbors has no line, so it gets a dot.
  const dots = runs.filter((run) => run.length === 1).map((run) => run[0]!);
  if (hover !== null && series.values[hover] != null && !dots.includes(hover)) dots.push(hover);
  return (
    <>
      {runs.map((run) => (
        <polyline
          key={run[0]}
          points={run.map((i) => `${x(i)},${y(series.values[i]!)}`).join(" ")}
          fill="none"
          stroke={series.color}
          strokeWidth={2}
          strokeLinejoin="round"
          strokeLinecap="round"
        />
      ))}
      {dots.map((i) => (
        <circle
          key={i}
          cx={x(i)}
          cy={y(series.values[i]!)}
          r={4}
          fill={series.color}
          strokeWidth={2}
          className="stroke-card"
        />
      ))}
    </>
  );
}
