import * as React from "react";
import { Plus, X } from "lucide-react";

import type { ArrowResult, ResultColumn } from "@/lib/arrow-result";
import { formatCompact } from "@/lib/format";
import {
  MAX_BARS,
  MAX_SERIES,
  ROW_NUMBER,
  buildChart,
  formatTime,
  formatValue,
  nearestByX,
  numberColumns,
  numberTicks,
  suggestChart,
  timeTicks,
  type ChartConfig,
  type ChartData,
  type ChartKind,
} from "@/lib/result-chart";
import { useSize, type Size } from "@/lib/use-size";
import { barPath } from "@/components/time-chart";
import { Button } from "@/components/ui/button";
import { NativeSelect } from "@/components/ui/native-select";
import { Segmented } from "@/components/ui/segmented";

const KINDS: readonly { value: ChartKind; label: string }[] = [
  { value: "line", label: "Line" },
  { value: "bar", label: "Bar" },
  { value: "scatter", label: "Scatter" },
];

const COLORS = ["hsl(var(--series-1))", "hsl(var(--series-2))", "hsl(var(--series-3))"];
/** A longer list makes the browser slow. */
const MAX_OPTIONS = 1000;

interface ResultChartProps {
  result: ArrowResult;
  /** The choice of the user, or null for a chart that fits the columns. */
  config: ChartConfig | null;
  onConfigChange: (config: ChartConfig) => void;
}

/** A chart of the loaded rows, with the choice of its columns. */
export function ResultChart({ result, config, onConfigChange }: ResultChartProps) {
  const shown = React.useMemo(() => config ?? suggestChart(result), [config, result]);
  const data = React.useMemo(() => shown && buildChart(result, shown), [result, shown]);

  if (!shown || !data) {
    return (
      <div className="flex h-full items-center justify-center p-6 text-sm text-muted-foreground">
        {result.numRows === 0 ? "Query returned no rows." : "A chart needs a column with numbers."}
      </div>
    );
  }
  return (
    <div className="flex h-full min-h-0 flex-col">
      <ChartControls result={result} config={shown} onChange={onConfigChange} />
      {data.hiddenBars > 0 && (
        <p className="px-4 pt-2 text-xs text-muted-foreground">
          The chart shows the first {MAX_BARS} bars. Use GROUP BY or a line for more rows.
        </p>
      )}
      <Plot data={data} config={shown} columns={result.columns} />
    </div>
  );
}

interface ChartControlsProps {
  result: ArrowResult;
  config: ChartConfig;
  onChange: (config: ChartConfig) => void;
}

function ChartControls({ result, config, onChange }: ChartControlsProps) {
  const { columns } = result;
  const numbers = React.useMemo(() => numberColumns(result), [result]);
  const unused = numbers.find((i) => i !== config.x && !config.ys.includes(i));

  function setSeries(position: number, column: number) {
    onChange({ ...config, ys: config.ys.map((y, i) => (i === position ? column : y)) });
  }

  return (
    <div className="flex shrink-0 flex-wrap items-center gap-x-4 gap-y-2 border-b px-4 py-1.5 text-xs">
      <Segmented
        label="Chart type"
        value={config.kind}
        options={KINDS}
        onChange={(kind) => onChange({ ...config, kind })}
      />
      <label className="flex items-center gap-1.5 text-muted-foreground">
        X
        <ColumnSelect
          value={config.x}
          columns={columns}
          choices={columns.map((_, i) => i)}
          rowNumber
          onChange={(x) => onChange({ ...config, x })}
        />
      </label>
      <div className="flex flex-wrap items-center gap-1.5 text-muted-foreground">
        Y
        {config.ys.map((y, i) => (
          <span key={i} className="flex items-center gap-1">
            {config.ys.length > 1 && (
              <span className="h-2 w-2 shrink-0 rounded-sm" style={{ background: COLORS[i] }} />
            )}
            <ColumnSelect
              label={`Y column ${i + 1}`}
              value={y}
              columns={columns}
              choices={numbers}
              onChange={(column) => setSeries(i, column)}
            />
            {config.ys.length > 1 && (
              <button
                type="button"
                aria-label={`Remove ${columns[y]?.name}`}
                onClick={() => onChange({ ...config, ys: config.ys.filter((_, at) => at !== i) })}
                className="rounded p-0.5 outline-none hover:bg-accent hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring"
              >
                <X className="h-3.5 w-3.5" />
              </button>
            )}
          </span>
        ))}
        {config.ys.length < MAX_SERIES && unused !== undefined && (
          <Button
            variant="ghost"
            size="sm"
            onClick={() => onChange({ ...config, ys: [...config.ys, unused] })}
          >
            <Plus /> Add
          </Button>
        )}
      </div>
      {config.kind !== "bar" && (
        <label className="flex items-center gap-1.5 text-muted-foreground" title="Use it for a depth">
          <input
            type="checkbox"
            className="accent-primary"
            checked={config.yDown}
            onChange={(event) => onChange({ ...config, yDown: event.target.checked })}
          />
          Y goes down
        </label>
      )}
    </div>
  );
}

interface ColumnSelectProps {
  label?: string;
  value: number;
  columns: readonly ResultColumn[];
  choices: number[];
  rowNumber?: boolean;
  onChange: (column: number) => void;
}

function ColumnSelect({ label, value, columns, choices, rowNumber, onChange }: ColumnSelectProps) {
  const listed = choices.slice(0, MAX_OPTIONS);
  if (value !== ROW_NUMBER && !listed.includes(value)) listed.push(value);
  return (
    <NativeSelect
      aria-label={label}
      value={value}
      onChange={(event) => onChange(Number(event.target.value))}
      className="h-7 w-auto max-w-[12rem] truncate text-xs text-foreground"
    >
      {rowNumber && <option value={ROW_NUMBER}>Row number</option>}
      {listed.map((i) => (
        <option key={i} value={i}>
          {columns[i]!.name}
        </option>
      ))}
      {choices.length > listed.length && (
        <option disabled>Select fewer columns in the query to see the rest</option>
      )}
    </NativeSelect>
  );
}

const TOP = 16;
const RIGHT = 20;
const BOTTOM = 40;
const LABEL_HEIGHT = 44;
const LABEL_WIDTH = 88;
const CHAR_WIDTH = 6.4;
const MAX_BAR = 32;
/** The distance in pixels at which a point reacts to the pointer. */
const REACH = 24;

/** Converts values to pixels. */
interface Scales {
  left: number;
  right: number;
  bottom: number;
  x: (value: number) => number;
  y: (value: number) => number;
  /** The value under a pixel. */
  xAt: (pixel: number) => number;
  xTicks: { at: number; label: string }[];
  yTicks: { at: number; label: string }[];
}

function numberLabels(ticks: number[]): { at: number; label: string }[] {
  const large = Math.max(...ticks.map(Math.abs)) >= 100_000;
  let labels = ticks.map(large ? formatCompact : formatValue);
  if (new Set(labels).size < ticks.length) labels = ticks.map(formatValue);
  return ticks.map((at, i) => ({ at, label: labels[i]! }));
}

function bandTicks(bands: string[], width: number): { at: number; label: string }[] {
  const every = Math.max(1, Math.ceil((bands.length * LABEL_WIDTH) / Math.max(1, width)));
  const room = Math.floor(LABEL_WIDTH / CHAR_WIDTH);
  return bands
    .map((band, at) => ({ at, label: band.length > room ? `${band.slice(0, room - 1)}…` : band }))
    .filter((tick) => tick.at % every === 0);
}

function scalesOf(data: ChartData, config: ChartConfig, { width, height }: Size): Scales {
  const bottom = height - BOTTOM;
  const yTicks = numberLabels(
    numberTicks(data.yRange, Math.max(2, Math.floor((bottom - TOP) / LABEL_HEIGHT))),
  );
  const left = 28 + Math.max(...yTicks.map((tick) => tick.label.length)) * CHAR_WIDTH;
  const right = width - RIGHT;
  const room = Math.max(1, Math.floor((right - left) / LABEL_WIDTH));

  let [xMin, xMax] = data.xRange;
  let xTicks: Scales["xTicks"];
  if (data.xKind === "band") {
    xTicks = bandTicks(data.bands, right - left);
  } else if (data.xKind === "time") {
    if (xMin === xMax) [xMin, xMax] = [xMin - 1000, xMax + 1000];
    xTicks = timeTicks([xMin, xMax], room);
  } else {
    xTicks = numberLabels(numberTicks([xMin, xMax], room));
    [xMin, xMax] = [xTicks[0]!.at, xTicks[xTicks.length - 1]!.at];
  }

  const yMin = yTicks[0]!.at;
  const ySpan = yTicks[yTicks.length - 1]!.at - yMin;
  const down = config.yDown && config.kind !== "bar";
  return {
    left,
    right,
    bottom,
    xTicks,
    yTicks,
    x: (value) => left + ((value - xMin) / (xMax - xMin)) * (right - left),
    y: (value) => {
      const part = (value - yMin) / ySpan;
      return down ? TOP + part * (bottom - TOP) : bottom - part * (bottom - TOP);
    },
    xAt: (pixel) => xMin + ((pixel - left) / (right - left)) * (xMax - xMin),
  };
}

interface Hover {
  /** The position in `data.points`. */
  point: number;
  /** The series under the pointer, for a scatter chart. */
  series: number | null;
}

/** The nearest point within {@link REACH}, measured in both directions. */
function nearestPoint(data: ChartData, scales: Scales, x: number, y: number): Hover | null {
  let best: Hover | null = null;
  let bestDistance = REACH * REACH;
  data.points.forEach((point, index) => {
    const dx = scales.x(point.x) - x;
    if (Math.abs(dx) > REACH) return;
    point.ys.forEach((value, series) => {
      if (value === null) return;
      const distance = dx * dx + (scales.y(value) - y) ** 2;
      if (distance <= bestDistance) {
        bestDistance = distance;
        best = { point: index, series };
      }
    });
  });
  return best;
}

interface PlotProps {
  data: ChartData;
  config: ChartConfig;
  columns: readonly ResultColumn[];
}

function Plot({ data, config, columns }: PlotProps) {
  const [ref, size] = useSize();
  const [hover, setHover] = React.useState<Hover | null>(null);
  React.useEffect(() => setHover(null), [data]);

  const ready = size.width > 120 && size.height > 90;
  const scales = React.useMemo(
    () => (ready ? scalesOf(data, config, size) : null),
    [ready, data, config, size],
  );
  const names = config.ys.map((y) => columns[y]?.name ?? "");
  const xName = columns[config.x]?.name ?? "Row number";

  function handleMove(event: React.PointerEvent<SVGSVGElement>) {
    if (!scales) return;
    const box = event.currentTarget.getBoundingClientRect();
    const [x, y] = [event.clientX - box.left, event.clientY - box.top];
    if (config.kind === "scatter" || data.xKind === "band") {
      if (config.kind !== "bar") {
        setHover(nearestPoint(data, scales, x, y));
        return;
      }
      const index = Math.round(scales.xAt(x));
      setHover(index >= 0 && index < data.points.length ? { point: index, series: null } : null);
      return;
    }
    const index = x < scales.left || x > scales.right ? null : nearestByX(data.points, scales.xAt(x));
    setHover(index === null ? null : { point: index, series: null });
  }

  // For one render after a change of the data, `hover` can be from the old data.
  const point = hover ? data.points[hover.point] : undefined;
  return (
    <div ref={ref} className="relative min-h-[10rem] flex-1 overflow-hidden">
      {scales && (
        <svg
          width={size.width}
          height={size.height}
          className="absolute inset-0"
          role="img"
          aria-label={`${config.kind} chart of ${names.join(", ")} by ${xName}. The table view has the values.`}
          onPointerMove={handleMove}
          onPointerLeave={() => setHover(null)}
        >
          <Axes scales={scales} xName={xName} yName={names.length === 1 ? names[0]! : ""} />
          {point && hover?.series == null && (
            <line
              x1={scales.x(point.x)}
              x2={scales.x(point.x)}
              y1={TOP}
              y2={scales.bottom}
              className="stroke-muted-foreground/60"
            />
          )}
          <Marks data={data} kind={config.kind} scales={scales} />
          {point &&
            config.kind !== "bar" &&
            point.ys.map(
              (value, i) =>
                value !== null &&
                (hover?.series == null || hover.series === i) && (
                  <circle
                    key={i}
                    cx={scales.x(point.x)}
                    cy={scales.y(value)}
                    r={5}
                    fill={COLORS[i]}
                    strokeWidth={2}
                    className="stroke-card"
                  />
                ),
            )}
        </svg>
      )}
      {scales && point && (
        <div
          className="pointer-events-none absolute z-10 max-w-[20rem] rounded-md border bg-popover px-2.5 py-1.5 text-xs text-popover-foreground shadow-md"
          style={{
            top: TOP,
            ...(scales.x(point.x) < size.width / 2
              ? { left: scales.x(point.x) + 14 }
              : { right: size.width - scales.x(point.x) + 14 }),
          }}
        >
          <div className="truncate text-muted-foreground">
            {xName}: {xLabel(data, point.x)}
          </div>
          {point.ys.map((value, i) => (
            <div key={i} className="flex items-center gap-1.5">
              <span className="h-2 w-2 shrink-0 rounded-sm" style={{ background: COLORS[i] }} />
              <span className="font-semibold tabular-nums">
                {value === null ? "—" : formatValue(value)}
              </span>
              <span className="truncate text-muted-foreground">{names[i]}</span>
            </div>
          ))}
          <div className="text-muted-foreground">Row {(point.row + 1).toLocaleString("en-US")}</div>
        </div>
      )}
    </div>
  );
}

function xLabel(data: ChartData, x: number): string {
  if (data.xKind === "band") return data.bands[x] ?? "";
  return data.xKind === "time" ? formatTime(x) : formatValue(x);
}

/** Memoized with the marks, so a move of the pointer does not draw them again. */
const Axes = React.memo(function Axes({
  scales,
  xName,
  yName,
}: {
  scales: Scales;
  xName: string;
  yName: string;
}) {
  const { left, right, bottom } = scales;
  const text = "fill-muted-foreground text-[11px] tabular-nums";
  return (
    <>
      {scales.yTicks.map((tick) => (
        <g key={tick.at}>
          <line
            x1={left}
            x2={right}
            y1={scales.y(tick.at)}
            y2={scales.y(tick.at)}
            className="stroke-border"
          />
          <text x={left - 8} y={scales.y(tick.at) + 4} textAnchor="end" className={text}>
            {tick.label}
          </text>
        </g>
      ))}
      {scales.xTicks.map((tick) => (
        <text key={tick.at} x={scales.x(tick.at)} y={bottom + 16} textAnchor="middle" className={text}>
          {tick.label}
        </text>
      ))}
      <text x={(left + right) / 2} y={bottom + 33} textAnchor="middle" className={`${text} font-medium`}>
        {xName}
      </text>
      <text
        transform={`translate(13 ${(TOP + bottom) / 2}) rotate(-90)`}
        textAnchor="middle"
        className={`${text} font-medium`}
      >
        {yName}
      </text>
    </>
  );
});

const Marks = React.memo(function Marks({
  data,
  kind,
  scales,
}: {
  data: ChartData;
  kind: ChartKind;
  scales: Scales;
}) {
  const series = data.points[0]?.ys.map((_, i) => i) ?? [];
  if (kind === "bar") {
    const slot = (scales.right - scales.left) / data.points.length;
    const width = Math.max(1, Math.min(MAX_BAR, (slot * 0.8) / series.length));
    const zero = scales.y(0);
    return (
      <>
        {series.map((i) => {
          const offset = (i - series.length / 2) * width;
          const gap = width > 5 && series.length > 1 ? 1 : 0;
          return (
            <g key={i} fill={COLORS[i]}>
              {data.points.map((point) => {
                const value = point.ys[i];
                if (!value) return null;
                const x = scales.x(point.x) + offset + gap;
                const size = Math.abs(scales.y(value) - zero);
                const inner = width - 2 * gap;
                return value > 0 ? (
                  <path key={point.row} d={barPath(x, zero - size, inner, size)} />
                ) : (
                  <rect key={point.row} x={x} y={zero} width={inner} height={size} />
                );
              })}
            </g>
          );
        })}
      </>
    );
  }
  return (
    <>
      {series.map((i) => {
        const { line, dots } = paths(data, i, scales, kind === "line");
        // One path for all points stays fast with thousands of rows.
        const many = data.points.length > 1000;
        return (
          <g key={i} fill="none" stroke={COLORS[i]} strokeLinecap="round" strokeLinejoin="round">
            {line && <path d={line} strokeWidth={2} />}
            {dots && <path d={dots} strokeWidth={many ? 4 : 7} strokeOpacity={many ? 0.6 : 0.85} />}
          </g>
        );
      })}
    </>
  );
});

/** The line of a series, and the points that no line reaches. */
function paths(data: ChartData, series: number, scales: Scales, connect: boolean) {
  const line: string[] = [];
  const dots: string[] = [];
  const has = (index: number) => data.points[index]?.ys[series] != null;
  data.points.forEach((point, index) => {
    const value = point.ys[series];
    if (value === null || value === undefined) return;
    const at = `${scales.x(point.x).toFixed(1)} ${scales.y(value).toFixed(1)}`;
    const joined = connect && (has(index - 1) || has(index + 1));
    if (joined) line.push(`${has(index - 1) ? "L" : "M"}${at}`);
    else dots.push(`M${at}h0`);
  });
  return { line: line.join(""), dots: dots.join("") };
}
