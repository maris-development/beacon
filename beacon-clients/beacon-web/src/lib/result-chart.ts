/** Turns a query result into the points and the axes of a chart. */

import type { ArrowResult, ResultColumn } from "@/lib/arrow-result";
import { cellText, columnValues } from "@/lib/result-grid";

export type ChartKind = "line" | "bar" | "scatter";

/** The x axis of a chart that uses the row number. */
export const ROW_NUMBER = -1;
export const MAX_SERIES = 3;
/** More bars than this are too thin to read. */
export const MAX_BARS = 200;

export interface ChartConfig {
  kind: ChartKind;
  /** A column index, or {@link ROW_NUMBER}. */
  x: number;
  /** One to {@link MAX_SERIES} number columns. */
  ys: number[];
  /** True for an axis that goes down, as for a depth. */
  yDown: boolean;
}

/** `band` has one place for each text value or bar. */
export type AxisKind = "number" | "time" | "band";

export interface ChartPoint {
  /** The row in the result, counted from 0. */
  row: number;
  x: number;
  /** One value for each series. Null leaves a gap. */
  ys: (number | null)[];
}

export interface ChartData {
  xKind: AxisKind;
  /** In the order of the x axis for a line. */
  points: ChartPoint[];
  /** The label of each place on a band axis. */
  bands: string[];
  xRange: [number, number];
  yRange: [number, number];
  /** Bars that the chart leaves out. */
  hiddenBars: number;
}

const DEPTH_NAME = /^(depth|pres|pressure)([^a-z]|$)/i;
const LON_NAME = /^(lon|long|longitude)([^a-z]|$)/i;
const LAT_NAME = /^(lat|latitude)([^a-z]|$)/i;
const MAX_SUGGESTED_BARS = 50;

export function isTime(column: ResultColumn): boolean {
  return column.timestamp || column.type.startsWith("Date");
}

/** The columns that can be a series. */
export function numberColumns(result: ArrowResult): number[] {
  const found: number[] = [];
  result.columns.forEach((column, i) => {
    if (column.numeric) found.push(i);
  });
  return found;
}

/** True for a number column that holds a depth or a pressure. */
export function isDepth(column: ResultColumn | undefined): boolean {
  return column !== undefined && DEPTH_NAME.test(column.name);
}

/** Changes when the result has other columns, and a stored config no longer fits. */
export function columnsKey(result: ArrowResult): string {
  return JSON.stringify(result.columns.map((column) => [column.name, column.type]));
}

/** A first chart that fits the columns, or null without a number column. */
export function suggestChart(result: ArrowResult): ChartConfig | null {
  const { columns } = result;
  const numbers = numberColumns(result);
  if (numbers.length === 0) return null;
  const first = numbers[0]!;

  const time = columns.findIndex(isTime);
  if (time >= 0) return { kind: "line", x: time, ys: [first], yDown: isDepth(columns[first]) };

  const lon = numbers.find((i) => LON_NAME.test(columns[i]!.name));
  const lat = numbers.find((i) => LAT_NAME.test(columns[i]!.name));
  const text = columns.findIndex((column) => !column.numeric);
  if (text >= 0 && result.numRows <= MAX_SUGGESTED_BARS) {
    const measure = numbers.find((i) => i !== lon && i !== lat) ?? first;
    return { kind: "bar", x: text, ys: [measure], yDown: false };
  }
  if (lon !== undefined && lat !== undefined) {
    return { kind: "scatter", x: lon, ys: [lat], yDown: false };
  }
  if (numbers.length === 1) {
    return { kind: "line", x: ROW_NUMBER, ys: [first], yDown: isDepth(columns[first]) };
  }

  // A profile has its depth on the y axis.
  const depth = numbers.find((i) => isDepth(columns[i]));
  if (depth !== undefined) {
    return { kind: "scatter", x: numbers.find((i) => i !== depth)!, ys: [depth], yDown: true };
  }
  const kind = isAscending(columnValues(result, first)) ? "line" : "scatter";
  return { kind, x: first, ys: [numbers[1]!], yDown: false };
}

function isAscending(values: unknown[]): boolean {
  for (let i = 1; i < values.length; i++) {
    if (!(Number(values[i]) > Number(values[i - 1]))) return false;
  }
  return true;
}

/** A finite number, or null for a value that a chart cannot show. */
function toNumber(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  const number = Number(value);
  return Number.isFinite(number) ? number : null;
}

export function buildChart(result: ArrowResult, config: ChartConfig): ChartData {
  const column = result.columns[config.x];
  const xValues = column
    ? columnValues(result, config.x)
    : Array.from({ length: result.numRows }, (_, i) => i + 1);
  const series = config.ys.map((y) => columnValues(result, y));
  const isNumber = !column || column.numeric || isTime(column);
  const xKind: AxisKind =
    config.kind === "bar" || !isNumber ? "band" : column && isTime(column) ? "time" : "number";

  const bands: string[] = [];
  const bandOf = new Map<string, number>();
  const points: ChartPoint[] = [];
  for (let row = 0; row < result.numRows; row++) {
    const ys = series.map((values) => toNumber(values[row]));
    if (config.kind === "bar") {
      if (points.length === MAX_BARS) break;
      bands.push(xText(xValues[row], column));
      points.push({ row, x: row, ys });
    } else if (xKind === "band") {
      const text = xText(xValues[row], column);
      if (!bandOf.has(text)) {
        bandOf.set(text, bands.length);
        bands.push(text);
      }
      points.push({ row, x: bandOf.get(text)!, ys });
    } else {
      const x = toNumber(xValues[row]);
      if (x !== null) points.push({ row, x, ys });
    }
  }
  if (config.kind === "line" && xKind !== "band") points.sort((a, b) => a.x - b.x || a.row - b.row);

  const yRange = rangeOf(points.flatMap((point) => point.ys));
  if (config.kind === "bar") {
    yRange[0] = Math.min(0, yRange[0]);
    yRange[1] = Math.max(0, yRange[1]);
  }
  return {
    xKind,
    points,
    bands,
    xRange: xKind === "band" ? [-0.5, bands.length - 0.5] : rangeOf(points.map((point) => point.x)),
    yRange,
    hiddenBars: config.kind === "bar" ? result.numRows - points.length : 0,
  };
}

function xText(value: unknown, column: ResultColumn | undefined): string {
  if (!column) return String(value);
  if (value === null || value === undefined) return "NULL";
  return isTime(column) ? formatTime(Number(value)) : cellText(value, column);
}

function rangeOf(values: (number | null)[]): [number, number] {
  let min = Infinity;
  let max = -Infinity;
  for (const value of values) {
    if (value === null) continue;
    if (value < min) min = value;
    if (value > max) max = value;
  }
  return min <= max ? [min, max] : [0, 1];
}

/** About `count` round values that cover `range`, from low to high. */
export function numberTicks([low, high]: [number, number], count: number): number[] {
  const pad = low === high ? Math.abs(low) * 0.1 || 1 : 0;
  const [min, max] = [low - pad, high + pad];
  const rough = (max - min) / Math.max(1, count);
  const power = 10 ** Math.floor(Math.log10(rough));
  const step = [1, 2, 5, 10].map((n) => n * power).find((n) => n >= rough * 0.999)!;
  const first = Math.floor(min / step + 1e-9);
  const last = Math.ceil(max / step - 1e-9);
  return Array.from({ length: last - first + 1 }, (_, i) =>
    Number(((first + i) * step).toPrecision(12)),
  );
}

const SECOND = 1000;
const MINUTE = 60 * SECOND;
const HOUR = 60 * MINUTE;
const DAY = 24 * HOUR;
const TIME_STEPS = [
  ...[1, 5, 15, 30].map((n) => n * SECOND),
  ...[1, 5, 15, 30].map((n) => n * MINUTE),
  ...[1, 3, 6, 12].map((n) => n * HOUR),
  ...[1, 2, 7, 14].map((n) => n * DAY),
];
const MONTH_STEPS = [1, 3, 6];

export interface TimeTick {
  at: number;
  label: string;
}

/** At most `count` round UTC times inside `range`. */
export function timeTicks([min, max]: [number, number], count: number): TimeTick[] {
  const span = max - min;
  const limit = Math.max(1, count);
  const step = TIME_STEPS.find((candidate) => span / candidate < limit);
  if (step !== undefined) {
    const ticks: TimeTick[] = [];
    for (let at = Math.ceil(min / step) * step; at <= max; at += step) {
      ticks.push({ at, label: stepLabel(at, step, span) });
    }
    return ticks.length > 0 ? ticks : [{ at: min, label: formatTime(min) }];
  }

  const months = span / (30.4 * DAY);
  let size = MONTH_STEPS.find((candidate) => months / candidate < limit);
  if (size === undefined) {
    const years = numberTicks([0, months / 12], limit);
    size = 12 * Math.max(1, Math.ceil(years[1]! - years[0]!));
  }
  const ticks: TimeTick[] = [];
  const start = new Date(min);
  const firstMonth = start.getUTCFullYear() * 12 + start.getUTCMonth();
  for (let month = Math.ceil(firstMonth / size) * size; ; month += size) {
    const at = new Date(0).setUTCFullYear(Math.floor(month / 12), month % 12, 1);
    if (!(at <= max)) return ticks;
    if (at < min) continue;
    const label =
      size >= 12 ? String(Math.floor(month / 12)) : utc(at, { month: "short", year: "numeric" });
    ticks.push({ at, label });
  }
}

function utc(at: number, options: Intl.DateTimeFormatOptions): string {
  return new Date(at).toLocaleString("en-US", { ...options, timeZone: "UTC" });
}

function stepLabel(at: number, step: number, span: number): string {
  const day = utc(at, { month: "short", day: "numeric" });
  if (step >= DAY) return day;
  const clock = new Date(at).toISOString().slice(11, step < MINUTE ? 19 : 16);
  return span > DAY ? `${day} ${clock}` : clock;
}

/** A UTC time without the parts that are zero, e.g. `2024-05-01 12:30`. */
export function formatTime(at: number): string {
  const date = new Date(at);
  if (Number.isNaN(date.getTime())) return String(at);
  const [day, clock] = date.toISOString().split("T") as [string, string];
  if (at % DAY === 0) return day;
  return `${day} ${clock.slice(0, at % MINUTE === 0 ? 5 : at % SECOND === 0 ? 8 : 12)}`;
}

/** A value with enough digits to read it, e.g. 12.345678 -> "12.3457". */
export function formatValue(value: number): string {
  if (Number.isInteger(value)) return value.toLocaleString("en-US");
  return String(Number(value.toPrecision(6)));
}

/** The point with the nearest x. `points` is in x order. */
export function nearestByX(points: ChartPoint[], x: number): number | null {
  if (points.length === 0) return null;
  let low = 0;
  let high = points.length - 1;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (points[middle]!.x < x) low = middle + 1;
    else high = middle;
  }
  return low > 0 && x - points[low - 1]!.x <= points[low]!.x - x ? low - 1 : low;
}
