/** Parsing, formatting and graph layout of an EXPLAIN plan. */

import { formatBytes } from "@/lib/format";

export interface RawNode {
  [key: string]: unknown;
  "Node Type"?: string;
  Plans?: unknown[];
}

/** Fields that the views show in their own way, not as a key and a value. */
const SPECIAL_KEYS = new Set([
  "Node Type",
  "Plans",
  "Actual Rows",
  "Actual Total Time",
  "Details",
  "Extras",
]);

/** Finds the top plan node within the explain response. */
export function extractRoot(plan: unknown): RawNode | null {
  let obj: unknown = plan;
  if (Array.isArray(plan) && plan.length > 0) obj = plan[0];
  if (obj && typeof obj === "object" && "Plan" in obj) {
    obj = (obj as Record<string, unknown>).Plan;
  }
  return obj && typeof obj === "object" ? (obj as RawNode) : null;
}

export function nodeType(node: RawNode): string {
  return typeof node["Node Type"] === "string" ? node["Node Type"] : "Node";
}

export function childPlans(node: RawNode): RawNode[] {
  return Array.isArray(node.Plans) ? (node.Plans as RawNode[]) : [];
}

/** The descriptive fields of a node, such as `Sort Key` or `Output`. */
export function otherFields(node: RawNode): [string, unknown][] {
  return Object.entries(node).filter(([k]) => !SPECIAL_KEYS.has(k));
}

/**
 * Wall-clock time (ms) of a node, derived from its `Extras` start/end epoch-ns
 * timestamps. Returns undefined when the timestamps are absent or unusable.
 */
export function wallTimeMs(extras: unknown): number | undefined {
  if (!extras || typeof extras !== "object") return undefined;
  const e = extras as Record<string, unknown>;
  const start = Number(e.start_timestamp);
  const end = Number(e.end_timestamp);
  if (!Number.isFinite(start) || !Number.isFinite(end) || end < start) return undefined;
  return (end - start) / 1_000_000;
}

/**
 * Formats an "Actual Total Time" value (milliseconds) as a compact label,
 * adapting the unit so sub-millisecond times don't collapse to "0.000 ms".
 * Note this is the operator's compute time; scan operators report ~0 here and
 * record their I/O cost under `Extras` (`time_elapsed_*`).
 */
export function formatTime(value: unknown): string {
  const n = Number(value);
  if (!Number.isFinite(n)) return `${formatValue(value)} ms`;
  if (n === 0) return "0 ms";
  if (n >= 1000) return `${(n / 1000).toFixed(2)} s`;
  if (n >= 1) return `${n.toFixed(2)} ms`;
  if (n >= 0.001) return `${(n * 1000).toFixed(1)} µs`;
  return `${Math.round(n * 1_000_000)} ns`;
}

export function formatValue(value: unknown): string {
  if (value === null || value === undefined) return "—";
  if (Array.isArray(value)) return value.map((v) => formatValue(v)).join(", ");
  if (typeof value === "object") {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}

/** Turns a snake_case metric key into a readable label. */
export function humanizeKey(key: string): string {
  const s = key.replace(/_/g, " ");
  return s.charAt(0).toUpperCase() + s.slice(1);
}

/** Formats a metric value using key-name heuristics (time in ns, byte sizes). */
export function formatMetric(key: string, value: unknown): string {
  if (typeof value !== "number" && typeof value !== "bigint") return formatValue(value);
  const n = Number(value);
  if (!Number.isFinite(n)) return formatValue(value);
  if (/bytes/.test(key)) return formatBytes(n);
  if (/time/.test(key)) return formatTime(n / 1_000_000); // values are nanoseconds
  return n.toLocaleString();
}

/** What a part of the query does. Each stage block of the graph has one kind. */
export type StageKind = "read" | "network" | "compute" | "exchange" | "output";

const REMOTE = /^(Virtual|Remote|Erddap|Flight|Adbc|SqlExec)/i;
const WRITE =
  /(Sink|^Insert|^CreateTable|^CreateMaterialized|^ReplaceTable|^Dml|^CopyTo|^Refresh|^CompactTable)/i;
const MOVE = /^(Repartition|CoalescePartitions|SortPreservingMerge|Broadcast)/i;

/** The stage kind of an operator. A source is a leaf of the plan. */
export function stageKind(type: string, isLeaf: boolean): StageKind {
  if (REMOTE.test(type)) return "network";
  if (WRITE.test(type)) return "output";
  if (MOVE.test(type)) return "exchange";
  return isLeaf ? "read" : "compute";
}

export const NODE_WIDTH = 200;
export const NODE_HEIGHT = 58;
/** Space between two operators of one block. It holds the row label. */
const GAP_X = 84;
/** Space between two rows. It holds the border and the title of a block. */
const GAP_Y = 52;
const STAGE_PAD = 12;
const STAGE_HEADER = 26;
/** Space between two blocks, without their padding. */
const STAGE_GAP = 84;
const PADDING = 16;
/** A slow operator takes at least this fraction of the compute time. */
const SLOW_SHARE = 0.25;
/** Below this time an operator is never slow, whatever its share is. */
const SLOW_MIN_MS = 1;
const MIN_LINK = 2;
const MAX_LINK = 36;
/** The part of a card edge, in pixels, that the incoming links can use. */
const LINK_SPAN = NODE_HEIGHT - 12;

export interface PlanGraphNode {
  id: number;
  raw: RawNode;
  type: string;
  summary: string;
  stage: number;
  rows?: number;
  timeMs?: number;
  /** Fraction of the compute time of the whole plan, 0 to 1. */
  share?: number;
  /** True when the operator takes a large part of the compute time. */
  slow: boolean;
  x: number;
  y: number;
}

/** The rows that flow from a child, right to its parent. */
export interface PlanGraphLink {
  from: number;
  to: number;
  rows?: number;
  width: number;
  fromX: number;
  fromY: number;
  toX: number;
  toY: number;
}

/** A block around connected operators of one kind. */
export interface PlanGraphStage {
  id: number;
  kind: StageKind;
  /** Fraction of the compute time of the whole plan, when there are metrics. */
  share?: number;
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface PlanGraphLayout {
  nodes: PlanGraphNode[];
  links: PlanGraphLink[];
  stages: PlanGraphStage[];
  width: number;
  height: number;
  /** True when the plan comes from EXPLAIN ANALYZE. */
  hasMetrics: boolean;
}

function toNumber(value: unknown): number | undefined {
  if (value === null || value === undefined) return undefined;
  const n = Number(value);
  return Number.isFinite(n) ? n : undefined;
}

/** One line that says what the operator does. */
function summarize(node: RawNode, type: string): string {
  if (typeof node.Details === "string") {
    const colon = node.Details.indexOf(":");
    const head = node.Details.slice(0, colon);
    return colon > 0 && type.startsWith(head) ? node.Details.slice(colon + 1).trim() : node.Details;
  }
  for (const [key, value] of otherFields(node)) {
    if (key === "Output") continue;
    const text = formatValue(value).trim();
    if (text && text !== "—") return text;
  }
  return "";
}

/** Puts a "Result" card after a plan that returns its rows to the client. */
function withResult(root: RawNode): RawNode {
  if (stageKind(nodeType(root), false) === "output") return root;
  const result: RawNode = { "Node Type": "Result", Plans: [root] };
  if (root["Actual Rows"] !== undefined) result["Actual Rows"] = root["Actual Rows"];
  return result;
}

/**
 * Places the plan from left to right: the data sources first, the result last.
 *
 * Connected operators of one kind share a block. All blocks that are the same
 * number of blocks away from the result share a column. A leaf takes the next
 * free row, and a parent sits at the middle of its children. So cards and blocks
 * never overlap. Link width is linear in the row count.
 */
export function layoutPlan(root: RawNode): PlanGraphLayout {
  const nodes: PlanGraphNode[] = [];
  const children = new Map<number, number[]>();
  const kinds: StageKind[] = [];
  /** The column of each block, counted from the result. */
  const stageColumn: number[] = [];
  /** How many operators each column holds side by side. */
  const columnSize: number[] = [];
  /** The place of each node in its column, counted from the result. */
  const offsets: number[] = [];
  let nextY = PADDING + STAGE_HEADER;

  function place(raw: RawNode, parentStage: number, parentOffset: number): PlanGraphNode {
    const type = nodeType(raw);
    const plans = childPlans(raw);
    const kind = parentStage < 0 && type === "Result" ? "output" : stageKind(type, plans.length === 0);
    const joins = parentStage >= 0 && kinds[parentStage] === kind;
    const stage = joins ? parentStage : kinds.length;
    if (!joins) {
      kinds.push(kind);
      stageColumn.push(parentStage < 0 ? 0 : stageColumn[parentStage]! + 1);
    }
    const offset = joins ? parentOffset + 1 : 0;
    const column = stageColumn[stage]!;
    columnSize[column] = Math.max(columnSize[column] ?? 0, offset + 1);

    const node: PlanGraphNode = {
      id: nodes.length,
      raw,
      type,
      summary: summarize(raw, type),
      stage,
      rows: toNumber(raw["Actual Rows"]),
      timeMs: toNumber(raw["Actual Total Time"]),
      slow: false,
      x: 0,
      y: 0,
    };
    nodes.push(node);
    offsets.push(offset);

    const placed = plans.map((child) => place(child, stage, offset));
    children.set(node.id, placed.map((child) => child.id));
    if (placed.length === 0) {
      node.y = nextY;
      nextY += NODE_HEIGHT + GAP_Y;
    } else {
      node.y = (placed[0]!.y + placed[placed.length - 1]!.y) / 2;
    }
    return node;
  }
  place(withResult(root), -1, 0);

  // The columns count from the result, so the distances start at the right edge.
  const columnStart: number[] = [];
  let width = PADDING + STAGE_PAD;
  for (const size of columnSize) {
    columnStart.push(width);
    width += size * NODE_WIDTH + (size - 1) * GAP_X + STAGE_GAP;
  }
  width += PADDING + STAGE_PAD - STAGE_GAP;
  for (const n of nodes) {
    const fromRight = columnStart[stageColumn[n.stage]!]! + offsets[n.id]! * (NODE_WIDTH + GAP_X);
    n.x = width - fromRight - NODE_WIDTH;
  }

  const totalTime = nodes.reduce((sum, n) => sum + (n.timeMs ?? 0), 0);
  for (const n of nodes) {
    if (n.timeMs === undefined) continue;
    n.share = totalTime > 0 ? n.timeMs / totalTime : 0;
    n.slow = n.share >= SLOW_SHARE && n.timeMs >= SLOW_MIN_MS;
  }

  const stages = kinds.map((kind, id): PlanGraphStage => {
    const members = nodes.filter((n) => n.stage === id);
    const left = Math.min(...members.map((n) => n.x)) - STAGE_PAD;
    const top = Math.min(...members.map((n) => n.y)) - STAGE_HEADER;
    const timed = members.filter((n) => n.share !== undefined);
    return {
      id,
      kind,
      share: timed.length > 0 ? timed.reduce((sum, n) => sum + n.share!, 0) : undefined,
      x: left,
      y: top,
      width: Math.max(...members.map((n) => n.x)) + NODE_WIDTH + STAGE_PAD - left,
      height: Math.max(...members.map((n) => n.y)) + NODE_HEIGHT + STAGE_PAD - top,
    };
  });

  // One scale for the whole plan, so that two links with the same width carry
  // the same number of rows.
  let scale = Infinity;
  for (const ids of children.values()) {
    const rows = ids.map((id) => nodes[id]!.rows ?? 0);
    const largest = rows.reduce((a, b) => Math.max(a, b), 0);
    const total = rows.reduce((a, b) => a + b, 0);
    if (largest > 0) scale = Math.min(scale, MAX_LINK / largest, LINK_SPAN / total);
  }

  const links: PlanGraphLink[] = [];
  for (const [parentId, ids] of children) {
    const parent = nodes[parentId]!;
    const widths = ids.map((id) => {
      const rows = nodes[id]!.rows;
      return rows ? Math.max(MIN_LINK, rows * scale) : MIN_LINK;
    });
    const total = widths.reduce((a, b) => a + b, 0);
    const gap = ids.length > 1 ? Math.min(8, (LINK_SPAN - total) / (ids.length - 1)) : 0;
    let edge = parent.y + NODE_HEIGHT / 2 - (total + gap * (ids.length - 1)) / 2;
    ids.forEach((id, i) => {
      const child = nodes[id]!;
      const linkWidth = widths[i]!;
      links.push({
        from: id,
        to: parentId,
        rows: child.rows,
        width: linkWidth,
        fromX: child.x + NODE_WIDTH,
        fromY: child.y + NODE_HEIGHT / 2,
        toX: parent.x,
        toY: edge + linkWidth / 2,
      });
      edge += linkWidth + gap;
    });
  }

  return {
    nodes,
    links,
    stages,
    width,
    height: nextY - GAP_Y + STAGE_PAD + PADDING,
    hasMetrics: nodes.some((n) => n.rows !== undefined || n.timeMs !== undefined),
  };
}
