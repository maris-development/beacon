import { describe, expect, it } from "vitest";

import {
  NODE_HEIGHT,
  NODE_WIDTH,
  extractRoot,
  layoutPlan,
  stageKind,
  type PlanGraphStage,
  type RawNode,
} from "../src/lib/plan";

function node(type: string, rows: number | undefined, time: number | undefined, plans: RawNode[] = []): RawNode {
  const raw: RawNode = { "Node Type": type, Details: `${type}: detail of ${type}`, Plans: plans };
  if (rows !== undefined) raw["Actual Rows"] = rows;
  if (time !== undefined) raw["Actual Total Time"] = time;
  return raw;
}

const JOIN = node("Join", 50, 1, [node("Big", 1000, 6), node("Small", 1, 3)]);

function overlap(a: PlanGraphStage, b: PlanGraphStage): boolean {
  return a.x < b.x + b.width && b.x < a.x + a.width && a.y < b.y + b.height && b.y < a.y + a.height;
}

describe("extractRoot", () => {
  it("unwraps the explain response", () => {
    expect(extractRoot([{ Plan: JOIN }])).toBe(JOIN);
    expect(extractRoot(null)).toBeNull();
    expect(extractRoot([])).not.toHaveProperty("Node Type");
  });
});

describe("stageKind", () => {
  it("groups the operators", () => {
    expect(stageKind("DataSourceExec", true)).toBe("read");
    expect(stageKind("FilterExec", false)).toBe("compute");
    expect(stageKind("SortExec(TopK)", false)).toBe("compute");
    expect(stageKind("RepartitionExec", false)).toBe("exchange");
    expect(stageKind("SortPreservingMergeExec", false)).toBe("exchange");
    expect(stageKind("ErddapExec", true)).toBe("network");
    expect(stageKind("VirtualExecutionPlan", true)).toBe("network");
    expect(stageKind("DataSinkExec", false)).toBe("output");
    expect(stageKind("CreateTableExec", false)).toBe("output");
  });
});

describe("layoutPlan", () => {
  it("goes from the sources on the left to the result on the right", () => {
    const { nodes, width, height } = layoutPlan(JOIN);
    const [result, join, big, small] = nodes;
    expect(nodes.map((n) => n.type)).toEqual(["Result", "Join", "Big", "Small"]);
    expect(big!.x + NODE_WIDTH).toBeLessThan(join!.x);
    expect(join!.x + NODE_WIDTH).toBeLessThan(result!.x);
    expect(big!.x).toBe(small!.x);
    expect(small!.y - big!.y).toBeGreaterThan(NODE_HEIGHT);
    expect(join!.y).toBe((big!.y + small!.y) / 2);
    expect(big!.x).toBeGreaterThan(0);
    expect(width).toBeGreaterThan(result!.x + NODE_WIDTH);
    expect(height).toBeGreaterThan(small!.y + NODE_HEIGHT);
  });

  it("adds no result card to a plan that writes its rows", () => {
    const { nodes, stages } = layoutPlan(node("DataSinkExec", 1, 1, [node("Scan", 9, 1)]));
    expect(nodes.map((n) => n.type)).toEqual(["DataSinkExec", "Scan"]);
    expect(stages.map((s) => s.kind)).toEqual(["output", "read"]);
  });

  it("puts connected operators of one kind in one block", () => {
    const plan = node("SortExec", 5, 1, [
      node("FilterExec", 5, 1, [node("RepartitionExec", 9, 0, [node("ScanExec", 9, 2)])]),
    ]);
    const { stages, nodes } = layoutPlan(plan);
    expect(stages.map((s) => s.kind)).toEqual(["output", "compute", "exchange", "read"]);
    expect(stages[1]!.share).toBe(0.5);
    for (const n of nodes) {
      const stage = stages[n.stage]!;
      expect(n.x).toBeGreaterThanOrEqual(stage.x);
      expect(n.x + NODE_WIDTH).toBeLessThanOrEqual(stage.x + stage.width);
      expect(n.y).toBeGreaterThan(stage.y);
      expect(n.y + NODE_HEIGHT).toBeLessThanOrEqual(stage.y + stage.height);
    }
  });

  it("never overlaps the blocks of uneven branches", () => {
    const scan = () => node("ScanExec", 9, 1);
    const plan = node("JoinExec", 9, 1, [
      node("FilterExec", 9, 1, [node("ProjectionExec", 9, 1, [scan()])]),
      node("RepartitionExec", 9, 1, [
        node("JoinExec", 9, 1, [scan(), node("RepartitionExec", 9, 1, [scan()])]),
      ]),
      scan(),
    ]);
    const { stages } = layoutPlan(plan);
    for (const a of stages) {
      for (const b of stages) {
        if (a.id < b.id) expect(overlap(a, b)).toBe(false);
      }
    }
  });

  it("scales link width with the rows and keeps a small link visible", () => {
    const { links } = layoutPlan(JOIN);
    const big = links.find((l) => l.rows === 1000)!;
    expect(big.width).toBe(36);
    expect(links.find((l) => l.rows === 1)!.width).toBe(2);
  });

  it("gives each node its share of the compute time", () => {
    const [result, ...rest] = layoutPlan(JOIN).nodes;
    expect(rest.map((n) => n.share)).toEqual([0.1, 0.6, 0.3]);
    expect(result!.share).toBeUndefined();
    expect(result!.rows).toBe(50);
  });

  it("marks the operators that take a large part of the time", () => {
    const slow = layoutPlan(JOIN).nodes.filter((n) => n.slow);
    expect(slow.map((n) => n.type)).toEqual(["Big", "Small"]);
  });

  it("marks no operator of a very fast plan", () => {
    const { nodes } = layoutPlan(node("A", 1, 0.1, [node("B", 1, 0.9)]));
    expect(nodes.some((n) => n.slow)).toBe(false);
  });

  it("draws a plan without metrics", () => {
    const { nodes, links, stages, hasMetrics } = layoutPlan(
      node("Limit", undefined, undefined, [node("Scan", undefined, undefined)]),
    );
    expect(hasMetrics).toBe(false);
    expect(nodes[1]!.share).toBeUndefined();
    expect(stages[1]!.share).toBeUndefined();
    expect(links[0]!.width).toBe(2);
  });

  it("handles zero rows and zero time", () => {
    const { nodes, links } = layoutPlan(node("A", 0, 0, [node("B", 0, 0)]));
    expect(nodes[1]!.share).toBe(0);
    expect(links[0]!.width).toBe(2);
  });

  it("keeps the links of a wide union inside the parent card", () => {
    const scans = Array.from({ length: 200 }, (_, i) => node(`Scan${i}`, 100, 1));
    const { nodes, links } = layoutPlan(node("Union", 20000, 1, scans));
    const top = nodes[1]!.y;
    for (const link of links.filter((l) => l.to === 1)) {
      expect(link.toY).toBeGreaterThanOrEqual(top);
      expect(link.toY).toBeLessThanOrEqual(top + NODE_HEIGHT);
    }
  });

  it("removes the repeated type from the summary", () => {
    expect(layoutPlan(JOIN).nodes[1]!.summary).toBe("detail of Join");
    const logical: RawNode = { "Node Type": "TableScan", "Relation Name": "stations", Output: ["a"] };
    expect(layoutPlan(logical).nodes[1]!.summary).toBe("stations");
  });
});
