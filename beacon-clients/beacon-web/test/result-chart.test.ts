import { describe, expect, it } from "vitest";

import { firstRows, type ArrowResult, type ResultColumn } from "../src/lib/arrow-result";
import {
  MAX_BARS,
  ROW_NUMBER,
  buildChart,
  formatTime,
  formatValue,
  nearestByX,
  numberTicks,
  suggestChart,
  timeTicks,
} from "../src/lib/result-chart";

const text = (name: string): ResultColumn => ({
  name,
  type: "Utf8",
  numeric: false,
  timestamp: false,
});
const number = (name: string): ResultColumn => ({
  name,
  type: "Float64",
  numeric: true,
  timestamp: false,
});
const time = (name: string): ResultColumn => ({
  name,
  type: "Timestamp<MICROSECOND>",
  numeric: false,
  timestamp: true,
});

function resultOf(...data: [ResultColumn, unknown[]][]): ArrowResult {
  const numRows = data[0]![1].length;
  const vectors = data.map(([, values]) => ({ get: (i: number) => values[i] }));
  return {
    columns: data.map(([column]) => column),
    chunks: [{ offset: 0, numRows, vectors: vectors as never }],
    numRows,
  };
}

const range = (n: number) => Array.from({ length: n }, (_, i) => i);

describe("suggestChart", () => {
  it("draws a line over time", () => {
    const result = resultOf([number("temp"), [1, 2]], [time("time"), [0, 1]]);
    expect(suggestChart(result)).toEqual({ kind: "line", x: 1, ys: [0], yDown: false });
  });

  it("draws bars for a few named rows, and not of the position", () => {
    const result = resultOf(
      [text("station"), ["A", "B"]],
      [number("lon"), [1, 2]],
      [number("temp"), [1, 2]],
    );
    expect(suggestChart(result)).toEqual({ kind: "bar", x: 0, ys: [2], yDown: false });
  });

  it("draws positions and depth profiles as points", () => {
    const position = resultOf([number("latitude"), [1, 2]], [number("longitude"), [3, 4]]);
    expect(suggestChart(position)).toMatchObject({ kind: "scatter", x: 1, ys: [0] });
    const profile = resultOf([number("depth_m"), [0, 10]], [number("temp"), [9, 8]]);
    expect(suggestChart(profile)).toEqual({ kind: "scatter", x: 1, ys: [0], yDown: true });
  });

  it("uses the row number for one column, and nothing without numbers", () => {
    expect(suggestChart(resultOf([number("n"), [5]]))).toMatchObject({ x: ROW_NUMBER, ys: [0] });
    expect(suggestChart(resultOf([text("s"), ["a"]]))).toBeNull();
  });
});

describe("buildChart", () => {
  it("puts a line in x order, keeps gaps and leaves out rows without x", () => {
    const result = resultOf(
      [number("x"), [3n, 1n, null, 2n]],
      [number("y"), [30, 10, 99, Number.NaN]],
    );
    const data = buildChart(result, { kind: "line", x: 0, ys: [1], yDown: false });
    expect(data.points.map((point) => [point.x, point.ys[0]])).toEqual([
      [1, 10],
      [2, null],
      [3, 30],
    ]);
    expect(data.xRange).toEqual([1, 3]);
    expect(data.yRange).toEqual([10, 30]);
  });

  it("starts bars at zero and limits their number", () => {
    const result = resultOf([number("n"), range(MAX_BARS + 5).map((i) => i + 10)]);
    const data = buildChart(result, { kind: "bar", x: ROW_NUMBER, ys: [0], yDown: false });
    expect(data.points).toHaveLength(MAX_BARS);
    expect(data.hiddenBars).toBe(5);
    expect(data.bands[0]).toBe("1");
    expect(data.yRange[0]).toBe(0);
  });

  it("gives equal texts one place for points, and each row its own bar", () => {
    const result = resultOf([text("s"), ["A", "B", "A"]], [number("y"), [1, 2, 3]]);
    const config = { x: 0, ys: [1], yDown: false };
    expect(buildChart(result, { ...config, kind: "scatter" }).bands).toEqual(["A", "B"]);
    expect(buildChart(result, { ...config, kind: "bar" }).bands).toEqual(["A", "B", "A"]);
  });

  it("handles a column with only nulls", () => {
    const result = resultOf([number("x"), [1, 2]], [number("y"), [null, null]]);
    const data = buildChart(result, { kind: "line", x: 0, ys: [1], yDown: false });
    expect(data.yRange).toEqual([0, 1]);
  });
});

describe("numberTicks", () => {
  it("covers the range with round values", () => {
    expect(numberTicks([0, 60], 3)).toEqual([0, 20, 40, 60]);
    expect(numberTicks([-1.9, 27.3], 3)).toEqual([-10, 0, 10, 20, 30]);
    expect(numberTicks([0.1, 0.3], 2)).toEqual([0.1, 0.2, 0.3]);
  });

  it("gives one value some space", () => {
    const ticks = numberTicks([5, 5], 4);
    expect(ticks[0]).toBeLessThan(5);
    expect(ticks.at(-1)).toBeGreaterThan(5);
  });
});

describe("timeTicks", () => {
  const utc = (...parts: [number, number, number?, number?]) =>
    Date.UTC(parts[0], parts[1], parts[2] ?? 1, parts[3] ?? 0);

  it("uses clock times, days, months and years", () => {
    const labels = (from: number, to: number) => timeTicks([from, to], 6).map((tick) => tick.label);
    expect(labels(utc(2024, 0, 1, 1), utc(2024, 0, 1, 12))).toEqual(["03:00", "06:00", "09:00", "12:00"]);
    expect(labels(utc(2024, 0, 1), utc(2024, 0, 5))).toEqual(["Jan 1", "Jan 2", "Jan 3", "Jan 4", "Jan 5"]);
    expect(labels(utc(2023, 11, 15), utc(2024, 3, 2))).toEqual(["Jan 2024", "Feb 2024", "Mar 2024", "Apr 2024"]);
    expect(labels(utc(1950, 0), utc(2020, 0))).toEqual(["1960", "1980", "2000", "2020"]);
  });

  it("stays within the limit and the range for each span", () => {
    for (let span = 1000; span < 1e14; span *= 3) {
      const min = utc(1990, 4, 3, 7);
      const ticks = timeTicks([min, min + span], 5);
      expect(ticks.length).toBeGreaterThan(0);
      expect(ticks.length).toBeLessThanOrEqual(6);
      for (const tick of ticks) {
        expect(tick.at).toBeGreaterThanOrEqual(min);
        expect(tick.at).toBeLessThanOrEqual(min + span);
      }
    }
  });
});

describe("the texts", () => {
  it("leave out zero parts and extra digits", () => {
    expect(formatTime(Date.UTC(2024, 4, 1))).toBe("2024-05-01");
    expect(formatTime(Date.UTC(2024, 4, 1, 12, 30))).toBe("2024-05-01 12:30");
    expect(formatValue(12.3456789)).toBe("12.3457");
    expect(formatValue(1234567)).toBe("1,234,567");
  });
});

describe("nearestByX", () => {
  it("finds the nearest point", () => {
    const points = [0, 10, 20].map((x, row) => ({ row, x, ys: [1] }));
    expect([-5, 4, 6, 100].map((x) => nearestByX(points, x))).toEqual([0, 0, 1, 2]);
    expect(nearestByX([], 1)).toBeNull();
  });
});

describe("firstRows", () => {
  it("keeps whole chunks and cuts the last one", () => {
    const chunk = (offset: number) => ({ offset, numRows: 3, vectors: [] });
    const result = { columns: [], chunks: [chunk(0), chunk(3), chunk(6)], numRows: 9 };
    const cut = firstRows(result, 4);
    expect(cut.numRows).toBe(4);
    expect(cut.chunks.map((c) => c.numRows)).toEqual([3, 1]);
    expect(firstRows(result, 9)).toBe(result);
  });
});
