import * as React from "react";
import { ArrowDown, ArrowUp, Filter } from "lucide-react";

import { EMPTY_RESULT, type ArrowResult } from "@/lib/arrow-result";
import { copyText } from "@/lib/clipboard";
import {
  barFraction,
  cellText,
  cellValue,
  columnScales,
  nextSort,
  rowOrder,
  typeLabel,
  type GridSort,
} from "@/lib/result-grid";
import { cn } from "@/lib/utils";

interface ResultsGridProps {
  /** The rows to show, in Arrow's columnar form. */
  result?: ArrowResult;
  /** The sort that the headers show. */
  sort?: GridSort | null;
  /** True when the rows do not have the order of `sort` yet. */
  sortHere?: boolean;
  onSortChange?: (sort: GridSort | null) => void;
  /** What a click on a header does. */
  sortHint?: string;
  /** Starts a filter on a column. Without it, the headers have no filter button. */
  onFilter?: (column: number) => void;
  /** The columns with a filter. */
  filtered?: ReadonlySet<number>;
  emptyText?: string;
}

const COPIED_MS = 900;

/**
 * A dense, monospaced grid over an Arrow query result.
 *
 * A number cell has a bar that compares it with the largest value of its
 * column. A click on a header asks for a sort. A click on a cell copies it.
 *
 * Cells are read from the Arrow vectors while rendering, so a streaming query
 * shows each batch as it lands without first decoding it into JS row objects.
 */
export function ResultsGrid({
  result = EMPTY_RESULT,
  sort = null,
  sortHere = false,
  onSortChange,
  sortHint = "Click to sort",
  onFilter,
  filtered,
  emptyText = "Query returned no rows.",
}: ResultsGridProps) {
  const [notice, setNotice] = React.useState<{ text: string; x: number; y: number } | null>(null);

  React.useEffect(() => {
    if (!notice) return;
    const timer = setTimeout(() => setNotice(null), COPIED_MS);
    return () => clearTimeout(timer);
  }, [notice]);

  const copyCell = React.useCallback(
    async (row: number, column: number, x: number, y: number) => {
      const copied = await copyText(cellText(cellValue(result, row, column), result.columns[column]!));
      setNotice({ text: copied ? "Copied" : "Copy failed", x, y });
    },
    [result],
  );

  if (result.numRows === 0) {
    return (
      <div className="flex h-full items-center justify-center p-6 text-sm text-muted-foreground">
        {emptyText}
      </div>
    );
  }

  // The table sizes to its content (`w-max`) so a wide result overflows and the
  // surrounding scroll container (workbench body / dialog) scrolls sideways.
  return (
    <>
      <table className="w-max min-w-full border-separate border-spacing-0 font-mono text-xs">
        <thead className="sticky top-0 z-10 bg-secondary">
          <tr>
            <th className="w-10 border-b border-r px-2 text-right font-normal text-muted-foreground">
              #
            </th>
            {result.columns.map((column, c) => {
              const active = sort?.column === c;
              const Icon = sort?.descending ? ArrowDown : ArrowUp;
              return (
                // Arrow allows duplicate field names, so columns are keyed by position.
                <th
                  key={c}
                  aria-sort={active ? (sort.descending ? "descending" : "ascending") : undefined}
                  className="group relative border-b border-r p-0 font-normal"
                >
                  <button
                    type="button"
                    onClick={() => onSortChange?.(nextSort(sort, c))}
                    title={`${column.name}\n${column.type}\n${sortHint}`}
                    className={cn(
                      "flex w-full max-w-[28rem] flex-col px-2 py-1 leading-4 outline-none hover:bg-accent focus-visible:ring-2 focus-visible:ring-inset focus-visible:ring-ring",
                      column.numeric ? "items-end" : "items-start",
                    )}
                  >
                    <span className="flex max-w-full items-center gap-1 font-semibold">
                      <span className="truncate">{column.name}</span>
                      {active && <Icon className="h-3 w-3 shrink-0 text-primary" />}
                    </span>
                    <span className="max-w-full truncate text-[10px] text-muted-foreground">
                      {typeLabel(column.type)}
                    </span>
                  </button>
                  {onFilter && (
                    <button
                      type="button"
                      onClick={() => onFilter(c)}
                      aria-label={`Filter on ${column.name}`}
                      title="Filter on this column"
                      className={cn(
                        "absolute bottom-0.5 rounded bg-secondary p-0.5 text-muted-foreground outline-none hover:text-primary focus-visible:opacity-100 focus-visible:ring-2 focus-visible:ring-ring group-hover:opacity-100",
                        column.numeric ? "left-1" : "right-1",
                        filtered?.has(c) ? "text-primary" : "opacity-0",
                      )}
                    >
                      <Filter className="h-3 w-3" />
                    </button>
                  )}
                </th>
              );
            })}
          </tr>
        </thead>
        <GridBody result={result} sort={sortHere ? sort : null} onCopy={copyCell} />
      </table>
      {notice && (
        <span
          role="status"
          className="pointer-events-none fixed z-50 rounded-md bg-foreground px-2 py-1 text-xs text-background shadow"
          style={{ left: notice.x + 10, top: notice.y - 30 }}
        >
          {notice.text}
        </span>
      )}
    </>
  );
}

interface GridBodyProps {
  result: ArrowResult;
  sort: GridSort | null;
  onCopy: (row: number, column: number, x: number, y: number) => void;
}

/** The rows. Memoized, so a notice does not render them again. */
const GridBody = React.memo(function GridBody({ result, sort, onCopy }: GridBodyProps) {
  const order = React.useMemo(() => rowOrder(result, sort), [result, sort]);
  const scales = React.useMemo(() => columnScales(result), [result]);

  function handleClick(event: React.MouseEvent<HTMLTableSectionElement>) {
    // A drag that selects text is not a click on a cell.
    if (window.getSelection()?.toString()) return;
    const cell = (event.target as HTMLElement).closest("td");
    const row = Number(cell?.parentElement?.dataset.row);
    if (!cell || cell.cellIndex === 0 || Number.isNaN(row)) return;
    onCopy(row, cell.cellIndex - 1, event.clientX, event.clientY);
  }

  return (
    <tbody onClick={handleClick}>
      {order.map((row) => (
        <tr key={row} data-row={row} className="hover:bg-accent/60">
          <td className="border-b border-r px-2 text-right leading-6 tabular-nums text-muted-foreground">
            {row + 1}
          </td>
          {result.columns.map((column, c) => {
            const value = cellValue(result, row, c);
            const text = cellText(value, column);
            return (
              <td
                key={c}
                title={text}
                style={barStyle(value, scales[c]!)}
                className={cn(
                  "max-w-[28rem] cursor-copy truncate whitespace-nowrap border-b border-r px-2 leading-6",
                  column.numeric && "text-right tabular-nums",
                )}
              >
                {value === null || value === undefined ? (
                  <span className="text-muted-foreground/70">NULL</span>
                ) : (
                  text
                )}
              </td>
            );
          })}
        </tr>
      ))}
    </tbody>
  );
});

/** The bar of a number cell. A negative value has a gray bar. */
function barStyle(value: unknown, scale: number): React.CSSProperties | undefined {
  const fraction = barFraction(value, scale);
  if (fraction === 0) return undefined;
  const color = Number(value) < 0 ? "hsl(var(--muted-foreground) / 0.18)" : "hsl(var(--primary) / 0.16)";
  const end = `${(fraction * 100).toFixed(1)}%`;
  return { backgroundImage: `linear-gradient(to right, ${color} ${end}, transparent ${end})` };
}
