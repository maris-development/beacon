import * as React from "react";
import { AlertCircle, SquareArrowOutUpRight, X } from "lucide-react";

import {
  needsValue,
  OP_LABELS,
  opsFor,
  valueProblem,
  type FilterOp,
  type ResultFilter,
  type ShapeColumn,
} from "@/lib/result-shape";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { NativeSelect } from "@/components/ui/native-select";

/** The filter in the form. `index` is null for a new one. */
export interface FilterDraft {
  index: number | null;
  column: ShapeColumn;
}

interface ResultFiltersProps {
  filters: readonly ResultFilter[];
  draft: FilterDraft | null;
  onDraftChange: (draft: FilterDraft | null) => void;
  onChange: (filters: ResultFilter[]) => void;
  /** Puts the query with the sort and the filters in a new tab. */
  onOpenQuery: () => void;
  error: string | null;
}

/** The filters on a result, and the form for one of them. */
export function ResultFilters({ filters, draft, onDraftChange, onChange, onOpenQuery, error }: ResultFiltersProps) {
  function apply(filter: ResultFilter) {
    const next = [...filters];
    next[draft?.index ?? filters.length] = filter;
    onDraftChange(null);
    onChange(next);
  }
  function remove(index: number) {
    onDraftChange(null);
    onChange(filters.filter((_, i) => i !== index));
  }
  return (
    <div className="space-y-1.5 border-b bg-card px-4 py-1.5 text-xs">
      <div className="flex flex-wrap items-center gap-1.5">
        {filters.map((filter, i) => (
          <span key={i} className="flex max-w-full items-center rounded-md border bg-accent text-accent-foreground">
            <button
              type="button"
              title="Change this filter"
              onClick={() => onDraftChange({ index: i, column: filter.column })}
              className="max-w-[24rem] truncate rounded-l-md px-2 py-1 font-mono outline-none focus-visible:ring-2 focus-visible:ring-ring"
            >
              {filter.column.name} {OP_LABELS[filter.op]} {needsValue(filter.op) && filter.value}
            </button>
            <button
              type="button"
              aria-label={`Remove the filter on ${filter.column.name}`}
              onClick={() => remove(i)}
              className="rounded-r-md p-1 text-muted-foreground outline-none hover:text-foreground focus-visible:ring-2 focus-visible:ring-ring"
            >
              <X className="h-3.5 w-3.5" />
            </button>
          </span>
        ))}
        {draft && (
          <FilterForm
            key={`${draft.index} ${draft.column.name}`}
            column={draft.column}
            initial={draft.index === null ? undefined : filters[draft.index]}
            onApply={apply}
            onCancel={() => onDraftChange(null)}
          />
        )}
        {filters.length > 0 && !draft && (
          <Button
            variant="ghost"
            size="sm"
            className="ml-auto h-6 gap-1.5"
            title="Open the query with this sort and these filters in a new tab"
            onClick={onOpenQuery}
          >
            <SquareArrowOutUpRight className="h-3.5 w-3.5" />
            Open as query
          </Button>
        )}
      </div>
      {error && (
        <p role="alert" className="flex items-start gap-1.5 text-destructive">
          <AlertCircle className="mt-0.5 h-3.5 w-3.5 shrink-0" />
          <span className="min-w-0 break-words">The sort or the filter failed. {error}</span>
        </p>
      )}
    </div>
  );
}

interface FilterFormProps {
  column: ShapeColumn;
  initial?: ResultFilter;
  onApply: (filter: ResultFilter) => void;
  onCancel: () => void;
}

function FilterForm({ column, initial, onApply, onCancel }: FilterFormProps) {
  const [op, setOp] = React.useState<FilterOp>(initial?.op ?? opsFor(column.kind)[0]!);
  const [value, setValue] = React.useState(initial?.value ?? "");
  const [problem, setProblem] = React.useState<string | null>(null);

  function submit(event: React.FormEvent) {
    event.preventDefault();
    const filter = { column, op, value };
    const found = valueProblem(filter);
    setProblem(found);
    if (!found) onApply(filter);
  }

  return (
    <form
      onSubmit={submit}
      onKeyDown={(event) => event.key === "Escape" && onCancel()}
      className="flex flex-wrap items-center gap-1.5"
    >
      <span className="max-w-[16rem] truncate font-mono font-semibold" title={column.name}>
        {column.name}
      </span>
      <NativeSelect
        aria-label="Comparison"
        value={op}
        onChange={(event) => setOp(event.target.value as FilterOp)}
        className="h-7 w-auto text-xs"
      >
        {opsFor(column.kind).map((option) => (
          <option key={option} value={option}>
            {OP_LABELS[option]}
          </option>
        ))}
      </NativeSelect>
      {needsValue(op) && (
        <Input
          autoFocus
          aria-label="Value"
          aria-invalid={problem !== null}
          value={value}
          placeholder={column.kind === "time" || column.kind === "date" ? "2024-01-31" : undefined}
          onChange={(event) => setValue(event.target.value)}
          className="h-7 w-44 font-mono text-xs"
        />
      )}
      <Button type="submit" size="sm" className="h-7" title="Filters all rows. This runs the query again.">
        Apply
      </Button>
      <Button type="button" variant="ghost" size="sm" className="h-7" onClick={onCancel}>
        Cancel
      </Button>
      {problem && <span className="text-destructive">{problem}</span>}
    </form>
  );
}
