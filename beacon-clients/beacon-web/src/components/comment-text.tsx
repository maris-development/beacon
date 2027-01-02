import * as React from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { Loader2, Pencil } from "lucide-react";

import { useBeacon } from "@/lib/beacon-context";
import { refKey, type TableRef } from "@/lib/catalog";
import { commentSql, withComment } from "@/lib/comments";
import { errorMessage } from "@/lib/errors";
import type { TableSchema } from "@/lib/schema";
import { cn } from "@/lib/utils";
import { Button } from "@/components/ui/button";
import { Textarea } from "@/components/ui/textarea";

interface CommentTextProps {
  table: TableRef;
  /** The column of the comment, or null for the comment of the table. */
  column: string | null;
  comment: string;
  editable: boolean;
  className?: string;
}

/** A comment, with a button that turns it into a text field. */
export function CommentText({ table, column, comment, editable, className }: CommentTextProps) {
  const [editing, setEditing] = React.useState(false);

  if (editing) {
    return (
      <CommentForm table={table} column={column} comment={comment} onClose={() => setEditing(false)} />
    );
  }
  if (!editable) {
    return (
      <span className={cn("whitespace-pre-wrap break-words", className)}>{comment || "—"}</span>
    );
  }
  const subject = column === null ? "the table" : column;
  return (
    <button
      type="button"
      onClick={() => setEditing(true)}
      aria-label={comment ? `Edit the description of ${subject}: ${comment}` : `Describe ${subject}`}
      className={cn(
        "group/comment -mx-1 inline-flex max-w-full items-start gap-1.5 rounded px-1 text-left outline-none hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring",
        className,
      )}
    >
      <span
        className={cn("min-w-0 whitespace-pre-wrap break-words", !comment && "text-muted-foreground/70")}
      >
        {comment || "Add a description"}
      </span>
      <Pencil className="mt-1 h-3 w-3 shrink-0 text-muted-foreground opacity-0 group-hover/comment:opacity-100 group-focus-visible/comment:opacity-100" />
    </button>
  );
}

interface CommentFormProps {
  table: TableRef;
  column: string | null;
  comment: string;
  onClose: () => void;
}

function CommentForm({ table, column, comment, onClose }: CommentFormProps) {
  const beacon = useBeacon();
  const queryClient = useQueryClient();
  const [text, setText] = React.useState(comment);

  const save = useMutation({
    mutationFn: () => beacon.query(commentSql(table, column, text)),
    onSuccess: async () => {
      const queryKey = ["table-schema", refKey(table)];
      queryClient.setQueryData<TableSchema>(
        queryKey,
        (schema) => schema && withComment(schema, column, text),
      );
      // Without its own comment, a table shows the one from its files or remote server.
      if (text.trim() === "") await queryClient.invalidateQueries({ queryKey });
      onClose();
    },
  });

  function submit() {
    if (save.isPending) return;
    if (text.trim() === comment.trim()) onClose();
    else save.mutate();
  }

  function handleKey(event: React.KeyboardEvent) {
    if (event.key === "Escape") onClose();
    // A composed character, as in Japanese, also ends with Enter.
    if (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault();
      submit();
    }
  }

  return (
    <div className="max-w-2xl space-y-1.5 py-1">
      <Textarea
        autoFocus
        value={text}
        rows={Math.min(8, text.split("\n").length + 1)}
        disabled={save.isPending}
        aria-label={column === null ? "Description of the table" : `Description of ${column}`}
        placeholder={
          column === null
            ? "What the table holds, its source and its license"
            : "What the column holds, e.g. Depth below the sea surface. Unit: m"
        }
        onChange={(event) => setText(event.target.value)}
        onFocus={(event) => event.target.setSelectionRange(text.length, text.length)}
        onKeyDown={handleKey}
        className="min-h-0 py-1 text-[13px]"
      />
      {save.isError && <p className="text-xs text-destructive">{errorMessage(save.error)}</p>}
      <div className="flex items-center gap-2">
        <Button size="sm" disabled={save.isPending} onClick={submit}>
          {save.isPending && <Loader2 className="animate-spin" />}
          Save
        </Button>
        <Button size="sm" variant="ghost" disabled={save.isPending} onClick={onClose}>
          Cancel
        </Button>
        <span className="text-xs text-muted-foreground">Shift + Enter starts a new line.</span>
      </div>
    </div>
  );
}
