import * as React from "react";
import { useQuery } from "@tanstack/react-query";
import { Check, Copy, FileCode2, MoreHorizontal, Rows3, Table2 } from "lucide-react";
import { useNavigate } from "react-router-dom";

import { useBeacon } from "@/lib/beacon-context";
import { refKey, type TableRef } from "@/lib/catalog";
import { copyText } from "@/lib/clipboard";
import { createStatementText } from "@/lib/sql-layout";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

const PREVIEW_ROWS = 100;

export interface TableActions {
  /** Shows a statement in a query tab, and does not run it. */
  onOpen: (sql: string, title: string) => void;
  /** Shows a query in a query tab, and runs it. */
  onPreview: (sql: string, title: string) => void;
}

interface TableMenuProps extends TableActions {
  table: TableRef;
  /** The name of the table in SQL. */
  sqlTable: string;
}

/** The menu of one table in the table list. */
export function TableMenu({ table, sqlTable, onOpen, onPreview }: TableMenuProps) {
  const [open, setOpen] = React.useState(false);
  // A new tab moves the focus to the editor. Without one, it goes back to this button.
  const openedTab = React.useRef(false);

  function changeOpen(next: boolean) {
    if (next) openedTab.current = false;
    setOpen(next);
  }

  function preview() {
    openedTab.current = true;
    onPreview(`SELECT *\nFROM ${sqlTable}\nLIMIT ${PREVIEW_ROWS}`, table.name);
  }

  function show(statement: string) {
    openedTab.current = true;
    onOpen(statement, `${table.name} (create)`);
  }

  return (
    <DropdownMenu open={open} onOpenChange={changeOpen}>
      <DropdownMenuTrigger
        aria-label={`Actions for ${table.name}`}
        className="mr-1 flex h-5 w-5 shrink-0 items-center justify-center rounded text-muted-foreground opacity-0 outline-none hover:bg-accent hover:text-foreground focus-visible:opacity-100 focus-visible:ring-2 focus-visible:ring-ring group-hover/table:opacity-100 data-[state=open]:opacity-100"
      >
        <MoreHorizontal className="h-3.5 w-3.5" />
      </DropdownMenuTrigger>
      <DropdownMenuContent
        align="start"
        onCloseAutoFocus={(event) => {
          if (openedTab.current) event.preventDefault();
        }}
      >
        <DropdownMenuItem onSelect={preview}>
          <Rows3 /> Preview rows
        </DropdownMenuItem>
        <DropdownMenuSeparator />
        <CreateStatementItems table={table} onShow={show} />
        <DropdownMenuSeparator />
        <TablesPageItem table={table} />
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

interface CreateStatementItemsProps {
  table: TableRef;
  onShow: (statement: string) => void;
}

/** Loads the statement when the menu opens, so the copy is ready at the click. */
function CreateStatementItems({ table, onShow }: CreateStatementItemsProps) {
  const beacon = useBeacon();
  const [copied, setCopied] = React.useState<boolean | null>(null);
  const query = useQuery({
    queryKey: ["table-definition", refKey(table)],
    queryFn: () =>
      beacon.admin.tableDefinition(table.name, { catalog: table.catalog, schema: table.schema }),
  });

  if (query.isLoading) return <DropdownMenuItem disabled>Loading create statement…</DropdownMenuItem>;
  if (query.isError) {
    return <DropdownMenuItem disabled>Could not load the create statement</DropdownMenuItem>;
  }
  if (!query.data?.definition) {
    return <DropdownMenuItem disabled>No stored create statement</DropdownMenuItem>;
  }

  const statement = createStatementText(query.data.definition);

  async function copy(event: Event) {
    // The menu stays open to show the result.
    event.preventDefault();
    setCopied(await copyText(statement));
  }

  return (
    <>
      <DropdownMenuItem onSelect={() => onShow(statement)}>
        <FileCode2 /> Show create statement
      </DropdownMenuItem>
      <DropdownMenuItem onSelect={(event) => void copy(event)}>
        {copied ? <Check /> : <Copy />}
        {copied === null ? "Copy create statement" : copied ? "Copied" : "Could not copy"}
      </DropdownMenuItem>
    </>
  );
}

function TablesPageItem({ table }: { table: TableRef }) {
  const navigate = useNavigate();
  return (
    <DropdownMenuItem onSelect={() => navigate("/tables", { state: { table } })}>
      <Table2 /> Open on the Tables page
    </DropdownMenuItem>
  );
}
