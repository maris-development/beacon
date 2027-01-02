import * as React from "react";

import { extractRoot } from "@/lib/plan";
import { PlanGraph } from "@/components/plan-graph";
import { PlanTree } from "@/components/plan-tree";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";

const STORAGE_KEY = "beacon-web.plan-view";

/** An EXPLAIN plan, as a flow graph or as a text tree. */
export function PlanView({ plan, analyzed }: { plan: unknown; analyzed: boolean }) {
  const [view, setView] = React.useState(() =>
    localStorage.getItem(STORAGE_KEY) === "text" ? "text" : "graph",
  );
  const root = React.useMemo(() => extractRoot(plan), [plan]);

  function changeView(next: string) {
    setView(next);
    localStorage.setItem(STORAGE_KEY, next);
  }

  if (!root) {
    return <div className="p-4 text-sm text-muted-foreground">No plan to display.</div>;
  }
  return (
    <Tabs value={view} onValueChange={changeView} className="flex h-full min-h-0 flex-col">
      <div className="flex shrink-0 items-center gap-3 border-b px-4 py-1.5">
        <TabsList className="h-7 gap-3 border-b-0">
          <TabsTrigger value="graph" className="text-xs">
            Graph
          </TabsTrigger>
          <TabsTrigger value="text" className="text-xs">
            Text
          </TabsTrigger>
        </TabsList>
        {view === "graph" && (
          <span className="truncate text-xs text-muted-foreground">
            {analyzed
              ? "Orange shows the slow operators. Link width shows rows. The bar shows the share of compute time."
              : "Use Analyze to see rows and time."}
          </span>
        )}
      </div>
      <TabsContent value="graph" className="mt-0 min-h-0 flex-1">
        <PlanGraph root={root} />
      </TabsContent>
      <TabsContent value="text" className="mt-0 min-h-0 flex-1 overflow-auto">
        <PlanTree root={root} />
      </TabsContent>
    </Tabs>
  );
}
