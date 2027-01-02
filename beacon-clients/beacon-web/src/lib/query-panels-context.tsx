import * as React from "react";

import { useBeacon } from "@/lib/beacon-context";
import { QueryPanels, type QueryPanel } from "@/lib/query-panels";

const PanelsContext = React.createContext<QueryPanels | null>(null);

/** Keeps the query results for the session. A sign-out stops the queries and drops the rows. */
export function QueryPanelsProvider({ children }: { children: React.ReactNode }) {
  const beacon = useBeacon();
  const panels = React.useMemo(() => new QueryPanels(beacon), [beacon]);
  React.useEffect(() => () => panels.closeAll(), [panels]);
  return <PanelsContext.Provider value={panels}>{children}</PanelsContext.Provider>;
}

/** The store, and the panel of each tab at this moment. */
export function useQueryPanels(): [QueryPanels, ReadonlyMap<string, QueryPanel>] {
  const panels = React.useContext(PanelsContext);
  if (!panels) throw new Error("useQueryPanels must be used within <QueryPanelsProvider>");
  return [panels, React.useSyncExternalStore(panels.subscribe, panels.snapshot)];
}
