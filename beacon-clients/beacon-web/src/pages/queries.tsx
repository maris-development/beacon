import { useSearchParams } from "react-router-dom";

import { PageContainer } from "@/components/app-shell";
import { FailedQueries } from "@/components/failed-queries";
import { QueryHistory } from "@/components/query-history";
import { RunningQueries } from "@/components/running-queries";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";

export function QueriesPage() {
  const [params, setParams] = useSearchParams();
  const requested = params.get("tab") ?? "";
  const tab = ["history", "failed"].includes(requested) ? requested : "running";

  return (
    <PageContainer title="Queries" description="The queries that run now, that finished and that failed.">
      <Tabs
        value={tab}
        onValueChange={(next) => setParams(next === "running" ? {} : { tab: next }, { replace: true })}
      >
        <TabsList>
          <TabsTrigger value="running">Running</TabsTrigger>
          <TabsTrigger value="history">History</TabsTrigger>
          <TabsTrigger value="failed">Failed</TabsTrigger>
        </TabsList>
        <TabsContent value="running">
          <RunningQueries />
        </TabsContent>
        <TabsContent value="history">
          <QueryHistory />
        </TabsContent>
        <TabsContent value="failed">
          <FailedQueries />
        </TabsContent>
      </Tabs>
    </PageContainer>
  );
}
