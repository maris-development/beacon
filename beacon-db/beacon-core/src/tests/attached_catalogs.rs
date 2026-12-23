//! Tests for the catalogs beside the default one, over a catalog that counts its table loads.

use arrow::array::AsArray;
use arrow::record_batch::RecordBatch;
use futures::TryStreamExt;

use crate::plan_validator::{allow_all, PlanFacts, PlanRead, PlanValidator, QueryLimits, TableFacts};
use crate::query::Query;
use crate::runtime::test_support::test_runtime;
use crate::runtime::Runtime;

#[path = "../../tests/support/counting_catalog.rs"]
mod counting_catalog;

use counting_catalog::CountingCatalog;

/// Permits only the tables with one of these names.
struct OnlyTables(&'static [&'static str]);

#[async_trait::async_trait]
impl PlanValidator for OnlyTables {
    fn caller(&self) -> &str {
        "reader"
    }

    fn limits(&self) -> QueryLimits {
        QueryLimits::default()
    }

    async fn validate(&self, facts: &PlanFacts<'_>) -> anyhow::Result<()> {
        for read in facts.reads() {
            if let PlanRead::Table(table) = read {
                self.check_table(&table)?;
            }
        }
        Ok(())
    }

    fn check_table(&self, table: &TableFacts) -> anyhow::Result<()> {
        for name in table.names() {
            if self.0.contains(&name.as_str()) {
                return Ok(());
            }
        }
        anyhow::bail!("permission denied: SELECT on table {}", table.reference())
    }

    fn can_read_path(&self, _path: &str) -> bool {
        false
    }
}

/// Runs `sql` with no access limits.
async fn run_sql(runtime: &Runtime, sql: &str) -> Vec<RecordBatch> {
    runtime
        .run_query(Query::sql(sql.to_string()), allow_all())
        .await
        .expect("sql should run")
        .into_record_stream()
        .expect("streamed result")
        .try_collect()
        .await
        .expect("sql should drain")
}

/// The `catalog.schema.table` names that a caller with only `names` sees.
async fn listed(runtime: &Runtime, names: &'static [&'static str]) -> Vec<String> {
    let batches = runtime
        .visible_tables(&OnlyTables(names))
        .await
        .expect("the listing should succeed");
    let mut listed = Vec::new();
    for batch in &batches {
        let catalogs = batch.column(0).as_string::<i32>();
        let schemas = batch.column(1).as_string::<i32>();
        let tables = batch.column(2).as_string::<i32>();
        for row in 0..batch.num_rows() {
            listed.push(format!(
                "{}.{}.{}",
                catalogs.value(row),
                schemas.value(row),
                tables.value(row)
            ));
        }
    }
    listed
}

#[tokio::test(flavor = "multi_thread")]
async fn a_listing_checks_the_full_name_and_loads_no_table() {
    let rt = test_runtime().await;
    run_sql(&rt.runtime, "CREATE TABLE obs (id BIGINT)").await;
    let lake = CountingCatalog::new();
    rt.runtime.session_ctx.register_catalog("lake", lake.clone());

    assert_eq!(listed(&rt.runtime, &["public.obs"]).await, ["beacon.public.obs"]);
    assert_eq!(listed(&rt.runtime, &["lake.public.obs"]).await, ["lake.public.obs"]);
    assert_eq!(lake.loads(), 0);
}
