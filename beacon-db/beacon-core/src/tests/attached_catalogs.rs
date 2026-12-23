//! Tests for the catalogs beside the default one, over a catalog that counts its table loads.

use arrow::array::AsArray;
use arrow::record_batch::RecordBatch;
use beacon_catalog::attached_catalogs::{attach_catalog, attached_catalogs};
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
    attach_catalog(&rt.runtime.session_ctx, "lake", lake.clone()).unwrap();

    assert_eq!(listed(&rt.runtime, &["public.obs"]).await, ["beacon.public.obs"]);
    assert_eq!(listed(&rt.runtime, &["lake.public.obs"]).await, ["lake.public.obs"]);
    assert_eq!(lake.loads(), 0);
}

/// The error text of `sql`, from the plan or from the run.
async fn sql_error(runtime: &Runtime, sql: &str) -> String {
    let result = match runtime
        .run_query(Query::sql(sql.to_string()), allow_all())
        .await
    {
        Ok(result) => result,
        Err(error) => return format!("{error:#}"),
    };
    let stream = result.into_record_stream().expect("streamed result");
    match stream.try_collect::<Vec<_>>().await {
        Ok(_) => panic!("the statement should fail: {sql}"),
        Err(error) => error.to_string(),
    }
}

fn total_rows(batches: &[RecordBatch]) -> usize {
    let mut rows = 0;
    for batch in batches {
        rows += batch.num_rows();
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn the_default_catalog_setting_cannot_change() {
    let rt = test_runtime().await;
    attach_catalog(&rt.runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();

    for sql in [
        "SET datafusion.catalog.default_catalog = 'lake'",
        "SET DataFusion.Catalog.Default_Catalog = 'lake'",
        // DataFusion ignores the text after a complete key.
        "SET datafusion.catalog.default_catalog.x = 'lake'",
        "SET \"datafusion.catalog.default_catalog.x\" = 'lake'",
        "RESET datafusion.catalog.default_catalog",
    ] {
        let error = sql_error(&rt.runtime, sql).await;
        assert!(error.contains("the default catalog cannot be changed"), "{sql}: {error}");
    }
    assert_eq!(rt.runtime.default_catalog_and_schema().0, "beacon");
    run_sql(&rt.runtime, "SET datafusion.execution.batch_size = 1024").await;
}

/// Port 1 refuses each connection, so a connect error shows that the name check came too late.
#[tokio::test(flavor = "multi_thread")]
async fn sql_cannot_replace_or_detach_the_default_catalog() {
    let rt = test_runtime().await;
    run_sql(&rt.runtime, "CREATE TABLE obs (id BIGINT)").await;

    let error = sql_error(&rt.runtime, "ATTACH 'beacon://127.0.0.1:1' AS beacon").await;
    assert!(error.contains("reserved for the default catalog"), "{error}");
    let error = sql_error(&rt.runtime, "DETACH beacon").await;
    assert!(error.contains("cannot be detached"), "{error}");
    let error = sql_error(&rt.runtime, "DETACH nope").await;
    assert!(error.contains("no catalog named 'nope' is attached"), "{error}");
    run_sql(&rt.runtime, "SELECT * FROM beacon.public.obs").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_attach_keeps_the_first_catalog() {
    let rt = test_runtime().await;
    attach_catalog(&rt.runtime.session_ctx, "my-lake", CountingCatalog::new()).unwrap();

    let error = sql_error(&rt.runtime, "ATTACH 'beacon://127.0.0.1:1' AS \"my-lake\"").await;
    assert!(error.contains("run DETACH \"my-lake\" first"), "{error}");
    let rows = run_sql(&rt.runtime, "SELECT id FROM \"my-lake\".public.obs").await;
    assert_eq!(total_rows(&rows), 3);

    // The statement in the error text works for each valid name.
    run_sql(&rt.runtime, "DETACH \"my-lake\"").await;
    assert!(attached_catalogs(&rt.runtime.session_ctx).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_attach_leaves_the_name_free() {
    let rt = test_runtime().await;
    sql_error(&rt.runtime, "ATTACH 'beacon://127.0.0.1:1' AS lake").await;
    assert!(attached_catalogs(&rt.runtime.session_ctx).is_empty());
    attach_catalog(&rt.runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn detach_removes_the_listing_and_keeps_an_open_stream() {
    let rt = test_runtime().await;
    attach_catalog(&rt.runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();
    let open = rt
        .runtime
        .run_query(
            Query::sql("SELECT id FROM lake.public.obs".to_string()),
            allow_all(),
        )
        .await
        .expect("sql should run")
        .into_record_stream()
        .expect("streamed result");

    run_sql(&rt.runtime, "DETACH lake").await;

    let batches: Vec<RecordBatch> = open.try_collect().await.expect("the open stream ends");
    assert_eq!(total_rows(&batches), 3);
    let error = sql_error(&rt.runtime, "SELECT id FROM lake.public.obs").await;
    assert!(error.contains("not found"), "{error}");
    let listing = run_sql(
        &rt.runtime,
        "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'lake'",
    )
    .await;
    assert_eq!(total_rows(&listing), 0);
}
