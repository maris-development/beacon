//! Tests for the catalogs beside the default one, over a catalog that counts its table loads.

use std::sync::Arc;

use arrow::array::AsArray;
use arrow::record_batch::RecordBatch;
use beacon_catalog::attached_catalogs::{
    attach_catalog, attach_lock, attached_catalogs, catalog_operations,
};
use beacon_local_catalog::table_name::table_reference;
use futures::TryStreamExt;

use crate::plan_validator::{allow_all, PlanFacts, PlanRead, PlanValidator, QueryLimits, TableFacts};
use crate::query::Query;
use crate::runtime::test_support::{build_runtime, test_runtime};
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

#[tokio::test(flavor = "multi_thread")]
async fn the_default_catalog_has_operations() {
    let rt = test_runtime().await;
    let session = &rt.runtime.session_ctx;

    let operations = catalog_operations(session, &table_reference("obs"))
        .await
        .unwrap();
    for name in ["public.obs", "beacon.public.obs"] {
        let found = catalog_operations(session, &table_reference(name))
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&found, &operations), "{name}");
    }

    assert_eq!(session.catalog_names(), ["beacon"]);
    let mut schemas = session.catalog("beacon").unwrap().schema_names();
    schemas.sort();
    assert_eq!(schemas, ["public", "system"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_statements_name_a_catalog_without_them() {
    let rt = test_runtime().await;
    attach_catalog(&rt.runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();

    for statement in [
        "CREATE INDEX i ON {} (id)",
        "DROP INDEX i ON {}",
        "SHOW INDEXES ON {}",
        "COMPACT TABLE {}",
    ] {
        let error = sql_error(&rt.runtime, &statement.replace("{}", "lake.public.obs")).await;
        assert!(error.contains("the catalog 'lake' does not support this statement"), "{error}");
        let error = sql_error(&rt.runtime, &statement.replace("{}", "nope.public.obs")).await;
        assert!(error.contains("no catalog named 'nope'"), "{error}");
    }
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

/// The `catalog.schema.table` names that a `SHOW TABLES` statement returns, sorted.
///
/// It leaves out the rows of `information_schema`.
async fn shown(runtime: &Runtime, sql: &str) -> Vec<String> {
    let mut names = Vec::new();
    for batch in &run_sql(runtime, sql).await {
        let catalogs = batch.column(0).as_string::<i32>();
        let schemas = batch.column(1).as_string::<i32>();
        let tables = batch.column(2).as_string::<i32>();
        for row in 0..batch.num_rows() {
            if schemas.value(row) != "information_schema" {
                names.push(format!(
                    "{}.{}.{}",
                    catalogs.value(row),
                    schemas.value(row),
                    tables.value(row)
                ));
            }
        }
    }
    names.sort();
    names
}

/// The texts of the first column, in the order of the result.
async fn first_column(runtime: &Runtime, sql: &str) -> Vec<String> {
    let mut texts = Vec::new();
    for batch in &run_sql(runtime, sql).await {
        for text in batch.column(0).as_string::<i32>().iter().flatten() {
            texts.push(text.to_string());
        }
    }
    texts
}

#[tokio::test(flavor = "multi_thread")]
async fn show_tables_lists_only_the_default_catalog() {
    let rt = test_runtime().await;
    let runtime = &rt.runtime;
    run_sql(runtime, "CREATE TABLE local_t (id BIGINT)").await;
    let before = run_sql(runtime, "SHOW TABLES").await;
    assert!(total_rows(&before) > 0);
    let lake = CountingCatalog::new();
    attach_catalog(&runtime.session_ctx, "lake", lake.clone()).unwrap();

    // The attach changes no row and no column of the local listing.
    assert_eq!(run_sql(runtime, "SHOW TABLES").await, before);
    assert_eq!(run_sql(runtime, "SHOW TABLES FROM beacon").await, before);
    assert_eq!(lake.listings(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn show_tables_from_a_schema_lists_only_that_schema() {
    let rt = test_runtime().await;
    let runtime = &rt.runtime;
    run_sql(runtime, "CREATE TABLE local_t (id BIGINT)").await;

    for schema in ["public", "system", "information_schema"] {
        let shown = run_sql(runtime, &format!("SHOW TABLES FROM beacon.{schema}")).await;
        let query = format!("SELECT * FROM information_schema.tables WHERE table_schema = '{schema}'");
        let expected = run_sql(runtime, &query).await;
        assert!(total_rows(&expected) > 0, "{schema}");
        assert_eq!(shown, expected, "{schema}");
    }
    assert!(shown(runtime, "SHOW TABLES FROM beacon.public")
        .await
        .contains(&"beacon.public.local_t".to_string()));
}

#[tokio::test(flavor = "multi_thread")]
async fn show_tables_from_lists_one_attached_catalog() {
    let rt = test_runtime().await;
    let runtime = &rt.runtime;
    let lake = CountingCatalog::new();
    let other = CountingCatalog::new();
    attach_catalog(&runtime.session_ctx, "lake", lake.clone()).unwrap();
    attach_catalog(&runtime.session_ctx, "my-lake", other.clone()).unwrap();

    let tables = ["lake.public.Mixed", "lake.public.obs"];
    for sql in [
        "SHOW TABLES FROM lake",
        "SHOW TABLES IN lake",
        "SHOW TABLES FROM lake.public",
    ] {
        assert_eq!(shown(runtime, sql).await, tables, "{sql}");
        // An attached catalog shows no rows for `information_schema`.
        assert_eq!(total_rows(&run_sql(runtime, sql).await), 2, "{sql}");
    }
    assert_eq!(lake.loads(), 0);
    assert_eq!(other.listings(), 0);
    assert_eq!(
        shown(runtime, "SHOW TABLES FROM \"my-lake\"").await,
        ["my-lake.public.Mixed", "my-lake.public.obs"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn show_tables_names_what_is_missing() {
    let rt = test_runtime().await;
    attach_catalog(&rt.runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();
    let wrong_name = "SHOW TABLES FROM takes a catalog, or a catalog and a schema";
    for (sql, expected) in [
        ("SHOW TABLES FROM nolake", "no catalog named 'nolake'"),
        ("SHOW TABLES FROM Lake", "no catalog named 'Lake'"),
        ("SHOW TABLES FROM lake.nope", "no schema named 'nope' in catalog 'lake'"),
        ("SHOW TABLES FROM lake.public.obs", wrong_name),
        ("SHOW TABLES FROM SCHEMA public", wrong_name),
        ("SHOW TABLES FROM lake LIKE 'o%'", "SHOW TABLES takes no filter and no limit"),
        ("SHOW TABLES LIKE 'o%'", "SHOW TABLES takes no filter and no limit"),
        ("SHOW TABLES LIMIT 1", "SHOW TABLES takes no filter and no limit"),
        ("SHOW CATALOGS LIKE 'l%'", "SHOW CATALOGS takes no options"),
    ] {
        let error = sql_error(&rt.runtime, sql).await;
        assert!(error.contains(expected), "{sql}: {error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn show_catalogs_lists_the_names() {
    let rt = test_runtime().await;
    assert_eq!(first_column(&rt.runtime, "SHOW CATALOGS").await, ["beacon"]);
    for name in ["lake", "archive"] {
        attach_catalog(&rt.runtime.session_ctx, name, CountingCatalog::new()).unwrap();
    }
    assert_eq!(
        first_column(&rt.runtime, "SHOW CATALOGS").await,
        ["beacon", "archive", "lake"]
    );
}

/// `beacon.system.comments` as `catalog.schema.table|column|comment` lines.
async fn comments(runtime: &Runtime) -> Vec<String> {
    first_column(
        runtime,
        "SELECT table_catalog || '.' || table_schema || '.' || table_name || '|' \
         || coalesce(column_name, '') || '|' || comment AS line \
         FROM beacon.system.comments ORDER BY line",
    )
    .await
}

/// The comment on `lake.public.obs` and on its column `id`, from the table schema.
async fn lake_comments(runtime: &Runtime) -> (Option<String>, Option<String>) {
    let schema = runtime
        .table_arrow_schema(
            datafusion::common::TableReference::full("lake", "public", "obs"),
            &crate::plan_validator::AllowAll,
        )
        .await
        .expect("the schema of lake.public.obs");
    let table = schema.metadata().get("comment").cloned();
    let column = schema.field(0).metadata().get("comment").cloned();
    (table, column)
}

#[tokio::test(flavor = "multi_thread")]
async fn comments_on_an_attached_table_stay_after_detach_and_restart() {
    let root = tempfile::TempDir::new().unwrap();
    let db_path = root.path().join("beacon.db");
    let expected = (Some("lake sensors".to_string()), Some("key".to_string()));

    let runtime = build_runtime(root.path(), Some(db_path.clone())).await;
    attach_catalog(&runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();
    run_sql(&runtime, "CREATE TABLE obs (id BIGINT)").await;
    run_sql(&runtime, "COMMENT ON TABLE lake.public.obs IS 'lake sensors'").await;
    run_sql(&runtime, "COMMENT ON COLUMN lake.public.obs.id IS 'key'").await;
    let error = sql_error(&runtime, "COMMENT ON COLUMN lake.public.obs.ghost IS 'x'").await;
    assert!(error.contains("ghost"), "{error}");
    assert_eq!(lake_comments(&runtime).await, expected);

    run_sql(&runtime, "DETACH lake").await;
    let lines = ["lake.public.obs|id|key", "lake.public.obs||lake sensors"];
    assert_eq!(comments(&runtime).await, lines);

    // A drop of the local table with the same name leaves the comments of the lake.
    run_sql(&runtime, "COMMENT ON TABLE obs IS 'local'").await;
    run_sql(&runtime, "DROP TABLE obs").await;
    assert_eq!(comments(&runtime).await, lines);

    drop(runtime);
    let runtime = build_runtime(root.path(), Some(db_path)).await;
    attach_catalog(&runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();
    assert_eq!(lake_comments(&runtime).await, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn null_removes_the_comments_of_a_detached_catalog() {
    let rt = test_runtime().await;
    let runtime = &rt.runtime;
    attach_catalog(&runtime.session_ctx, "lake", CountingCatalog::new()).unwrap();
    run_sql(runtime, "COMMENT ON TABLE lake.public.obs IS 'lake sensors'").await;
    run_sql(runtime, "COMMENT ON COLUMN lake.public.obs.id IS 'key'").await;
    run_sql(runtime, "DETACH lake").await;

    let error = sql_error(runtime, "COMMENT ON TABLE lake.public.obs IS 'x'").await;
    assert!(error.contains("not found"), "{error}");
    run_sql(runtime, "COMMENT ON TABLE lake.public.obs IS NULL").await;
    run_sql(runtime, "COMMENT ON COLUMN lake.public.obs.id IS NULL").await;
    assert!(comments(runtime).await.is_empty());
    let error = sql_error(runtime, "COMMENT ON TABLE lake.public.obs IS NULL").await;
    assert!(error.contains("not found"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_detach_runs_to_its_end() {
    let rt = test_runtime().await;
    let session = rt.runtime.session_ctx.clone();
    let lake = Arc::new(datafusion::catalog::MemoryCatalogProvider::new());
    attach_catalog(&session, "lake", lake).unwrap();
    run_sql(
        &rt.runtime,
        "INSERT INTO __beacon_catalogs VALUES ('lake', 'beacon', '{\"url\":\"h:1\"}')",
    )
    .await;

    let lock = attach_lock(&session).unwrap();
    let guard = lock.lock().await;
    let detach = {
        let session = session.clone();
        tokio::spawn(async move { crate::attach::detach(&session, "lake").await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    detach.abort();
    assert!(detach.await.unwrap_err().is_cancelled());
    drop(guard);

    for _ in 0..100 {
        if attached_catalogs(&session).is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(attached_catalogs(&session).is_empty());
    let rows = run_sql(&rt.runtime, "SELECT name FROM __beacon_catalogs").await;
    let mut count = 0;
    for batch in &rows {
        count += batch.num_rows();
    }
    assert_eq!(count, 0);
}
