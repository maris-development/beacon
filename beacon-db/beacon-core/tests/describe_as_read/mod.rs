//! `DESCRIBE` is a read: a plan validator checks what the statement describes.
//!
//! The node of `DESCRIBE <table>` and `DESCRIBE <query>` keeps the described read as its input.
//! A validator therefore finds the same table scans as for a `SELECT`.
//!
//! This is a module of the `read_scheme_gate` target, not a target of its own. Each test binary
//! of this crate is about 0.9 GB, and one more binary fills the disk of the coverage run.

use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use beacon_core::plan_validator::{PlanFacts, PlanRead, PlanValidator, QueryLimits, TableFacts};
use crate::common::{column_strings, runtime, unprivileged, TestRuntime};
use datafusion::parquet::arrow::ArrowWriter;

/// A validator that refuses a read whose table name or file path contains `needle`.
struct RefuseRead {
    needle: &'static str,
}

#[async_trait::async_trait]
impl PlanValidator for RefuseRead {
    fn caller(&self) -> &str {
        "reader"
    }

    fn limits(&self) -> QueryLimits {
        QueryLimits::default()
    }

    async fn validate(&self, facts: &PlanFacts<'_>) -> anyhow::Result<()> {
        facts.verify_unprivileged()?;
        for read in facts.reads() {
            let names = match &read {
                PlanRead::Table(table) => vec![table.name().to_string()],
                PlanRead::Files(locations) => locations.iter().map(|l| l.spelling()).collect(),
                PlanRead::Opaque(name) => vec![name.clone()],
            };
            if let Some(name) = names.iter().find(|name| name.contains(self.needle)) {
                anyhow::bail!("permission denied: SELECT on '{name}'");
            }
        }
        Ok(())
    }

    fn check_table(&self, _table: &TableFacts) -> anyhow::Result<()> {
        Ok(())
    }

    fn can_read_path(&self, _path: &str) -> bool {
        true
    }
}

fn refuse(needle: &'static str) -> Arc<dyn PlanValidator> {
    Arc::new(RefuseRead { needle })
}

/// Writes a Parquet file with the columns `id` (not nullable) and `depth` (nullable).
fn write_parquet(rt: &TestRuntime, rel: &str) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("depth", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![Some(10), None, Some(30)])),
        ],
    )
    .unwrap();
    let path = rt.datasets_dir().join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut writer = ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A runtime with `open/a.parquet`, `secret/s.parquet` and one table on each file.
async fn described_runtime(tag: &str) -> TestRuntime {
    let rt = runtime(tag).await;
    write_parquet(&rt, "open/a.parquet");
    write_parquet(&rt, "secret/s.parquet");
    rt.sql("CREATE EXTERNAL TABLE open_t STORED AS PARQUET LOCATION 'open/a.parquet'")
        .await;
    rt.sql("CREATE EXTERNAL TABLE secret_t STORED AS PARQUET LOCATION 'secret/s.parquet'")
        .await;
    rt
}

/// The rows of a `DESCRIBE` result, one `name|type|nullable` text for each row.
fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let names = column_strings(batches, 0);
    let types = column_strings(batches, 1);
    let nullable = column_strings(batches, 2);
    names
        .into_iter()
        .zip(types)
        .zip(nullable)
        .map(|((name, data_type), nullable)| format!("{name}|{data_type}|{nullable}"))
        .collect()
}

fn column_names(batches: &[RecordBatch]) -> Vec<String> {
    batches[0]
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

async fn assert_denied(rt: &TestRuntime, sql: &str, validator: Arc<dyn PlanValidator>) {
    let result = rt.try_sql_as(sql, validator).await;
    assert!(
        result
            .as_ref()
            .is_err_and(|e| format!("{e:#}").contains("permission denied")),
        "`{sql}` must be denied, got: {result:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_gives_the_rows_of_datafusion() {
    let rt = described_runtime("describe-rows").await;
    let expected = ["id|Int64|NO", "depth|Int64|YES"];

    for sql in [
        "DESCRIBE open_t",
        "DESC open_t",
        "DESCRIBE SELECT * FROM open_t",
        "DESCRIBE SELECT * FROM read_parquet('open/a.parquet')",
    ] {
        for validator in [rt.admin(), unprivileged(), refuse("secret")] {
            let batches = rt.sql_as(sql, validator).await;
            assert_eq!(
                column_names(&batches),
                ["column_name", "data_type", "is_nullable"],
                "{sql}"
            );
            assert_eq!(rows(&batches), expected, "{sql}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_of_a_query_gives_the_columns_of_the_query() {
    let rt = described_runtime("describe-query").await;

    let batches = rt
        .sql("DESCRIBE SELECT id + 1 AS next, 'a' AS label FROM open_t")
        .await;

    assert_eq!(rows(&batches), ["next|Int64|NO", "label|Utf8|NO"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_of_a_refused_table_is_refused() {
    let rt = described_runtime("describe-table-refused").await;

    for sql in [
        "DESCRIBE secret_t",
        "DESC secret_t",
        "DESCRIBE SELECT * FROM secret_t",
        "DESCRIBE SELECT id FROM open_t WHERE id IN (SELECT id FROM secret_t)",
    ] {
        assert_denied(&rt, sql, refuse("secret")).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_of_a_refused_file_is_refused() {
    let rt = described_runtime("describe-file-refused").await;

    assert_denied(
        &rt,
        "DESCRIBE SELECT * FROM read_parquet('secret/s.parquet')",
        refuse("secret"),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_of_an_internal_or_metadata_table_is_refused() {
    let rt = described_runtime("describe-metadata").await;

    for sql in [
        "DESCRIBE __beacon_query_metrics",
        "DESCRIBE information_schema.tables",
        "DESCRIBE beacon.system.query_metrics",
        "DESCRIBE SELECT * FROM information_schema.tables",
    ] {
        assert!(rt.try_sql(sql).await.is_ok(), "`{sql}` must plan for the owner");
        assert_denied(&rt, sql, unprivileged()).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_inside_another_statement_is_refused() {
    let rt = described_runtime("describe-nested").await;

    for sql in [
        "EXPLAIN DESCRIBE open_t",
        "EXPLAIN DESCRIBE __beacon_query_metrics",
        "EXPLAIN DESCRIBE SELECT * FROM open_t",
    ] {
        for validator in [rt.admin(), unprivileged()] {
            let result = rt.try_sql_as(sql, validator).await;
            assert!(
                result
                    .as_ref()
                    .is_err_and(|e| format!("{e:#}").contains("inside another statement")),
                "`{sql}` must be refused, got: {result:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_of_a_write_stays_refused() {
    let rt = described_runtime("describe-write").await;

    let result = rt
        .try_sql_as("DESCRIBE INSERT INTO open_t VALUES (1, 2)", unprivileged())
        .await;

    assert!(result.is_err(), "got: {result:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_of_a_table_that_does_not_exist_fails() {
    let rt = described_runtime("describe-missing").await;

    let result = rt.try_sql("DESCRIBE no_such_table").await;

    assert!(result.is_err(), "got: {result:?}");
}
