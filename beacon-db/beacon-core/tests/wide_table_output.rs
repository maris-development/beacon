//! The errors and the plans of a very wide table stay short.
//!
//! A table with 10 000 columns puts 10 000 names in an unknown-column error and in
//! each plan line. Beacon shows the nearest names in the error, and the first names
//! of a column list in a plan.

use crate::common;

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use beacon_core::query::Query;
use common::{column_strings, runtime, TestRuntime};
use datafusion::parquet::arrow::ArrowWriter;

const COLUMNS: usize = 10_000;

/// The largest text that a short error or a short plan has, in characters.
const SHORT: usize = 20_000;

/// A runtime with the table `wide`: `c0` to `c9997`, `temperature` and `temperature_qc`.
async fn wide_runtime(tag: &str) -> TestRuntime {
    let rt = runtime(tag).await;

    let mut fields: Vec<Field> = Vec::with_capacity(COLUMNS);
    for i in 0..COLUMNS - 2 {
        fields.push(Field::new(format!("c{i}"), DataType::Float64, true));
    }
    fields.push(Field::new("temperature", DataType::Float64, true));
    fields.push(Field::new("temperature_qc", DataType::Float64, true));
    let schema = Arc::new(Schema::new(fields));
    let path = rt.datasets_dir().join("wide/w.parquet");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
    writer.write(&RecordBatch::new_empty(schema)).unwrap();
    writer.close().unwrap();

    rt.sql("CREATE EXTERNAL TABLE wide STORED AS PARQUET LOCATION 'wide/'")
        .await;
    rt
}

/// The plan texts of an `EXPLAIN` result, as one text.
fn plan_text(batches: &[RecordBatch]) -> String {
    column_strings(batches, 1).join("\n")
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_column_in_sql_gives_a_short_error() {
    let rt = wide_runtime("wide-error-sql").await;

    let error = rt
        .try_sql("SELECT temprature FROM wide")
        .await
        .expect_err("the column does not exist")
        .to_string();

    assert!(error.len() < 600, "{} characters: {error}", error.len());
    assert!(error.contains("No field named temprature."), "{error}");
    assert!(
        error.contains("Nearest names: wide.temperature, wide.temperature_qc."),
        "{error}"
    );
    assert!(error.contains("The input has 10000 columns."), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_column_in_a_json_query_gives_a_short_error() {
    let rt = wide_runtime("wide-error-json").await;
    let query: Query = serde_json::from_value(serde_json::json!({
        "select": ["temprature"],
        "from": "wide"
    }))
    .unwrap();

    let error = match rt.runtime.run_query(query, rt.admin()).await {
        Ok(_) => panic!("the column does not exist"),
        Err(error) => error.to_string(),
    };

    assert!(error.len() < 600, "{} characters: {error}", error.len());
    assert!(error.contains("temprature"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_cuts_the_column_lists_and_verbose_keeps_them() {
    let rt = wide_runtime("wide-explain").await;

    let short = plan_text(&rt.sql("EXPLAIN SELECT * FROM wide").await);
    assert!(short.len() < SHORT, "{} characters", short.len());
    assert!(short.contains("more)"), "{short}");
    assert!(short.contains("c0"), "{short}");
    assert!(!short.contains("c9000"), "{short}");

    let full = plan_text(&rt.sql("EXPLAIN VERBOSE SELECT * FROM wide").await);
    assert!(full.contains("c9000"), "VERBOSE keeps each column");
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_analyze_cuts_the_column_lists() {
    let rt = wide_runtime("wide-explain-analyze").await;

    let short = plan_text(&rt.sql("EXPLAIN ANALYZE SELECT * FROM wide").await);

    assert!(short.len() < SHORT, "{} characters", short.len());
    assert!(short.contains("more)"), "{short}");
    assert!(!short.contains("c9000"), "{short}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_explain_routes_cut_the_column_lists() {
    let rt = wide_runtime("wide-explain-routes").await;
    let sql = "SELECT * FROM wide".to_string();

    let explained = rt
        .runtime
        .explain_query(Query::sql(sql.clone()), rt.admin())
        .await
        .unwrap();
    assert!(explained.len() < SHORT, "{} characters", explained.len());
    let json: serde_json::Value = serde_json::from_str(&explained).expect("still JSON");
    assert!(json.is_array() || json.is_object(), "{explained}");
    assert!(explained.contains("more)"), "{explained}");
    assert!(!explained.contains("c9000"), "{explained}");

    let analyzed = rt
        .runtime
        .explain_analyze_query(Query::sql(sql), rt.admin())
        .await
        .unwrap();
    assert!(analyzed.len() < SHORT, "{} characters", analyzed.len());
    assert!(analyzed.contains("more)"), "{analyzed}");
    assert!(!analyzed.contains("c9000"), "{analyzed}");
}
