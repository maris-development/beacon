//! The schema merge rule of an external table: its own `type_widening` keys, or the rule of the runtime.

use crate::common;

use beacon_type_widening::TypeConflict;
use common::{column_strings, runtime, runtime_with, write_file, TestRuntime};

/// Two CSV files that type `temp` as a number and as text.
fn write_conflicting_csv(rt: &TestRuntime) {
    write_file(&rt.datasets_dir().join("obs/a.csv"), "temp\n1.5\n");
    write_file(&rt.datasets_dir().join("obs/b.csv"), "temp\nabc\n");
}

/// The type and the values of `temp`, with `NULL` for a null value.
async fn temp_column(rt: &TestRuntime) -> (Vec<String>, Vec<String>) {
    let batches = rt
        .sql(
            "SELECT arrow_typeof(temp), COALESCE(CAST(temp AS VARCHAR), 'NULL') \
             FROM obs ORDER BY temp NULLS LAST",
        )
        .await;
    (column_strings(&batches, 0), column_strings(&batches, 1))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_the_keys_uses_the_runtime_rule() {
    let rt = runtime_with("widening-runtime-rule", |builder| {
        builder.with_type_conflict(TypeConflict::KeepFirst)
    })
    .await;
    write_conflicting_csv(&rt);

    rt.sql("CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION 'obs/' OPTIONS ('has_header' 'true')")
        .await;

    let (types, values) = temp_column(&rt).await;
    assert_eq!(types, ["Float64", "Float64"]);
    assert_eq!(values, ["1.5", "NULL"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_without_the_keys_refuses_a_conflict_under_the_default_rule() {
    let rt = runtime("widening-default-rule").await;
    write_conflicting_csv(&rt);

    let error = rt
        .try_sql(
            "CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION 'obs/' OPTIONS ('has_header' 'true')",
        )
        .await
        .expect_err("the default rule refuses a number beside text");

    assert!(format!("{error:#}").contains("temp"), "{error:#}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_table_keys_apply_to_the_scan_under_another_runtime_rule() {
    let rt = runtime("widening-table-rule").await;
    write_conflicting_csv(&rt);

    rt.sql(
        "CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION 'obs/' \
         OPTIONS ('has_header' 'true', 'type_widening_on_conflict' 'keep_first')",
    )
    .await;

    // The CSV reader parses a file as text under `keep_first`, so `abc` reads as null and not as a parse error.
    let (types, values) = temp_column(&rt).await;
    assert_eq!(types, ["Float64", "Float64"]);
    assert_eq!(values, ["1.5", "NULL"]);
}
