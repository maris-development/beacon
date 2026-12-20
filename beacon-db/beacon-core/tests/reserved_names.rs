//! The `db://` store holds folders of Beacon next to the table folders:
//! `__functions`, `__crawlers__`, `__beacon_secrets__` and `__materialized__`.
//!
//! `DROP TABLE` deletes the folder with the name of the table. So a table with the
//! name of such a folder must not delete the objects that the folder holds.

use crate::common;

use beacon_core::runtime_builder::RuntimeBuilder;
use common::{column_strings, restartable_runtime, scalar_i64, TestRuntime};

fn unchanged(builder: RuntimeBuilder) -> RuntimeBuilder {
    builder
}

/// Try to create and drop a table with `name`. A refusal is a correct result too.
async fn create_and_drop_table(rt: &TestRuntime, name: &str) {
    let _ = rt
        .try_sql(&format!(r#"CREATE TABLE "{name}" (id BIGINT)"#))
        .await;
    let _ = rt.try_sql(&format!(r#"DROP TABLE "{name}""#)).await;
}

const RESERVED_NAMES: [&str; 4] = [
    "__functions",
    "__crawlers__",
    "__beacon_secrets__",
    "__materialized__",
];

fn create_statements(name: &str) -> [String; 5] {
    [
        format!(r#"CREATE TABLE "{name}" (id BIGINT)"#),
        format!(r#"CREATE EXTERNAL TABLE "{name}" STORED AS CSV LOCATION 'obs/'"#),
        format!(r#"CREATE VIEW "{name}" AS SELECT 1 AS id"#),
        format!(r#"CREATE MATERIALIZED VIEW "{name}" AS SELECT 1 AS id"#),
        format!(r#"CREATE FUNCTION "{name}"(x BIGINT) RETURNS BIGINT RETURN x + 1"#),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_create_statement_refuses_a_reserved_name() {
    let rt = common::runtime("reserved-refused").await;
    common::write_file(&rt.datasets_dir().join("obs/a.csv"), "id\n1\n");

    for name in RESERVED_NAMES {
        for statement in create_statements(name) {
            let Err(error) = rt.try_sql(&statement).await else {
                panic!("should refuse the name: {statement}");
            };
            let message = error.to_string();
            assert!(
                message.contains("is reserved"),
                "the error should say that the name is reserved: {statement}: {message}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_named_functions_does_not_delete_the_stored_functions() {
    let rt = restartable_runtime("reserved-functions", unchanged).await;
    rt.sql("CREATE FUNCTION plus_one(x BIGINT) RETURNS BIGINT RETURN x + 1")
        .await;

    create_and_drop_table(&rt, "__functions").await;
    let rt = rt.restart().await;

    assert_eq!(scalar_i64(&rt.sql("SELECT plus_one(41)").await), 42);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_table_named_crawlers_does_not_delete_the_stored_crawlers() {
    let rt = restartable_runtime("reserved-crawlers", unchanged).await;
    rt.sql("CREATE CRAWLER keepc ON 'keep_src/'").await;

    create_and_drop_table(&rt, "__crawlers__").await;
    let rt = rt.restart().await;

    assert_eq!(column_strings(&rt.sql("SHOW CRAWLERS").await, 0), ["keepc"]);
}
