//! Tests for `EXPLAIN` of the statements that change something.

use arrow::util::pretty::pretty_format_batches;

use super::attached_catalogs::{run_sql, sql_error, try_sql};
use crate::plan_validator::{allow_all, unprivileged};
use crate::query::Query;
use crate::runtime::test_support::{build_runtime, test_runtime};
use crate::runtime::Runtime;

/// The rows of `sql` as text.
async fn text(runtime: &Runtime, sql: &str) -> String {
    let rows = run_sql(runtime, sql).await;
    pretty_format_batches(&rows).unwrap().to_string()
}

/// Each statement that writes rows, its plan node, and the sum of `t.id` after it.
const WRITES: &[(&str, &str, i64)] = &[
    ("INSERT INTO t VALUES (2)", "LanceDataSink", 3),
    (
        "UPDATE t SET id = 5 WHERE id = 1",
        "ReplaceTableContentsExec",
        7,
    ),
    ("DELETE FROM t WHERE id = 2", "ReplaceTableContentsExec", 5),
    (
        "CREATE TABLE u AS SELECT id FROM t",
        "CreateTableExec: name=u",
        5,
    ),
];

#[tokio::test(flavor = "multi_thread")]
async fn only_explain_analyze_runs_the_write() {
    let rt = test_runtime().await;
    run_sql(&rt.runtime, "CREATE TABLE t AS SELECT 1 AS id").await;
    let mut before = 1;
    for (sql, node, after) in WRITES {
        for (explain, sum) in [("EXPLAIN", before), ("EXPLAIN ANALYZE", *after)] {
            let plan = text(&rt.runtime, &format!("{explain} {sql}")).await;
            assert!(plan.contains(node), "{explain} {sql}:\n{plan}");
            let rows = text(&rt.runtime, "SELECT 'sum=' || sum(id) AS s FROM t").await;
            assert!(rows.contains(&format!("sum={sum} ")), "{sql}:\n{rows}");
        }
        before = *after;
    }
    assert!(text(&rt.runtime, "SELECT * FROM u").await.contains("| 5 "));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_calls_the_catalog_has_no_plan() {
    let rt = test_runtime().await;
    run_sql(&rt.runtime, "CREATE TABLE t (id BIGINT)").await;
    for sql in [
        "DROP TABLE t",
        "ALTER TABLE t ADD COLUMN b INT",
        "CREATE VIEW v AS SELECT * FROM t",
        "CREATE TABLE u (id BIGINT)",
    ] {
        for explain in ["EXPLAIN", "EXPLAIN ANALYZE"] {
            let error = sql_error(&rt.runtime, &format!("{explain} {sql}")).await;
            assert!(
                error.contains("EXPLAIN supports"),
                "{explain} {sql}: {error}"
            );
        }
        let query = Query::sql(sql.to_string());
        let plan = rt.runtime.explain_analyze_query(query, allow_all()).await;
        assert!(plan.unwrap_err().to_string().contains("no plan"), "{sql}");
    }
    // Each statement still works, so none of them ran.
    for sql in [
        "CREATE VIEW v AS SELECT * FROM t",
        "CREATE TABLE u (id BIGINT)",
    ] {
        run_sql(&rt.runtime, sql).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_does_not_go_around_the_privileges() {
    let rt = test_runtime().await;
    run_sql(&rt.runtime, "CREATE TABLE t (id BIGINT)").await;
    for sql in ["EXPLAIN ANALYZE DELETE FROM t", "EXPLAIN DELETE FROM t"] {
        let query = Query::sql(sql.to_string());
        let error = rt.runtime.run_query(query, unprivileged()).await.err();
        let error = error.expect("the statement is refused").to_string();
        assert!(error.contains("super-user"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_only_database_refuses_explain_analyze_of_a_write() {
    let root = tempfile::tempdir().unwrap();
    let mut runtime = build_runtime(root.path(), None).await;
    run_sql(&runtime, "CREATE TABLE t AS SELECT 1 AS id").await;
    runtime.read_only = true;
    for (sql, _, _) in WRITES {
        let error = sql_error(&runtime, &format!("EXPLAIN ANALYZE {sql}")).await;
        assert!(error.contains("read-only"), "{sql}: {error}");
        try_sql(&runtime, &format!("EXPLAIN {sql}"))
            .await
            .expect(sql);
    }
    try_sql(&runtime, "EXPLAIN ANALYZE SELECT * FROM t")
        .await
        .unwrap();
}
