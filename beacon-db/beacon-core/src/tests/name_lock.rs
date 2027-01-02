//! Tests for the lock of a table name: statements for one name run one by one.

use std::time::Duration;

use beacon_catalog::attached_catalogs::lock_table_name;
use beacon_local_catalog::local_catalog::lance_warehouse;
use beacon_local_catalog::table_name::table_reference;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::attached_catalogs::{run_sql, sql_error, try_sql};
use crate::runtime::test_support::{test_runtime, TestRt};
use crate::runtime::Runtime;

/// A deadline that only a statement that waits forever reaches.
const DEADLINE: Duration = Duration::from_secs(30);

/// Runs all `statements` at the same time, and returns the number that succeeds.
async fn successes(rt: &TestRt, statements: &[&'static str]) -> usize {
    let mut tasks = JoinSet::new();
    for &sql in statements {
        let runtime = rt.runtime.clone();
        tasks.spawn(async move { try_sql(&runtime, sql).await.is_ok() });
    }
    let results = timeout(DEADLINE, tasks.join_all()).await;
    let mut count = 0;
    for succeeded in results.expect("no statement waits forever") {
        count += usize::from(succeeded);
    }
    count
}

/// Starts `sql`, and cancels it as an admin `delay` after it is in the query list.
///
/// Returns whether the user gets "query cancelled".
async fn cancel_after(runtime: &Runtime, sql: &'static str, delay: Duration) -> bool {
    let started = runtime.clone();
    let task = tokio::spawn(async move { try_sql(&started, sql).await });
    while runtime.running_queries().is_empty() && !task.is_finished() {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(delay).await;
    for query in runtime.running_queries() {
        runtime.cancel_query(query.query_id);
    }
    let result = timeout(DEADLINE, task).await.expect("the statement ends");
    match result.unwrap() {
        Ok(_) => false,
        Err(error) => error.to_string().contains("query cancelled"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn each_statement_waits_for_the_lock_of_its_name() {
    let rt = test_runtime().await;
    let source = rt.root.path().join("datasets/obs");
    std::fs::create_dir_all(&source).unwrap();
    std::fs::write(source.join("a.csv"), "id\n1\n").unwrap();
    run_sql(&rt.runtime, "CREATE TABLE obs (id BIGINT)").await;
    run_sql(&rt.runtime, "CREATE CRAWLER c ON 'obs/'").await;

    let _lock = lock_table_name(&rt.runtime.session_ctx, &table_reference("obs"))
        .await
        .unwrap();
    for sql in [
        "CREATE TABLE obs (id BIGINT)",
        "CREATE TABLE beacon.public.obs AS SELECT 1 AS id",
        "CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION 'obs/'",
        "CREATE VIEW obs AS SELECT 1 AS id",
        "CREATE MATERIALIZED VIEW obs AS SELECT 1 AS id",
        "ALTER TABLE obs ADD COLUMN depth DOUBLE",
        "REFRESH obs",
        "RUN CRAWLER c",
        "DROP VIEW obs",
        "DROP TABLE public.obs",
    ] {
        let result = timeout(Duration::from_millis(300), try_sql(&rt.runtime, sql)).await;
        assert!(result.is_err(), "{sql} does not wait: {result:?}");
    }
    run_sql(&rt.runtime, "CREATE TABLE other (id BIGINT)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_of_many_creates_succeeds() {
    let rt = test_runtime().await;
    for (create, drop) in [
        ("CREATE TABLE a (id BIGINT)", "DROP TABLE a"),
        ("CREATE VIEW a AS SELECT 1 AS id", "DROP VIEW a"),
        (
            "CREATE MATERIALIZED VIEW a AS SELECT 1 AS id",
            "DROP TABLE a",
        ),
    ] {
        for _ in 0..5 {
            assert_eq!(successes(&rt, &[create; 8]).await, 1, "{create}");
            run_sql(&rt.runtime, drop).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_does_not_bring_a_dropped_table_back() {
    let rt = test_runtime().await;
    for _ in 0..10 {
        run_sql(&rt.runtime, "CREATE MATERIALIZED VIEW m AS SELECT 1 AS id").await;
        successes(&rt, &["REFRESH m", "DROP TABLE m"]).await;
        let error = sql_error(&rt.runtime, "SELECT * FROM m").await;
        assert!(error.contains("not found"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drop_of_the_comments_table_does_not_wait_forever() {
    let rt = test_runtime().await;
    run_sql(&rt.runtime, "CREATE TABLE a (id BIGINT)").await;
    for _ in 0..10 {
        let statements = [
            "COMMENT ON TABLE a IS 'one'",
            "DROP TABLE __beacon_comments",
            "COMMENT ON TABLE __beacon_comments IS 'two'",
        ];
        successes(&rt, &statements).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_drop_completes_or_does_nothing() {
    let rt = test_runtime().await;
    let mut cancelled = 0;
    for round in 0..20 {
        run_sql(&rt.runtime, "CREATE TABLE IF NOT EXISTS a (id BIGINT)").await;
        run_sql(&rt.runtime, "COMMENT ON TABLE a IS 'text'").await;
        let delay = Duration::from_micros(500 * round);
        cancelled += usize::from(cancel_after(&rt.runtime, "DROP TABLE a", delay).await);
    }
    assert!(cancelled > 0);
    // A name that is not free gives an error here or in a round above.
    run_sql(&rt.runtime, "CREATE TABLE IF NOT EXISTS a (id BIGINT)").await;
    run_sql(&rt.runtime, "INSERT INTO a VALUES (1)").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_is_cancelled_during_its_wait_does_nothing() {
    let rt = test_runtime().await;
    let session = &rt.runtime.session_ctx;
    let wait = Duration::from_millis(300);
    run_sql(&rt.runtime, "CREATE TABLE a (id BIGINT)").await;

    let lock = lock_table_name(session, &table_reference("a"))
        .await
        .unwrap();
    assert!(cancel_after(&rt.runtime, "DROP TABLE a", wait).await);
    drop(lock);

    // An `INSERT` holds this lock.
    let write_lock = lance_warehouse(session)
        .unwrap()
        .lock("db:///lance/beacon/a.lance");
    let write_guard = write_lock.lock().await;
    assert!(cancel_after(&rt.runtime, "ALTER TABLE a ADD COLUMN b BIGINT", wait).await);
    drop(write_guard);
    run_sql(&rt.runtime, "ALTER TABLE a ADD COLUMN b DOUBLE").await;

    // The lock is free, so a `DROP` that still waits runs before this one.
    let error = sql_error(&rt.runtime, "CREATE TABLE a (id BIGINT)").await;
    assert!(error.contains("already exists"), "{error}");
}
