//! The runtime lists its live queries and cancels one by id.
//!
//! The slow queries here run for minutes without a cancel, so each wait has a deadline.

use crate::common;

use std::time::{Duration, Instant};

use beacon_core::query::Query;
use beacon_core::query_registry::QueryState;
use beacon_core::runtime::Runtime;
use common::runtime;
use futures::StreamExt;
use serde_json::json;

/// About 2e10 join matches: runs for minutes and the join never yields.
const SLOW_COUNT: &str = "SELECT count(*) FROM \
    (SELECT value % 2 AS k FROM generate_series(1, 200000)) a JOIN \
    (SELECT value % 2 AS k FROM generate_series(1, 200000)) b USING (k)";
/// 1e10 rows of output: the client is always slower than the query.
const MANY_ROWS: &str = "SELECT a.value FROM generate_series(1, 100000) a \
    CROSS JOIN generate_series(1, 100000) b";

const DEADLINE: Duration = Duration::from_secs(10);

/// Waits until `condition` holds. Panics with `what` at the deadline.
async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < DEADLINE, "timeout: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A small query answers, so the query workers are free.
async fn assert_select_1_answers(rt: &common::TestRuntime) {
    let batches = tokio::time::timeout(DEADLINE, rt.sql("SELECT 1"))
        .await
        .expect("SELECT 1 answers");
    assert_eq!(common::total_rows(&batches), 1);
}

fn with_parquet_output(sql: &str) -> Query {
    let mut query = Query::sql(sql.to_string());
    query.output = Some(serde_json::from_value(json!({ "format": "parquet" })).unwrap());
    query
}

/// Runs `query` in a task of its own and waits until the runtime lists it.
async fn spawn_listed(
    runtime: &Runtime,
    query: Query,
) -> (tokio::task::JoinHandle<anyhow::Result<()>>, uuid::Uuid) {
    let task = tokio::spawn({
        let runtime = runtime.clone();
        async move {
            let result = runtime
                .run_query(query, beacon_core::plan_validator::allow_all())
                .await?;
            // A statement can give its outcome as a stream. Drain it, as a client does.
            if let beacon_core::query_result::QueryOutput::Stream(mut stream) = result.query_output
            {
                while let Some(batch) = stream.next().await {
                    batch?;
                }
            }
            Ok(())
        }
    });
    let start = Instant::now();
    loop {
        if let [query] = runtime.running_queries().as_slice() {
            return (task, query.query_id);
        }
        if task.is_finished() {
            panic!("the query ended before the list showed it: {:?}", task.await);
        }
        assert!(start.elapsed() < DEADLINE, "timeout: the query is listed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_streamed_query_is_listed_until_it_is_drained() {
    let rt = runtime("query-cancel-listed").await;
    let result = rt
        .runtime
        .run_query(Query::sql(MANY_ROWS.to_string()), rt.admin())
        .await
        .unwrap();
    let query_id = result.query_id;
    let mut stream = result.into_record_stream().unwrap();

    let row = rt.runtime.running_query(query_id).expect("a live query");
    assert_eq!(row.state, QueryState::Running);
    assert_eq!(row.username, rt.admin().caller());
    assert!(row.query.to_string().contains("generate_series"), "{}", row.query);

    stream.next().await.unwrap().unwrap();
    wait_until("the output rows count", || {
        rt.runtime.running_query(query_id).unwrap().result_num_rows > 0
    })
    .await;
    assert!(rt.runtime.running_query(query_id).unwrap().input_rows > 0);

    drop(stream);
    wait_until("the query leaves the list", || {
        rt.runtime.running_queries().is_empty()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_stops_a_join_that_never_yields() {
    let rt = runtime("query-cancel-join").await;
    let result = rt
        .runtime
        .run_query(Query::sql(SLOW_COUNT.to_string()), rt.admin())
        .await
        .unwrap();
    let query_id = result.query_id;
    let mut stream = result.into_record_stream().unwrap();
    let reader = tokio::spawn(async move { stream.next().await });

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(rt.runtime.cancel_query(query_id));

    let item = tokio::time::timeout(DEADLINE, reader)
        .await
        .expect("the cancel ends the query")
        .unwrap();
    let error = item.expect("an error item").unwrap_err();
    assert!(error.to_string().contains("query cancelled"), "{error}");

    wait_until("the query leaves the list", || {
        rt.runtime.running_queries().is_empty()
    })
    .await;
    assert_select_1_answers(&rt).await;
    assert!(!rt.runtime.cancel_query(query_id));
    let failed = rt.sql("SELECT * FROM beacon.system.failed_queries").await;
    assert_eq!(common::total_rows(&failed), 0, "a cancel is not a failure");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_stream_stops_a_join_that_never_yields() {
    let rt = runtime("query-cancel-drop").await;
    let result = rt
        .runtime
        .run_query(Query::sql(SLOW_COUNT.to_string()), rt.admin())
        .await
        .unwrap();
    let mut stream = result.into_record_stream().unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .is_err(),
        "the join is still busy"
    );
    drop(stream);

    wait_until("the query leaves the list", || {
        rt.runtime.running_queries().is_empty()
    })
    .await;
    assert_select_1_answers(&rt).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_stops_a_query_with_a_file_output() {
    let rt = runtime("query-cancel-file").await;
    let (task, query_id) = spawn_listed(&rt.runtime, with_parquet_output(SLOW_COUNT)).await;

    assert!(rt.runtime.cancel_query(query_id));

    let error = tokio::time::timeout(DEADLINE, task)
        .await
        .expect("the cancel ends the query")
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("query cancelled"), "{error}");
    assert!(rt.runtime.running_queries().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_request_stops_a_query_with_a_file_output() {
    let rt = runtime("query-cancel-file-drop").await;
    let (task, _) = spawn_listed(&rt.runtime, with_parquet_output(SLOW_COUNT)).await;

    task.abort();

    wait_until("the query leaves the list", || {
        rt.runtime.running_queries().is_empty()
    })
    .await;
    assert_select_1_answers(&rt).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_stops_a_statement_without_rows() {
    let rt = runtime("query-cancel-ctas").await;
    let sql = format!("CREATE TABLE cancelled_ctas AS {SLOW_COUNT}");
    let (task, query_id) = spawn_listed(&rt.runtime, Query::sql(sql)).await;

    assert!(rt.runtime.cancel_query(query_id));

    let error = tokio::time::timeout(DEADLINE, task)
        .await
        .expect("the cancel ends the statement")
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("query cancelled"), "{error}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_plan_leaves_no_entry() {
    let rt = runtime("query-cancel-failed-plan").await;
    assert!(rt.try_sql("SELECT * FROM no_such_table").await.is_err());
    assert!(rt.runtime.running_queries().is_empty());
}

/// About 2e8 join matches: some seconds of work in a statement without rows.
const WRITE_STATEMENT: &str = "CREATE MATERIALIZED VIEW kept_view AS SELECT count(*) AS n FROM \
    (SELECT value % 2 AS k FROM generate_series(1, 20000)) a JOIN \
    (SELECT value % 2 AS k FROM generate_series(1, 20000)) b USING (k)";

/// A write statement completes when its caller leaves, so it is never half applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_request_does_not_stop_a_write_statement() {
    let rt = runtime("query-cancel-write-drop").await;
    let (task, _) = spawn_listed(&rt.runtime, Query::sql(WRITE_STATEMENT.to_string())).await;

    task.abort();

    let start = Instant::now();
    while !rt.runtime.running_queries().is_empty() {
        assert!(start.elapsed() < Duration::from_secs(120), "the statement ends");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let batches = rt.sql("SELECT n FROM kept_view").await;
    assert_eq!(common::total_rows(&batches), 1);
}

/// An admin cancel still stops a write statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_stops_a_write_statement() {
    let rt = runtime("query-cancel-write").await;
    let sql = format!("CREATE MATERIALIZED VIEW stopped_view AS {SLOW_COUNT}");
    let (task, query_id) = spawn_listed(&rt.runtime, Query::sql(sql)).await;

    assert!(rt.runtime.cancel_query(query_id));

    let error = tokio::time::timeout(DEADLINE, task)
        .await
        .expect("the cancel ends the statement")
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("query cancelled"), "{error}");
}

/// `explain_analyze_query` runs the plan in full, so the list shows it and a cancel stops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explain_analyze_is_listed_and_cancelled() {
    let rt = runtime("query-cancel-explain-analyze").await;
    let task = tokio::spawn({
        let runtime = rt.runtime.clone();
        let validator = rt.admin();
        async move {
            runtime
                .explain_analyze_query(Query::sql(SLOW_COUNT.to_string()), validator)
                .await
        }
    });
    wait_until("the explain analyze is listed", || {
        rt.runtime.running_queries().len() == 1
    })
    .await;
    let query_id = rt.runtime.running_queries()[0].query_id;

    assert!(rt.runtime.cancel_query(query_id));

    let error = tokio::time::timeout(DEADLINE, task)
        .await
        .expect("the cancel ends the explain analyze")
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("query cancelled"), "{error}");
    assert!(rt.runtime.running_queries().is_empty());
}
