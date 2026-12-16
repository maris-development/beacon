//! The log lines of one query carry its id, from the start event to the end event.
//!
//! The query runs on the executor threads, so a thread-local subscriber sees
//! nothing. This file installs a global one. A test binary holds one global
//! subscriber, so it also gets the logs of the other tests. The tests filter on the query id.

use crate::common;

use std::io::Write;
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;

use beacon_core::query::Query;
use common::runtime;
use futures::TryStreamExt;

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The global log buffer, installed on the first call.
fn logs() -> &'static LogBuffer {
    static LOGS: OnceLock<LogBuffer> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = LogBuffer::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).expect("one global subscriber");
        logs
    })
}

/// The log lines that name `query_id`.
fn lines_of(query_id: uuid::Uuid) -> Vec<String> {
    let text = String::from_utf8(logs().0.lock().clone()).unwrap();
    let id = format!("query_id={query_id}");
    text.lines()
        .filter(|line| line.contains(&id))
        .map(str::to_string)
        .collect()
}

fn sql(text: &str) -> Query {
    serde_json::from_value(serde_json::json!({ "sql": text })).expect("a SQL query")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_streamed_query_logs_its_start_and_its_end_with_its_id() {
    logs();
    let rt = runtime("query-logs-stream").await;

    let result = rt
        .runtime
        .run_query(sql("SELECT * FROM (VALUES (1), (2), (3)) AS t(v)"), rt.admin())
        .await
        .expect("the query runs");
    let query_id = result.query_id;
    let batches: Vec<_> = result
        .into_record_stream()
        .expect("a row stream")
        .try_collect()
        .await
        .expect("the stream drains");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 3);

    let lines = lines_of(query_id);
    let started: Vec<_> = lines.iter().filter(|l| l.contains("query started")).collect();
    let finished: Vec<_> = lines.iter().filter(|l| l.contains("query finished")).collect();
    assert_eq!(started.len(), 1, "one start event:\n{lines:#?}");
    assert_eq!(finished.len(), 1, "one end event:\n{lines:#?}");
    assert!(started[0].contains("INFO"), "the start is at info: {}", started[0]);
    assert!(finished[0].contains("rows=3"), "the end records the rows: {}", finished[0]);
    assert!(finished[0].contains("duration_ms="), "and the duration: {}", finished[0]);
    assert!(finished[0].contains("bytes="), "and the bytes: {}", finished[0]);
    assert!(
        !lines.iter().any(|l| l.contains("query cancelled")),
        "a drained query is not cancelled:\n{lines:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_start_event_holds_the_sql_text_one_time() {
    logs();
    let rt = runtime("query-logs-sql-text").await;

    let result = rt
        .runtime
        .run_query(
            sql("SELECT v AS sql_text_marker\nFROM (VALUES (1)) AS t(v)"),
            rt.admin(),
        )
        .await
        .expect("the query runs");
    let query_id = result.query_id;
    let _: Vec<_> = result
        .into_record_stream()
        .expect("a row stream")
        .try_collect()
        .await
        .expect("the stream drains");

    let lines = lines_of(query_id);
    let with_text: Vec<_> = lines.iter().filter(|l| l.contains("sql_text_marker")).collect();
    assert_eq!(with_text.len(), 1, "one line holds the text:\n{lines:#?}");
    assert!(with_text[0].contains("query started"), "{}", with_text[0]);
    assert!(
        with_text[0].contains(r#"sql="SELECT v AS sql_text_marker\nFROM (VALUES (1)) AS t(v)""#),
        "the text is one escaped field: {}",
        with_text[0]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_does_not_parse_logs_its_text() {
    logs();
    let rt = runtime("query-logs-no-parse").await;

    rt.runtime
        .run_query(sql("SELEC no_parse_log_marker"), rt.admin())
        .await
        .err()
        .expect("the query fails");

    let text = String::from_utf8(logs().0.lock().clone()).unwrap();
    assert!(
        text.lines().any(|l| l.contains("query started")
            && l.contains(r#"sql="SELEC no_parse_log_marker""#)),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_query_logs_its_body_in_the_query_field() {
    logs();
    let rt = runtime("query-logs-json").await;

    // The table does not exist. The start event comes before the plan.
    let query: Query = serde_json::from_value(serde_json::json!({
        "select": [{ "column": "json_log_marker" }],
        "from": "no_such_table_for_json_logs"
    }))
    .expect("a JSON query");
    let _ = rt.runtime.run_query(query, rt.admin()).await;

    let text = String::from_utf8(logs().0.lock().clone()).unwrap();
    assert!(
        text.lines().any(|l| l.contains("query started")
            && l.contains("query=")
            && l.contains("json_log_marker")),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_result_logs_a_cancel() {
    logs();
    let rt = runtime("query-logs-cancel").await;

    let result = rt
        .runtime
        .run_query(sql("SELECT * FROM (VALUES (1), (2)) AS t(v)"), rt.admin())
        .await
        .expect("the query runs");
    let query_id = result.query_id;
    drop(result);

    let lines = lines_of(query_id);
    assert_eq!(
        lines.iter().filter(|l| l.contains("query cancelled")).count(),
        1,
        "one cancel event:\n{lines:#?}"
    );
    assert!(
        !lines.iter().any(|l| l.contains("query finished")),
        "a dropped query does not finish:\n{lines:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_output_query_logs_its_end() {
    logs();
    let rt = runtime("query-logs-file").await;

    let query: Query = serde_json::from_value(serde_json::json!({
        "sql": "SELECT * FROM (VALUES (1), (2)) AS t(v)",
        "output": { "format": "csv" }
    }))
    .expect("a SQL query with an output format");
    let result = rt.runtime.run_query(query, rt.admin()).await.expect("the query runs");

    let lines = lines_of(result.query_id);
    let finished: Vec<_> = lines.iter().filter(|l| l.contains("query finished")).collect();
    assert_eq!(finished.len(), 1, "one end event:\n{lines:#?}");
    assert!(finished[0].contains("rows=2"), "the end records the rows: {}", finished[0]);
    assert!(
        lines.iter().any(|l| l.contains("query started") && l.contains("output=\"csv\"")),
        "the span names the output format:\n{lines:#?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_does_not_plan_logs_a_failure() {
    logs();
    let rt = runtime("query-logs-fail").await;

    let error = rt
        .runtime
        .run_query(sql("SELECT * FROM no_such_table_for_logs"), rt.admin())
        .await
        .err()
        .expect("the query fails");

    // The caller gets no id for a failed query, so find the failure by the error text.
    let text = String::from_utf8(logs().0.lock().clone()).unwrap();
    let failed: Vec<_> = text
        .lines()
        .filter(|l| l.contains("query failed") && l.contains("no_such_table_for_logs"))
        .collect();
    assert_eq!(failed.len(), 1, "one failure event for: {error}\n{text}");
    assert!(failed[0].contains("WARN"), "a failure is a warning: {}", failed[0]);
    assert!(failed[0].contains("query_id="), "and it names the query: {}", failed[0]);
}
