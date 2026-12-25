//! Tests for the startup migrations: the runner, and the move of the old comment and crawler files.

use std::path::Path as FsPath;
use std::sync::{Arc, Mutex};

use arrow::array::{Array, AsArray};
use beacon_datafusion_ext::consts::DEFAULT_DB_STORE_URL_OBJECT_URL;
use beacon_planner::migrations::{run_pending, Migration};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStore, ObjectStoreExt};

use crate::plan_validator::allow_all;
use crate::query::Query;
use crate::runtime::test_support::{build_runtime, test_runtime};
use crate::runtime::Runtime;

/// The rows of `sql` as text, with the columns joined by `|`.
async fn rows(runtime: &Runtime, sql: &str) -> Vec<String> {
    let batches: Vec<_> = runtime
        .run_query(Query::sql(sql.to_string()), allow_all())
        .await
        .expect("sql should run")
        .into_record_stream()
        .expect("streamed result")
        .try_collect()
        .await
        .expect("sql should drain");
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let mut parts = Vec::new();
            for column in batch.columns() {
                let column = column.as_string::<i32>();
                parts.push(if column.is_null(row) {
                    ""
                } else {
                    column.value(row)
                });
            }
            rows.push(parts.join("|"));
        }
    }
    rows
}

const COMMENTS: &str = "SELECT table_name, column_name, comment FROM beacon.system.comments";
const APPLIED: &str = "SELECT name FROM __beacon_migrations ORDER BY name";

fn db_store(runtime: &Runtime) -> Arc<dyn ObjectStore> {
    runtime
        .session_ctx
        .runtime_env()
        .object_store(DEFAULT_DB_STORE_URL_OBJECT_URL.clone())
        .expect("the db store")
}

async fn write_db_file(runtime: &Runtime, path: &str, text: &str) {
    db_store(runtime)
        .put(&Path::from(path), text.to_string().into_bytes().into())
        .await
        .expect("write the file");
}

/// Starts Beacon over the database file in `dir`.
async fn open(dir: &FsPath) -> Runtime {
    build_runtime(dir, Some(dir.join("beacon.db"))).await
}

/// A database that has the `files` of 2.1.0 and no record of a migration.
async fn old_database(dir: &FsPath, files: &[(&str, &str)]) {
    let runtime = open(dir).await;
    for (path, text) in files {
        write_db_file(&runtime, path, text).await;
    }
    rows(&runtime, "DROP TABLE __beacon_migrations").await;
}

/// The `name|target_prefix|options` of each loaded crawler.
async fn crawlers(runtime: &Runtime) -> Vec<String> {
    let batches: Vec<_> = runtime
        .run_query(Query::sql("SHOW CRAWLERS".to_string()), allow_all())
        .await
        .expect("SHOW CRAWLERS should run")
        .into_record_stream()
        .expect("streamed result")
        .try_collect()
        .await
        .expect("SHOW CRAWLERS should drain");
    let mut crawlers = Vec::new();
    for batch in &batches {
        let names = batch["name"].as_string::<i32>();
        let prefixes = batch["target_prefix"].as_string::<i32>();
        let options = batch["options"].as_string::<i32>();
        for row in 0..batch.num_rows() {
            crawlers.push(format!(
                "{}|{}|{}",
                names.value(row),
                prefixes.value(row),
                options.value(row)
            ));
        }
    }
    crawlers
}

/// Adds its name to the log. It fails while `fails` is set.
struct Logged {
    name: &'static str,
    fails: bool,
    log: Arc<Mutex<Vec<&'static str>>>,
}

#[async_trait::async_trait]
impl Migration for Logged {
    fn name(&self) -> &'static str {
        self.name
    }

    async fn run(&self, _session: &Arc<SessionContext>) -> anyhow::Result<()> {
        self.log.lock().unwrap().push(self.name);
        anyhow::ensure!(!self.fails, "no luck");
        Ok(())
    }
}

fn logged(
    steps: &[(&'static str, bool)],
    log: &Arc<Mutex<Vec<&'static str>>>,
) -> Vec<Box<dyn Migration>> {
    let mut migrations: Vec<Box<dyn Migration>> = Vec::new();
    for (name, fails) in steps {
        migrations.push(Box::new(Logged {
            name,
            fails: *fails,
            log: log.clone(),
        }));
    }
    migrations
}

#[tokio::test(flavor = "multi_thread")]
async fn each_migration_runs_one_time_and_in_order() {
    let rt = test_runtime().await;
    let session = &rt.runtime.session_ctx;
    let log = Arc::new(Mutex::new(Vec::new()));

    run_pending(session, &logged(&[("b", false), ("a", false)], &log))
        .await
        .unwrap();
    assert_eq!(*log.lock().unwrap(), ["b", "a"]);

    run_pending(
        session,
        &logged(&[("b", false), ("a", false), ("c", false)], &log),
    )
    .await
    .unwrap();
    assert_eq!(*log.lock().unwrap(), ["b", "a", "c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_stops_the_later_migrations_until_the_next_run() {
    let rt = test_runtime().await;
    let session = &rt.runtime.session_ctx;
    let log = Arc::new(Mutex::new(Vec::new()));

    let error = run_pending(
        session,
        &logged(&[("a", false), ("b", true), ("c", false)], &log),
    )
    .await
    .expect_err("b fails");
    let error = format!("{error:#}");
    assert!(
        error.contains("'b'") && error.contains("no luck"),
        "{error}"
    );
    assert_eq!(*log.lock().unwrap(), ["a", "b"]);

    run_pending(
        session,
        &logged(&[("a", false), ("b", false), ("c", false)], &log),
    )
    .await
    .unwrap();
    assert_eq!(*log.lock().unwrap(), ["a", "b", "b", "c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_start_records_the_migration_and_its_time() {
    let rt = test_runtime().await;
    let sql = "SELECT name FROM __beacon_migrations \
               WHERE applied_at > now() - INTERVAL '1 hour' AND applied_at <= now() ORDER BY name";
    assert_eq!(
        rows(&rt.runtime, sql).await,
        ["comment_files_to_table", "crawler_files_to_table"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_start_moves_the_old_comment_files() {
    let dir = tempfile::tempdir().unwrap();
    old_database(
        dir.path(),
        &[
            (
                "obs/comments.json",
                r#"{"version":1,"table":"it's old","columns":{"depth":"in m","Odd \"x\"":"é"}}"#,
            ),
            (
                "café obs#1/comments.json",
                r#"{"version":1,"table":"old name"}"#,
            ),
        ],
    )
    .await;

    let runtime = open(dir.path()).await;
    assert_eq!(
        rows(&runtime, COMMENTS).await,
        [
            "café obs#1||old name",
            "obs||it's old",
            "obs|Odd \"x\"|é",
            "obs|depth|in m",
        ]
    );
    // An older Beacon can still read the files.
    let file = Path::from("obs/comments.json");
    assert!(db_store(&runtime).head(&file).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_newer_comment_wins_over_the_old_file() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path()).await;
    rows(&runtime, "CREATE TABLE obs (depth DOUBLE)").await;
    rows(&runtime, "COMMENT ON TABLE obs IS 'new'").await;
    drop(runtime);
    old_database(
        dir.path(),
        &[(
            "obs/comments.json",
            r#"{"version":1,"table":"old","columns":{"depth":"in m"}}"#,
        )],
    )
    .await;

    let runtime = open(dir.path()).await;
    assert_eq!(
        rows(&runtime, COMMENTS).await,
        ["obs||new", "obs|depth|in m"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_deleted_comment_does_not_come_back() {
    let dir = tempfile::tempdir().unwrap();
    old_database(
        dir.path(),
        &[("obs/comments.json", r#"{"version":1,"table":"old"}"#)],
    )
    .await;

    let runtime = open(dir.path()).await;
    assert_eq!(rows(&runtime, COMMENTS).await, ["obs||old"]);
    rows(&runtime, "COMMENT ON TABLE obs IS NULL").await;
    drop(runtime);

    let runtime = open(dir.path()).await;
    assert!(rows(&runtime, COMMENTS).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_file_does_not_stop_the_other_files() {
    let dir = tempfile::tempdir().unwrap();
    old_database(
        dir.path(),
        &[
            ("bad/comments.json", "not json"),
            ("future/comments.json", r#"{"version":9,"table":"unknown"}"#),
            ("obs/comments.json", r#"{"version":1,"table":"old"}"#),
        ],
    )
    .await;

    let runtime = open(dir.path()).await;
    assert_eq!(rows(&runtime, COMMENTS).await, ["obs||old"]);
    assert_eq!(
        rows(&runtime, APPLIED).await,
        ["comment_files_to_table", "crawler_files_to_table"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn many_comments_move_together() {
    let dir = tempfile::tempdir().unwrap();
    let mut columns = Vec::new();
    for index in 0..2500 {
        columns.push(format!(r#""c{index}":"text {index}""#));
    }
    let json = format!(r#"{{"version":1,"columns":{{{}}}}}"#, columns.join(","));
    old_database(dir.path(), &[("wide/comments.json", &json)]).await;

    let runtime = open(dir.path()).await;
    let moved = rows(&runtime, COMMENTS).await;
    assert_eq!(moved.len(), 2500);
    assert!(moved.contains(&"wide|c2499|text 2499".to_string()));
}

/// A crawler file as Beacon 2.1.0 writes it.
const ARGO_FILE: &str = r#"{
  "name": "argo",
  "target_prefix": "argo/",
  "format_filter": ["parquet", "nc"],
  "table_naming": "crawler_prefixed",
  "detect_partitions": false,
  "schedule_secs": 3600,
  "event_driven": false,
  "options": { "null_value": "it's \\N \"x\"" }
}"#;

#[tokio::test(flavor = "multi_thread")]
async fn the_start_moves_the_old_crawler_files() {
    let dir = tempfile::tempdir().unwrap();
    old_database(
        dir.path(),
        &[
            ("__crawlers__/argo.json", ARGO_FILE),
            ("__crawlers__/bad.json", "not json"),
        ],
    )
    .await;

    let expected = [r#"argo|argo/|{"null_value":"it's \\N \"x\""}"#];
    let runtime = open(dir.path()).await;
    assert_eq!(crawlers(&runtime).await, expected);
    // An older Beacon can still read the file.
    let file = Path::from("__crawlers__/argo.json");
    assert!(db_store(&runtime).head(&file).await.is_ok());
    drop(runtime);

    // The second start has the crawler from the table.
    let runtime = open(dir.path()).await;
    assert_eq!(crawlers(&runtime).await, expected);
    let stored = "SELECT name FROM __beacon_crawlers";
    assert_eq!(rows(&runtime, stored).await, ["argo"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_crawler_does_not_come_back() {
    let dir = tempfile::tempdir().unwrap();
    old_database(dir.path(), &[("__crawlers__/argo.json", ARGO_FILE)]).await;

    let runtime = open(dir.path()).await;
    rows(&runtime, "DROP CRAWLER argo").await;
    drop(runtime);

    let runtime = open(dir.path()).await;
    assert!(crawlers(&runtime).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_newer_crawler_wins_over_the_old_file() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = open(dir.path()).await;
    rows(&runtime, "CREATE CRAWLER argo ON 'new/'").await;
    drop(runtime);
    old_database(dir.path(), &[("__crawlers__/argo.json", ARGO_FILE)]).await;

    let runtime = open(dir.path()).await;
    assert_eq!(crawlers(&runtime).await, ["argo|new/|{}"]);
}
