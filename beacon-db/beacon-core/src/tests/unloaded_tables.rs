//! A table that does not load at the start keeps its name.

use beacon_local_catalog::local_catalog::lance_warehouse;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStoreExt, PutPayload};

use super::attached_catalogs::{run_sql, sql_error};
use crate::runtime::test_support::build_runtime;
use crate::runtime::Runtime;

/// Makes the files that Lance opens first unreadable, and returns their content.
async fn damage(runtime: &Runtime, table: &str) -> Vec<(Path, PutPayload)> {
    let warehouse = lance_warehouse(&runtime.session_ctx).unwrap();
    let store = warehouse.store();
    let folder = Path::from(format!("lance/beacon/{table}.lance/_versions"));
    let files: Vec<_> = store.list(Some(&folder)).try_collect().await.unwrap();
    assert!(!files.is_empty());
    let mut contents = Vec::new();
    for file in files {
        let read = store.get(&file.location).await.unwrap();
        let content = read.bytes().await.unwrap();
        store.put(&file.location, "damaged".into()).await.unwrap();
        contents.push((file.location, content.into()));
    }
    contents
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_loads_the_table_when_its_data_is_back() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("beacon.db");
    let runtime = build_runtime(root.path(), Some(db.clone())).await;
    run_sql(&runtime, "CREATE TABLE a AS SELECT 1 AS id").await;
    let contents = damage(&runtime, "a").await;
    drop(runtime);

    let runtime = build_runtime(root.path(), Some(db)).await;
    sql_error(&runtime, "REFRESH a").await;
    let warehouse = lance_warehouse(&runtime.session_ctx).unwrap();
    for (location, content) in contents {
        warehouse.store().put(&location, content).await.unwrap();
    }
    run_sql(&runtime, "REFRESH a").await;
    run_sql(&runtime, "SELECT id FROM a").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_does_not_load_keeps_its_name_until_a_drop() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("beacon.db");
    let runtime = build_runtime(root.path(), Some(db.clone())).await;
    run_sql(&runtime, "CREATE TABLE a AS SELECT 1 AS id").await;
    damage(&runtime, "a").await;
    drop(runtime);

    let runtime = build_runtime(root.path(), Some(db)).await;
    run_sql(&runtime, "SHOW TABLES").await;
    for (sql, expected) in [
        ("SELECT * FROM a", "did not load at the start"),
        ("CREATE TABLE a (id BIGINT)", "already exists"),
        ("CREATE OR REPLACE VIEW a AS SELECT 1 AS id", "not a view"),
        (
            "CREATE OR REPLACE EXTERNAL TABLE a STORED AS CSV LOCATION 'a/'",
            "managed table",
        ),
    ] {
        let error = sql_error(&runtime, sql).await;
        assert!(error.contains(expected), "{sql}: {error}");
    }

    for sql in [
        "CREATE EXTERNAL TABLE IF NOT EXISTS a STORED AS CSV LOCATION 'a/'",
        "CREATE TABLE IF NOT EXISTS a (id BIGINT)",
    ] {
        run_sql(&runtime, sql).await;
    }

    run_sql(&runtime, "DROP TABLE a").await;
    run_sql(&runtime, "CREATE TABLE a AS SELECT 2 AS id").await;
    run_sql(&runtime, "SELECT * FROM a").await;
}
