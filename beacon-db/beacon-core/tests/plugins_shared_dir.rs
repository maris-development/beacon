//! One plugins directory that several runtimes share, as BeaconDB uses it.

mod common;

use common::plugins::{demo_dir, install_sql, read_record};
use common::{runtime_on, scalar_i64, TestRuntime};

async fn sql_error(rt: &TestRuntime, sql: &str) -> String {
    match rt.try_sql(sql).await {
        Ok(_) => panic!("expected an error for `{sql}`"),
        Err(error) => format!("{error:#}"),
    }
}

async fn demo_double_21(rt: &TestRuntime) -> i64 {
    scalar_i64(&rt.sql("SELECT demo_double(21)").await)
}

#[tokio::test(flavor = "multi_thread")]
async fn install_loads_a_plugin_that_is_on_disk() {
    let shared = tempfile::tempdir().unwrap();
    let a = runtime_on("shared-a", shared.path().to_path_buf()).await;
    let b = runtime_on("shared-b", shared.path().to_path_buf()).await;
    let dir = demo_dir();
    a.sql(&install_sql("demo", dir.path())).await;
    let before = read_record(shared.path(), "demo").installed_at;
    b.sql(&install_sql("demo", dir.path())).await;
    assert_eq!(demo_double_21(&b).await, 42);
    assert_eq!(read_record(shared.path(), "demo").installed_at, before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_runtime_loads_the_shared_plugin_at_open() {
    let shared = tempfile::tempdir().unwrap();
    let a = runtime_on("shared-open-a", shared.path().to_path_buf()).await;
    let dir = demo_dir();
    a.sql(&install_sql("demo", dir.path())).await;
    let c = runtime_on("shared-open-c", shared.path().to_path_buf()).await;
    assert_eq!(demo_double_21(&c).await, 42);
}

#[tokio::test(flavor = "multi_thread")]
async fn install_from_a_different_source_is_refused() {
    let shared = tempfile::tempdir().unwrap();
    let a = runtime_on("shared-source-a", shared.path().to_path_buf()).await;
    let b = runtime_on("shared-source-b", shared.path().to_path_buf()).await;
    let dir = demo_dir();
    let other_dir = demo_dir();
    a.sql(&install_sql("demo", dir.path())).await;
    let before = read_record(shared.path(), "demo");
    let error = sql_error(&b, &install_sql("demo", other_dir.path())).await;
    assert!(error.contains("is installed from"), "{error}");
    assert!(error.contains("run UNINSTALL demo first"), "{error}");
    let after = read_record(shared.path(), "demo");
    assert_eq!(after.source, before.source);
    assert_eq!(after.installed_at, before.installed_at);
    let error = sql_error(&b, "SELECT demo_double(21)").await;
    assert!(error.contains("demo_double"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn uninstall_deletes_a_plugin_that_is_only_on_disk() {
    let shared = tempfile::tempdir().unwrap();
    let b = runtime_on("shared-uninstall-b", shared.path().to_path_buf()).await;
    let a = runtime_on("shared-uninstall-a", shared.path().to_path_buf()).await;
    let dir = demo_dir();
    a.sql(&install_sql("demo", dir.path())).await;
    b.sql("UNINSTALL demo").await;
    assert!(!shared.path().join("demo").exists());
    // The name is free again for this runtime.
    b.sql(&install_sql("demo", dir.path())).await;
    assert_eq!(demo_double_21(&b).await, 42);
}

#[tokio::test(flavor = "multi_thread")]
async fn uninstall_of_a_name_with_no_entry_and_no_folder_fails() {
    let shared = tempfile::tempdir().unwrap();
    let b = runtime_on("shared-uninstall-none", shared.path().to_path_buf()).await;
    let error = sql_error(&b, "UNINSTALL nope").await;
    assert!(error.contains("plugin 'nope' is not installed"), "{error}");
}
