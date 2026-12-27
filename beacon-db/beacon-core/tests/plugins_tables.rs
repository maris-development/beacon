//! Table type plugins through the real loader: the fixture library exports `exkv`
//! (CSV files in a local folder), `expanic` (panics in `create`), `exstore` (a text
//! file in a Beacon object store) and `exnd` (`beacon.nd` columns).

use crate::common;

use bytes::Bytes;
use common::plugins::example_plugin;
use common::{
    restartable_runtime, scalar_i64, scalar_string, total_rows, write_file, TestRuntime,
};

async fn install(rt: &TestRuntime) {
    rt.runtime
        .install_plugin_archive("example", Bytes::from(example_plugin(false)), "test")
        .await
        .unwrap();
}

async fn runtime_with_plugin(tag: &str) -> TestRuntime {
    let rt = restartable_runtime(tag, |b| b).await;
    install(&rt).await;
    rt
}

/// A folder for the plugin's own files in the datasets store, as a location with no scheme.
fn kv_folder(rt: &TestRuntime) -> String {
    std::fs::create_dir_all(rt.datasets_dir().join("kv-data")).unwrap();
    "kv-data/".to_string()
}

async fn create_kv(rt: &TestRuntime, stored_as: &str) {
    let folder = kv_folder(rt);
    rt.sql(&format!(
        "CREATE EXTERNAL TABLE t (a BIGINT, b VARCHAR) STORED AS {stored_as} LOCATION '{folder}'"
    ))
    .await;
}

async fn sql_error(rt: &TestRuntime, sql: &str) -> String {
    match rt.try_sql(sql).await {
        Ok(_) => panic!("expected an error for `{sql}`"),
        Err(error) => format!("{error:#}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn create_insert_select() {
    let rt = runtime_with_plugin("tables-create").await;
    create_kv(&rt, "exkv").await;
    let inserted = rt.sql("INSERT INTO t VALUES (1, 'x'), (2, 'y')").await;
    let count = inserted[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::UInt64Array>()
        .expect("a UInt64 count")
        .value(0);
    assert_eq!(count, 2);
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM t").await), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn stored_as_ignores_case() {
    let rt = runtime_with_plugin("tables-case").await;
    create_kv(&rt, "ExKv").await;
    rt.sql("INSERT INTO t VALUES (5, 'z')").await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM t").await), 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_host_function_filter_gives_correct_rows() {
    let rt = runtime_with_plugin("tables-filter").await;
    create_kv(&rt, "exkv").await;
    rt.sql("INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z')")
        .await;
    let batches = rt
        .sql("SELECT a FROM t WHERE example_add_one(CAST(a AS DOUBLE)) > 2.5")
        .await;
    assert_eq!(total_rows(&batches), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_is_a_sql_error() {
    let rt = runtime_with_plugin("tables-panic").await;
    let error = sql_error(
        &rt,
        "CREATE EXTERNAL TABLE p STORED AS expanic LOCATION 'x'",
    )
    .await;
    assert!(error.contains("expanic create"), "{error}");
    assert_eq!(scalar_i64(&rt.sql("SELECT CAST(1 AS BIGINT)").await), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_table_survives_a_restart() {
    let rt = runtime_with_plugin("tables-restart").await;
    create_kv(&rt, "exkv").await;
    rt.sql("INSERT INTO t VALUES (4, 'x'), (6, 'y')").await;
    let rt = rt.restart().await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM t").await), 10);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_uninstall_stops_the_table() {
    let rt = runtime_with_plugin("tables-uninstall").await;
    create_kv(&rt, "exkv").await;
    rt.sql("INSERT INTO t VALUES (7, 'x')").await;
    rt.sql("UNINSTALL example").await;
    let error = sql_error(&rt, "SELECT * FROM t").await;
    assert!(error.contains("plugin 'example'"), "{error}");

    // Without the plugin the table does not load, and keeps its definition.
    let rt = rt.restart().await;
    let error = sql_error(&rt, "SELECT * FROM t").await;
    assert!(error.contains("install the plugin"), "{error}");
    install(&rt).await;
    rt.sql("REFRESH t").await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM t").await), 7);
    let rt = rt.restart().await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM t").await), 7);
}

/// Writes `obs/a.txt` with the values 1, 2 and 3 into the datasets store.
fn write_values(rt: &TestRuntime) {
    write_file(&rt.datasets_dir().join("obs").join("a.txt"), "1\n2\n3\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relative_location_reads_the_datasets_store() {
    let rt = runtime_with_plugin("tables-store-relative").await;
    write_values(&rt);
    rt.sql("CREATE EXTERNAL TABLE s STORED AS exstore LOCATION 'obs/a.txt'")
        .await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM s").await), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_datasets_url_reads_the_datasets_store() {
    let rt = runtime_with_plugin("tables-store-url").await;
    write_values(&rt);
    rt.sql("CREATE EXTERNAL TABLE s STORED AS exstore LOCATION 'datasets://obs/a.txt'")
        .await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM s").await), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scan_reads_the_datasets_store_again() {
    let rt = runtime_with_plugin("tables-store-scan").await;
    write_values(&rt);
    rt.sql("CREATE EXTERNAL TABLE s STORED AS exstore LOCATION 'obs/a.txt'")
        .await;
    // `exstore` reads the file in each scan, through the session of the scan.
    write_file(&rt.datasets_dir().join("obs").join("a.txt"), "10\n20\n");
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM s").await), 30);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_file_in_the_datasets_store_is_a_sql_error() {
    let rt = runtime_with_plugin("tables-store-missing").await;
    let error = sql_error(
        &rt,
        "CREATE EXTERNAL TABLE s STORED AS exstore LOCATION 'obs/none.txt'",
    )
    .await;
    assert!(error.contains("none.txt"), "{error}");
    assert!(error.contains("not found"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_datasets_base_url_is_the_datasets_folder() {
    let rt = runtime_with_plugin("tables-store-base").await;
    write_values(&rt);
    rt.sql("CREATE EXTERNAL TABLE s STORED AS exstore LOCATION 'obs/a.txt'")
        .await;
    let base = scalar_string(&rt.sql("SELECT DISTINCT base FROM s").await);
    let path = url::Url::parse(&base).unwrap().to_file_path().unwrap();
    assert_eq!(
        path.canonicalize().unwrap(),
        rt.datasets_dir().canonicalize().unwrap()
    );
    assert!(base.ends_with('/'), "{base}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_table_survives_a_restart() {
    let rt = runtime_with_plugin("tables-store-restart").await;
    write_values(&rt);
    rt.sql("CREATE EXTERNAL TABLE s STORED AS exstore LOCATION 'obs/a.txt'")
        .await;
    let rt = rt.restart().await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM s").await), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_glob_location_reads_each_match_in_the_datasets_store() {
    let rt = runtime_with_plugin("tables-store-glob").await;
    let folder = rt.datasets_dir().join("shards");
    write_file(&folder.join("part_1.txt"), "1\n2\n");
    write_file(&folder.join("part_2.txt"), "10\n");
    write_file(&folder.join("other.txt"), "100\n");
    rt.sql("CREATE EXTERNAL TABLE s STORED AS exstore LOCATION 'shards/part_*.txt'")
        .await;
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM s").await), 13);
    // A file that arrives later is in the next scan.
    write_file(&folder.join("part_3.txt"), "1000\n");
    assert_eq!(scalar_i64(&rt.sql("SELECT sum(a) FROM s").await), 1013);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_nd_plugin_table_broadcasts_to_rows() {
    let rt = runtime_with_plugin("tables-nd").await;
    rt.sql("CREATE EXTERNAL TABLE g STORED AS exnd LOCATION 'grid'")
        .await;
    assert_eq!(scalar_i64(&rt.sql("SELECT COUNT(*) FROM g").await), 6);
    // lat 20 holds the values 4, 5, 6, and lon > 1.5 leaves 5 and 6.
    let sql = "SELECT sum(temp) FROM g WHERE lat = 20.0 AND lon > 1.5";
    assert_eq!(scalar_i64(&rt.sql(sql).await), 11);
    let sql = "SELECT DISTINCT station FROM g";
    assert_eq!(scalar_string(&rt.sql(sql).await), "S1");

    let rt = rt.restart().await;
    assert_eq!(total_rows(&rt.sql("SELECT lat, temp FROM g").await), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_nd_plugin_table_applies_its_grid_option() {
    let rt = runtime_with_plugin("tables-nd-grid").await;
    let create = |name: &str, options: &str| {
        format!("CREATE EXTERNAL TABLE {name} STORED AS exnd LOCATION 'profiles' {options}")
    };
    rt.sql(&create("strict", "")).await;
    let error = sql_error(&rt, "SELECT pres, param FROM strict").await;
    assert!(error.contains("have no common grid"), "{error}");

    rt.sql(&create("skipped", "OPTIONS ('skip_unbroadcastable' 'true')"))
        .await;
    let rows = rt.sql("SELECT pres, param FROM skipped").await;
    assert_eq!(total_rows(&rows), 0);

    let options = "OPTIONS ('skip_inferred_unbroadcastable' 'true')";
    rt.sql(&create("inferred", options)).await;
    // pres keeps its grid of 6 cells, with the values 1 to 6.
    let sql = "SELECT sum(pres) FROM inferred WHERE param IS NULL";
    assert_eq!(scalar_i64(&rt.sql(sql).await), 21);

    rt.sql(&create("given", "OPTIONS ('read_dimensions' 'prof,calib')"))
        .await;
    // param keeps its grid of 4 cells, with the values 1 to 4.
    let sql = "SELECT sum(param) FROM given WHERE pres IS NULL";
    assert_eq!(scalar_i64(&rt.sql(sql).await), 10);

    let options = "OPTIONS ('read_dimensions' 'prof', 'skip_unbroadcastable' 'true')";
    let error = sql_error(&rt, &create("bad", options)).await;
    assert!(error.contains("are both enabled"), "{error}");

    let rt = rt.restart().await;
    assert_eq!(total_rows(&rt.sql("SELECT param FROM given").await), 4);
    let error = sql_error(&rt, "SELECT pres, param FROM strict").await;
    assert!(error.contains("have no common grid"), "{error}");
}
