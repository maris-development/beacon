//! With a datasets store, `file://` reads only the local datasets directory.
//!
//! A runtime without a datasets store keeps the whole disk (see `dynamic_store.rs`).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::record_batch::RecordBatch;
use beacon_core::runtime::Runtime;
use beacon_core::runtime_builder::RuntimeBuilder;
use beacon_datafusion_ext::listing_factory::RootStore;
use datafusion::execution::object_store::ObjectStoreUrl;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::{ObjectStoreExt, PutPayload};
use tempfile::TempDir;

async fn try_sql(runtime: &Runtime, sql: &str) -> anyhow::Result<Vec<RecordBatch>> {
    let output = runtime
        .run_query(
            beacon_core::query::Query::sql(sql.to_string()),
            beacon_core::plan_validator::allow_all(),
        )
        .await?;
    Ok(output
        .into_record_stream()
        .expect("a record stream")
        .try_collect::<Vec<_>>()
        .await?)
}

async fn count(runtime: &Runtime, sql: &str) -> i64 {
    let batches = try_sql(runtime, sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed: {sql}\n{e}"));
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("an Int64 count")
        .value(0)
}

async fn error_of(runtime: &Runtime, sql: &str) -> String {
    match try_sql(runtime, sql).await {
        Ok(batches) => panic!("SQL should fail: {sql}\ngot {batches:?}"),
        Err(e) => format!("{e:#}"),
    }
}

fn write(path: &Path, contents: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
}

/// A temp datasets directory with `obs/a.csv` (2 rows), a file outside it, and
/// a private runtime tmp dir.
struct Dirs {
    _datasets_dir: TempDir,
    datasets: PathBuf,
    _outside_dir: TempDir,
    outside: PathBuf,
    tmp: TempDir,
}

fn dirs() -> Dirs {
    let datasets_dir = TempDir::new().unwrap();
    let datasets = std::fs::canonicalize(datasets_dir.path()).unwrap();
    write(&datasets.join("obs/a.csv"), "v\n1\n2\n");
    let outside_dir = TempDir::new().unwrap();
    let outside = std::fs::canonicalize(outside_dir.path())
        .unwrap()
        .join("outside.csv");
    write(&outside, "v\n1\n2\n3\n4\n5\n");
    Dirs {
        _datasets_dir: datasets_dir,
        datasets,
        _outside_dir: outside_dir,
        outside,
        tmp: TempDir::new().unwrap(),
    }
}

/// The absolute path of `path` with `/` separators and no Windows verbatim prefix.
fn slashed(path: &Path) -> String {
    let text = path.to_string_lossy().replace('\\', "/");
    text.strip_prefix("//?/").unwrap_or(&text).to_string()
}

// Each runtime sweeps its tmp dir at build, so a shared one races parallel COPYs.
async fn local_runtime(dirs: &Dirs) -> Runtime {
    RuntimeBuilder::new()
        .with_tmp_dir_path(dirs.tmp.path().to_path_buf())
        .with_default_store(
            ObjectStoreUrl::parse("datasets://").unwrap(),
            RootStore::FileSystem(dirs.datasets.clone()),
        )
        .build()
        .await
        .expect("runtime should build")
}

fn s3_like_builder(dirs: &Dirs) -> (RuntimeBuilder, Arc<InMemory>) {
    let store = Arc::new(InMemory::new());
    let builder = RuntimeBuilder::new()
        .with_tmp_dir_path(dirs.tmp.path().to_path_buf())
        .with_default_store(
            ObjectStoreUrl::parse("datasets://").unwrap(),
            RootStore::HttpsStore("https://bucket.s3.example.com/".to_string()),
        )
        .with_default_object_store(store.clone());
    (builder, store)
}

#[tokio::test(flavor = "multi_thread")]
async fn file_scheme_reads_the_datasets_directory() {
    let dirs = dirs();
    let runtime = local_runtime(&dirs).await;

    let with_scheme = count(
        &runtime,
        "SELECT count(*) FROM read_csv('file:///obs/a.csv')",
    )
    .await;
    let without = count(&runtime, "SELECT count(*) FROM read_csv('obs/a.csv')").await;
    assert_eq!(with_scheme, 2);
    assert_eq!(with_scheme, without);
}

#[tokio::test(flavor = "multi_thread")]
async fn file_scheme_cannot_leave_the_datasets_directory() {
    let dirs = dirs();
    let runtime = local_runtime(&dirs).await;
    let outside = slashed(&dirs.outside);
    let outside = outside.trim_start_matches('/');

    // Each names a path under the root, so none of them reads `outside.csv`.
    for location in [
        "file:///../outside.csv".to_string(),
        format!("file://localhost/{outside}"),
        format!("file:///{outside}"),
    ] {
        error_of(
            &runtime,
            &format!("SELECT count(*) FROM read_csv('{location}')"),
        )
        .await;
    }

    // A host misses the scoped store, also for a file that is in the root.
    // On Windows a drive letter drops the host, so the path has none.
    for location in ["file://otherhost/obs/a.csv", "file://otherhost/etc/passwd"] {
        let err = error_of(
            &runtime,
            &format!("SELECT count(*) FROM read_csv('{location}')"),
        )
        .await;
        assert!(
            err.contains("file:// reads only the local datasets directory"),
            "{location}: {err}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn file_scheme_with_a_local_root_next_to_an_s3_store() {
    let dirs = dirs();
    let (builder, store) = s3_like_builder(&dirs);
    store
        .put(
            &object_store::path::Path::from("obs/a.csv"),
            PutPayload::from_static(b"v\n1\n2\n3\n"),
        )
        .await
        .unwrap();
    let runtime = builder
        .with_local_files_root(dirs.datasets.clone())
        .build()
        .await
        .expect("runtime should build");

    assert_eq!(
        count(
            &runtime,
            "SELECT count(*) FROM read_csv('file:///obs/a.csv')"
        )
        .await,
        2,
        "file:// should read the local root"
    );
    assert_eq!(
        count(&runtime, "SELECT count(*) FROM read_csv('obs/a.csv')").await,
        3,
        "a path with no scheme should read the datasets store"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn file_scheme_fails_with_an_s3_datasets_store_and_no_local_root() {
    let dirs = dirs();
    let (builder, _store) = s3_like_builder(&dirs);
    let runtime = builder.build().await.expect("runtime should build");

    let err = error_of(
        &runtime,
        "SELECT count(*) FROM read_csv('file:///obs/a.csv')",
    )
    .await;
    assert!(
        err.contains(
            "local paths are not available: this runtime has no local datasets directory; \
             use a path with no scheme"
        ),
        "{err}"
    );
}

/// Every file under `dir`, at any depth.
fn files_under(dir: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(files_under(&path));
        } else {
            files.push(path);
        }
    }
    files
}

/// A local `COPY TO` path resolves inside the local datasets directory, also an absolute one.
#[tokio::test(flavor = "multi_thread")]
async fn copy_to_an_absolute_path_writes_inside_the_datasets_directory() {
    let dirs = dirs();
    let runtime = local_runtime(&dirs).await;
    let folder = format!(
        "beacon_copy_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let real_disk = PathBuf::from(format!("/{folder}"));
    assert!(!real_disk.exists());

    try_sql(
        &runtime,
        &format!("COPY (SELECT 1 AS a) TO '/{folder}/out.parquet' STORED AS PARQUET"),
    )
    .await
    .expect("COPY should succeed");

    assert!(!real_disk.exists());
    let written = files_under(&dirs.datasets)
        .into_iter()
        .find(|path| path.ends_with(Path::new(&folder).join("out.parquet")))
        .expect("the COPY output is inside the datasets directory");
    assert_eq!(written, dirs.datasets.join(&folder).join("out.parquet"));
}

/// A relative `COPY TO` path resolves against the datasets directory, not the working directory.
#[tokio::test(flavor = "multi_thread")]
async fn copy_to_a_relative_path_writes_inside_the_datasets_directory() {
    let dirs = dirs();
    let runtime = local_runtime(&dirs).await;

    for (target, expected) in [
        ("ctd/x.parquet", "ctd/x.parquet"),
        ("/rooted/x.parquet", "rooted/x.parquet"),
        ("odd name#1/x.parquet", "odd name#1/x.parquet"),
    ] {
        try_sql(
            &runtime,
            &format!("COPY (SELECT 1 AS a) TO '{target}' STORED AS PARQUET"),
        )
        .await
        .unwrap_or_else(|e| panic!("COPY to {target} failed: {e:#}"));
        let path = dirs.datasets.join(expected);
        assert!(
            path.is_file(),
            "{target}: no file at {}; found {:?}",
            path.display(),
            files_under(&dirs.datasets)
        );
    }

    let read_back = count(
        &runtime,
        "SELECT count(*) FROM read_parquet('ctd/*.parquet')",
    )
    .await;
    assert_eq!(read_back, 1);
}

/// A Zarr store is a directory, and it also goes into the datasets directory.
#[tokio::test(flavor = "multi_thread")]
async fn copy_to_zarr_writes_inside_the_datasets_directory() {
    let dirs = dirs();
    let runtime = local_runtime(&dirs).await;
    let sql = "COPY (SELECT 1 AS a) TO 'grid/x.zarr' STORED AS ZARR";

    try_sql(&runtime, sql).await.expect("COPY should succeed");

    let store = dirs.datasets.join("grid").join("x.zarr");
    assert!(
        store.join("zarr.json").is_file() && store.join("a").join("zarr.json").is_file(),
        "no store at {}; found {:?}",
        store.display(),
        files_under(&dirs.datasets)
    );
    let err = try_sql(&runtime, sql)
        .await
        .expect_err("an existing store should not be replaced");
    assert!(format!("{err:#}").contains("already exists"), "{err:#}");
}
