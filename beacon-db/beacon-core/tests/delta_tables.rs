//! End-to-end tests for Delta Lake support driven through the SQL endpoint
//! (`Runtime::run_query`): the `read_delta()` table function, `CREATE EXTERNAL
//! TABLE ... STORED AS DELTA`, `INSERT INTO`, time travel, and `DROP TABLE`.

mod common;

use std::path::Path;
use std::sync::Arc;

use common::{scalar_i64, TestRuntime};
use datafusion::arrow::array::{Int32Array, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use deltalake::protocol::SaveMode;
use deltalake::DeltaTableBuilder;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload};

fn batch(ids: &[i32]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(ids.to_vec()))]).unwrap()
}

/// Write a 2-version Delta table under the datasets dir (v0: 2 rows, v1: 4 rows)
/// and return its `datasets://`-relative location.
async fn write_fixture(datasets_dir: &Path, rel: &str) -> String {
    let dir = datasets_dir.join(rel);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    // delta-rs needs an absolute `file://` URL for the fixture.
    let abs = std::fs::canonicalize(&dir).unwrap();
    let url = url::Url::from_directory_path(&abs).unwrap();

    let table = DeltaTableBuilder::from_url(url).unwrap().build().unwrap();
    let table = table
        .write(vec![batch(&[1, 2])])
        .with_save_mode(SaveMode::Append)
        .await
        .unwrap();
    let _ = table
        .write(vec![batch(&[3, 4])])
        .with_save_mode(SaveMode::Append)
        .await
        .unwrap();

    format!("datasets://{rel}")
}

#[tokio::test(flavor = "multi_thread")]
async fn delta_external_table_read_insert_time_travel_drop() {
    let rt: TestRuntime = common::runtime("delta-e2e").await;

    let rel = format!("delta_e2e_{}", std::process::id());
    let location = write_fixture(rt.datasets_dir(), &rel).await;
    let table = format!("dt_{}", std::process::id());

    // read_delta() table function: latest snapshot has 4 rows.
    let func_count = scalar_i64(
        &rt.sql(&format!("SELECT count(*) FROM read_delta('{location}')"))
            .await,
    );
    assert_eq!(func_count, 4, "read_delta should see the latest 4 rows");

    // read_delta() time travel to version 0: 2 rows.
    let v0_count = scalar_i64(
        &rt.sql(&format!("SELECT count(*) FROM read_delta('{location}', 0)"))
            .await,
    );
    assert_eq!(
        v0_count, 2,
        "read_delta(.., 0) should see version 0 (2 rows)"
    );

    // CREATE EXTERNAL TABLE ... STORED AS DELTA, then SELECT.
    rt.sql(&format!(
        "CREATE EXTERNAL TABLE {table} STORED AS DELTA LOCATION '{location}'"
    ))
    .await;
    let count = scalar_i64(&rt.sql(&format!("SELECT count(*) FROM {table}")).await);
    assert_eq!(count, 4, "external Delta table should expose 4 rows");

    // INSERT INTO appends a new Delta version.
    rt.sql(&format!("INSERT INTO {table} VALUES (5), (6)"))
        .await;
    let after_insert = scalar_i64(
        &rt.sql(&format!("SELECT count(*) FROM read_delta('{location}')"))
            .await,
    );
    assert_eq!(after_insert, 6, "INSERT INTO should commit two more rows");

    // DROP TABLE deregisters it (the underlying Delta files remain on disk).
    rt.sql(&format!("DROP TABLE {table}")).await;
    let identity = rt.admin();
    let err = rt
        .try_sql_as(&format!("SELECT count(*) FROM {table}"), identity)
        .await;
    assert!(err.is_err(), "querying a dropped table should error");
}

/// Copy every file under `from` into `store` beneath `prefix`.
async fn upload_dir(store: &Arc<InMemory>, from: &Path, prefix: &str) {
    for entry in std::fs::read_dir(from).expect("read staged table") {
        let entry = entry.expect("read staged entry");
        let name = entry.file_name().to_string_lossy().to_string();
        let target = format!("{prefix}/{name}");
        if entry.file_type().expect("file type").is_dir() {
            Box::pin(upload_dir(store, &entry.path(), &target)).await;
        } else {
            let bytes = std::fs::read(entry.path()).expect("read staged file");
            store
                .put(&StorePath::from(target), PutPayload::from(bytes))
                .await
                .expect("upload staged file");
        }
    }
}

/// A runtime with the fixture (4 rows) at `argo/tbl` in the datasets store, and an
/// in-memory store at `s3://other` with a 3-row Delta table at `tbl`.
async fn two_store_runtime(tag: &str) -> TestRuntime {
    let other = Arc::new(InMemory::new());
    let staging = tempfile::tempdir().expect("staging dir");
    let staged = staging.path().join("tbl");
    std::fs::create_dir_all(&staged).unwrap();
    let url = url::Url::from_directory_path(std::fs::canonicalize(&staged).unwrap()).unwrap();
    DeltaTableBuilder::from_url(url)
        .unwrap()
        .build()
        .unwrap()
        .write(vec![batch(&[7, 8, 9])])
        .with_save_mode(SaveMode::Append)
        .await
        .unwrap();
    upload_dir(&other, &staged, "tbl").await;

    let rt = common::runtime_with(tag, {
        let other = other.clone() as Arc<dyn ObjectStore>;
        move |b| b.with_object_store(url::Url::parse("s3://other").unwrap(), other)
    })
    .await;
    write_fixture(rt.datasets_dir(), "argo/tbl").await;
    rt
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delta_location_with_a_scheme_reads_its_own_bucket() {
    common::logs::capture();
    let rt = two_store_runtime("delta-scheme").await;
    rt.sql("CREATE EXTERNAL TABLE d_scheme STORED AS DELTA LOCATION 's3://other/tbl'")
        .await;

    let count = scalar_i64(&rt.sql("SELECT count(*) FROM d_scheme").await);
    assert_eq!(count, 3, "the table reads the s3://other copy");
    assert!(
        common::logs::warned_own_store("d_scheme"),
        "no warning for d_scheme:\n{}",
        common::logs::captured()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_datasets_delta_location_is_unchanged() {
    common::logs::capture();
    let rt = two_store_runtime("delta-datasets").await;
    rt.sql("CREATE EXTERNAL TABLE d1 STORED AS DELTA LOCATION 'datasets://argo/tbl'")
        .await;
    rt.sql("CREATE EXTERNAL TABLE d2 STORED AS DELTA LOCATION 'argo/tbl'")
        .await;

    for table in ["d1", "d2"] {
        let count = scalar_i64(&rt.sql(&format!("SELECT count(*) FROM {table}")).await);
        assert_eq!(count, 4, "{table} reads the datasets copy");
        assert!(
            !common::logs::warned_own_store(table),
            "{}",
            common::logs::captured()
        );
    }
}
