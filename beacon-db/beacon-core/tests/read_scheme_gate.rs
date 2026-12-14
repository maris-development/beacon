//! A caller that is not a super-user cannot give a `read_*` function a path with a URL scheme.
//!
//! The refusal comes before planning opens a store, so the store at `s3://probe` sees no call.

mod common;
// The `DESCRIBE` read checks share this binary to save disk in CI.
mod describe_as_read;

use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use beacon_core::plan_validator::{allow_all, PlanValidator};
use beacon_core::query::Query;
use bytes::Bytes;
use common::{runtime_with, total_rows, unprivileged, TestRuntime};
use datafusion::parquet::arrow::ArrowWriter;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

const GATE: &str = "permission denied: only a super-user can read by URL scheme; use a path relative to the datasets store";

/// An [`ObjectStore`] that counts each call.
#[derive(Debug)]
struct CountingStore {
    inner: InMemory,
    calls: AtomicUsize,
}

impl CountingStore {
    fn count(&self) {
        self.calls.fetch_add(1, Ordering::SeqCst);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.count();
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.count();
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.count();
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.count();
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<StorePath>>,
    ) -> BoxStream<'static, object_store::Result<StorePath>> {
        self.count();
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.count();
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.count();
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.count();
        self.inner.copy_opts(from, to, options).await
    }
}

/// A Parquet file with one `Int64` column `v` and the rows 1, 2, 3.
fn parquet_bytes() -> Bytes {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let mut buffer = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buffer, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    Bytes::from(buffer)
}

/// A runtime with a local datasets store and a counting store at `s3://probe`.
///
/// The probe store holds `a.parquet`; the datasets store holds `obs/a.parquet`.
async fn probe_runtime(tag: &str) -> (TestRuntime, Arc<CountingStore>) {
    let inner = InMemory::new();
    inner
        .put(
            &StorePath::from("a.parquet"),
            PutPayload::from(parquet_bytes()),
        )
        .await
        .unwrap();
    let probe = Arc::new(CountingStore {
        inner,
        calls: AtomicUsize::new(0),
    });
    let store = probe.clone();
    let rt = runtime_with(tag, move |b| {
        b.with_object_store(url::Url::parse("s3://probe").unwrap(), store)
    })
    .await;
    let local = rt.datasets_dir().join("obs/a.parquet");
    std::fs::create_dir_all(local.parent().unwrap()).unwrap();
    std::fs::write(&local, parquet_bytes()).unwrap();
    (rt, probe)
}

fn rendered(result: &anyhow::Result<Vec<RecordBatch>>) -> String {
    match result {
        Ok(batches) => format!("{} rows", total_rows(batches)),
        Err(e) => format!("{e:#}"),
    }
}

async fn run_json(
    rt: &TestRuntime,
    body: serde_json::Value,
    validator: Arc<dyn PlanValidator>,
) -> anyhow::Result<Vec<RecordBatch>> {
    let query = Query::from_json(body)?;
    Ok(rt
        .runtime
        .run_query(query, validator)
        .await?
        .into_record_stream()?
        .try_collect()
        .await?)
}

const SCHEME_READS: &[&str] = &[
    "SELECT * FROM read_parquet('s3://probe/a.parquet')",
    "SELECT * FROM read_parquet('S3://probe/a.parquet')",
    "SELECT * FROM read_csv('s3://probe/a.csv')",
    "SELECT * FROM read_netcdf('s3://probe/a.nc')",
    "SELECT * FROM read_arrow('s3://probe/a.arrow')",
    "SELECT * FROM read_zarr('s3://probe/a.zarr/zarr.json')",
    "SELECT * FROM read_delta('s3://probe/t')",
    "SELECT * FROM read_iceberg('s3://probe/t')",
    "SELECT * FROM read_icechunk('s3://probe/r')",
    "SELECT * FROM read_parquet_schema('s3://probe/a.parquet')",
    "SELECT * FROM list_datasets('s3://probe/*')",
];

#[tokio::test(flavor = "multi_thread")]
async fn an_unprivileged_read_by_scheme_fails_before_any_store_call() {
    let (rt, probe) = probe_runtime("gate-read").await;
    for sql in SCHEME_READS {
        let result = rt.try_sql_as(sql, unprivileged()).await;
        let text = rendered(&result);
        assert!(text.contains(GATE), "{sql}: {text}");
        assert_eq!(probe.calls(), 0, "{sql} reached the store");
    }
}

/// Spellings whose scheme follows a root or a `datasets://` prefix: a path in the datasets store.
const SCHEME_AFTER_A_PREFIX: &[&str] = &[
    "SELECT * FROM read_parquet('/s3://probe/a.parquet')",
    "SELECT * FROM read_parquet('C:/s3://probe/a.parquet')",
    "SELECT * FROM read_parquet('datasets://s3://probe/a.parquet')",
    "SELECT * FROM read_parquet('datasets:///s3://probe/a.parquet')",
    "SELECT * FROM list_datasets('/s3://probe/*')",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_scheme_after_a_prefix_never_reaches_its_store() {
    let (rt, probe) = probe_runtime("gate-prefix").await;
    for sql in SCHEME_AFTER_A_PREFIX {
        let text = rendered(&rt.try_sql_as(sql, unprivileged()).await);
        assert_eq!(probe.calls(), 0, "{sql} reached the store: {text}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_privileged_read_by_scheme_passes_the_gate() {
    let (rt, _probe) = probe_runtime("gate-read-admin").await;
    for sql in SCHEME_READS {
        let text = rendered(&rt.try_sql_as(sql, allow_all()).await);
        assert!(!text.contains(GATE), "{sql}: {text}");
    }
    let rows = rt
        .sql("SELECT * FROM read_parquet('s3://probe/a.parquet')")
        .await;
    assert_eq!(total_rows(&rows), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_json_query_from_a_scheme_is_refused() {
    let (rt, probe) = probe_runtime("gate-json").await;
    let body = serde_json::json!({
        "select": ["v"],
        "from": {"parquet": {"paths": ["s3://probe/a.parquet"]}}
    });
    let text = rendered(&run_json(&rt, body.clone(), unprivileged()).await);
    assert!(text.contains(GATE), "{text}");
    assert_eq!(probe.calls(), 0);

    let text = rendered(&run_json(&rt, body, allow_all()).await);
    assert_eq!(text, "3 rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_refuses_a_read_by_scheme() {
    let (rt, probe) = probe_runtime("gate-explain").await;
    let query = || Query::sql("SELECT * FROM read_parquet('s3://probe/a.parquet')".to_string());
    let error = rt
        .runtime
        .explain_query(query(), unprivileged())
        .await
        .expect_err("EXPLAIN must refuse the scheme");
    assert!(format!("{error:#}").contains(GATE), "{error:#}");
    assert_eq!(probe.calls(), 0);

    rt.runtime
        .explain_query(query(), allow_all())
        .await
        .expect("EXPLAIN with full access");
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_refuses_a_read_by_scheme() {
    let (rt, probe) = probe_runtime("gate-describe").await;
    let sql = "DESCRIBE SELECT * FROM read_parquet('s3://probe/a.parquet')";

    let text = rendered(&rt.try_sql_as(sql, unprivileged()).await);
    assert!(text.contains(GATE), "{text}");
    assert_eq!(probe.calls(), 0);

    assert_eq!(rendered(&rt.try_sql_as(sql, allow_all()).await), "1 rows");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_location_skips_the_gate() {
    let (rt, _probe) = probe_runtime("gate-table").await;
    rt.sql("CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 's3://probe/'")
        .await;

    let result = rt.try_sql_as("SELECT * FROM t", unprivileged()).await;
    assert_eq!(rendered(&result), "3 rows");

    let rows = rt.sql("SELECT * FROM t").await;
    assert_eq!(total_rows(&rows), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_path_with_no_scheme_passes_the_gate() {
    let (rt, _probe) = probe_runtime("gate-bare").await;
    for sql in [
        "SELECT * FROM read_parquet('obs/a.parquet')",
        "SELECT * FROM read_parquet('datasets://obs/a.parquet')",
        "SELECT * FROM read_parquet('DATASETS:///obs/a.parquet')",
    ] {
        let rows = rt.sql_as(sql, unprivileged()).await;
        assert_eq!(total_rows(&rows), 3, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_queries_each_see_their_own_gate() {
    let (rt, _probe) = probe_runtime("gate-concurrent").await;
    let sql = "SELECT * FROM read_parquet('s3://probe/a.parquet')";
    for _ in 0..8 {
        let (admin, other) = tokio::join!(
            rt.try_sql_as(sql, allow_all()),
            rt.try_sql_as(sql, unprivileged()),
        );
        assert_eq!(rendered(&admin), "3 rows");
        let text = rendered(&other);
        assert!(text.contains(GATE), "{text}");
    }
}
