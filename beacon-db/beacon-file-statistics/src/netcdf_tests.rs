//! Tests of the analysis of a NetCDF file, over a store that counts the bytes it gives.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow::array::{ArrayRef, Float64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use beacon_arrow_netcdf::datafusion::NetcdfFormat;
use beacon_arrow_netcdf::datafusion::options::NetcdfOptions;
use beacon_arrow_netcdf::encoders::default::DefaultEncoder;
use beacon_arrow_netcdf::writer::ArrowRecordBatchWriter;
use beacon_datafusion_ext::listing_factory::ListingFactory;
use beacon_type_widening::DefaultArrowTypeWidening;
use datafusion::datasource::file_format::FileFormat;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use futures::stream::BoxStream;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use crate::analyze::{AnalyzedFile, analyze};
use crate::layout::Layout;

/// The rows of the file. Each column holds 8 MB of values, far more than one read page.
const ROWS: usize = 1_000_000;

/// A store that counts the bytes of each read.
#[derive(Debug)]
struct CountingStore {
    inner: LocalFileSystem,
    bytes: AtomicU64,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let head = options.head;
        let result = self.inner.get_opts(location, options).await?;
        if !head {
            let read = result.range.end - result.range.start;
            self.bytes.fetch_add(read, Ordering::SeqCst);
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn table_schema() -> Schema {
    Schema::new(vec![
        Field::new("TEMP", DataType::Float64, true),
        Field::new("PSAL", DataType::Float64, true),
    ])
}

/// Values from `first` in steps that do not repeat, so a compressed file stays large.
fn values(first: f64) -> ArrayRef {
    let values = (0..ROWS).map(|row| first + (row as f64 * 0.618_033_988_75).fract());
    Arc::new(Float64Array::from_iter_values(values))
}

/// Writes `obs.nc` with the columns `TEMP` and `PSAL` in `dir`.
fn write_file(dir: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("TEMP", DataType::Float64, false),
        Field::new("PSAL", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![values(5.0), values(30.0)])
        .expect("a valid batch");
    let mut writer = ArrowRecordBatchWriter::<DefaultEncoder>::new(dir.join("obs.nc"), schema)
        .expect("a NetCDF writer");
    writer
        .write_record_batch(batch)
        .expect("the batch is written");
    writer.finish().expect("the file is closed");
}

/// Analyzes `obs.nc` for `columns`, and gives the analysis and the bytes the store gave.
async fn analyze_counted(columns: Option<&[String]>) -> (AnalyzedFile, u64) {
    let dir = tempfile::tempdir().expect("a directory");
    write_file(dir.path());
    let store = Arc::new(CountingStore {
        inner: LocalFileSystem::new_with_prefix(dir.path()).expect("a local store"),
        bytes: AtomicU64::new(0),
    });
    let object = store
        .head(&Path::from("obs.nc"))
        .await
        .expect("the file exists");
    let layout = Layout::new(&table_schema(), columns).expect("a layout");
    let format: Arc<dyn FileFormat> = Arc::new(
        NetcdfFormat::new(
            Arc::new(ListingFactory::dynamic()),
            NetcdfOptions::default(),
        )
        .with_enable_statistics(true),
    );
    let analyzed = analyze(
        &format,
        Arc::new(SessionContext::new()),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
        object,
        1,
        &layout,
        &DefaultArrowTypeWidening::new(),
    )
    .await;
    (analyzed, store.bytes.load(Ordering::SeqCst))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_netcdf_column_outside_the_statistics_columns_gets_no_read() {
    // Act
    let (all, all_bytes) = analyze_counted(None).await;
    let (named, named_bytes) = analyze_counted(Some(&["TEMP".to_string()])).await;

    // Assert: the analysis of each column reads both variables.
    assert!(!all.failed && !named.failed);
    assert_eq!(all.columns.len(), 2);
    assert_eq!(all.columns[1].min, Some(ScalarValue::Float64(Some(30.0))));
    // Assert: the analysis of TEMP gives the same range, and does not read PSAL.
    assert_eq!(named.columns.len(), 1);
    assert_eq!(named.columns[0], all.columns[0]);
    assert_eq!(named.columns[0].min, Some(ScalarValue::Float64(Some(5.0))));
    let variable_bytes = (ROWS * size_of::<f64>()) as u64 / 2;
    assert!(
        named_bytes + variable_bytes < all_bytes,
        "TEMP only read {named_bytes} bytes, each column read {all_bytes} bytes"
    );
}
