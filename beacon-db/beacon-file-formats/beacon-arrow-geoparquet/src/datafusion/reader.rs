//! Low-level helpers for opening GeoParquet files and deriving their GeoArrow
//! output schema.
//!
//! These wrap the upstream async Parquet reader together with the `geoparquet`
//! crate's [`GeoParquetReaderBuilder`] extension so geometry columns described
//! in the file's `geo` metadata are decoded to their native GeoArrow type.

use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::SchemaRef;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionConfig;
use datafusion_datasource_parquet::metadata::DFParquetMetadata;
use geoarrow_schema::CoordType;
use geoparquet::metadata::GeoParquetMetadata;
use geoparquet::reader::GeoParquetReaderBuilder;
use moka::future::Cache;
use object_store::path::Path;
use object_store::{ObjectMeta, ObjectStore};
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
use parquet::arrow::async_reader::ParquetObjectReader;
use parquet::file::metadata::PageIndexPolicy;

/// Coordinate layout used when decoding geometry columns to native GeoArrow.
///
/// `Separated` stores each coordinate dimension in its own child array (struct
/// of `x`/`y` arrays), which round-trips Beacon's own GeoParquet writer output.
pub(crate) const COORD_TYPE: CoordType = CoordType::Separated;

/// The concrete async Parquet reader builder used throughout this crate.
pub(crate) type GeoStreamBuilder = ParquetRecordBatchStreamBuilder<ParquetObjectReader>;

/// Upper bound for the decoded file metadata one cache keeps.
const FILE_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// A file that no query opened for this long leaves the cache.
const FILE_CACHE_IDLE: Duration = Duration::from_secs(10 * 60);

/// One file's decoded footer, with the GeoArrow schema and `geo` metadata derived from it.
#[derive(Debug)]
pub(crate) struct OpenedFile {
    metadata: ArrowReaderMetadata,
    schema: SchemaRef,
    geo: Option<GeoParquetMetadata>,
}

impl OpenedFile {
    /// The file's GeoArrow output schema.
    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The file's `geo` metadata. `None` for a plain Parquet file.
    pub(crate) fn geo(&self) -> Option<&GeoParquetMetadata> {
        self.geo.as_ref()
    }

    /// A streaming reader builder over the decoded footer. It does no I/O.
    pub(crate) fn stream_builder(
        &self,
        object_store: Arc<dyn ObjectStore>,
        object: &ObjectMeta,
    ) -> GeoStreamBuilder {
        let reader = ParquetObjectReader::new(object_store, object.location.clone())
            .with_file_size(object.size);
        ParquetRecordBatchStreamBuilder::new_with_metadata(reader, self.metadata.clone())
    }
}

/// Identifies one version of one file in one store.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileKey {
    /// The store's display name, so equal paths in two stores do not collide.
    store: String,
    location: Path,
    size: u64,
    modified_micros: i64,
    e_tag: Option<String>,
}

impl FileKey {
    fn new(object_store: &dyn ObjectStore, object: &ObjectMeta) -> Self {
        Self {
            store: object_store.to_string(),
            location: object.location.clone(),
            size: object.size,
            modified_micros: object.last_modified.timestamp_micros(),
            e_tag: object.e_tag.clone(),
        }
    }
}

/// The cost of an entry, in bytes of decoded metadata.
fn file_weight(_key: &FileKey, file: &Arc<OpenedFile>) -> u32 {
    let bytes = file.metadata.metadata().memory_size();
    u32::try_from(bytes).unwrap_or(u32::MAX)
}

/// The decoded footers of the GeoParquet files that one engine reads.
///
/// An engine registers one cache in its session config, so engines in one
/// process do not share entries or memory. A session without a registered
/// cache gets an empty cache for each scan.
#[derive(Debug)]
pub struct GeoParquetFileCache {
    files: Cache<FileKey, Arc<OpenedFile>>,
}

impl Default for GeoParquetFileCache {
    fn default() -> Self {
        Self::new()
    }
}

impl GeoParquetFileCache {
    /// A cache of at most 256 MiB of decoded metadata. An entry leaves after
    /// 10 minutes without use.
    pub fn new() -> Self {
        Self {
            files: Cache::builder()
                .max_capacity(FILE_CACHE_BYTES)
                .weigher(file_weight)
                .time_to_idle(FILE_CACHE_IDLE)
                .build(),
        }
    }

    /// The cache registered in `config`, or a new empty cache when there is none.
    pub fn of_session(config: &SessionConfig) -> Arc<Self> {
        match config.get_extension::<Self>() {
            Some(cache) => cache,
            None => Arc::new(Self::new()),
        }
    }

    /// Open a file's metadata, decoded once per file version.
    ///
    /// Concurrent callers for the same file wait for one decode, so the partitions
    /// of a scan read and parse the footer once. The page index is not read: on
    /// scans split over many partitions it made the reads slower.
    pub(crate) async fn open_file(
        &self,
        object_store: Arc<dyn ObjectStore>,
        object: ObjectMeta,
    ) -> Result<Arc<OpenedFile>> {
        let key = FileKey::new(object_store.as_ref(), &object);
        let decode = decode_file(object_store, object);
        match self.files.try_get_with(key, decode).await {
            Ok(file) => Ok(file),
            Err(e) => Err(DataFusionError::Shared(e)),
        }
    }

    /// Fetch the GeoArrow output schema for a single object, used for schema
    /// inference. It reads the file metadata through the cache, so a later scan
    /// of the same file decodes nothing.
    pub(crate) async fn fetch_schema(
        &self,
        object_store: Arc<dyn ObjectStore>,
        object: ObjectMeta,
    ) -> Result<SchemaRef> {
        let file = self.open_file(object_store, object).await?;
        Ok(Arc::clone(file.schema()))
    }
}

async fn decode_file(
    object_store: Arc<dyn ObjectStore>,
    object: ObjectMeta,
) -> Result<Arc<OpenedFile>> {
    let metadata = DFParquetMetadata::new(object_store.as_ref(), &object)
        .with_page_index_policy(Some(PageIndexPolicy::Skip))
        .fetch_metadata()
        .await?;
    let metadata = match ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new()) {
        Ok(metadata) => metadata,
        Err(e) => return Err(DataFusionError::External(Box::new(e))),
    };

    let reader =
        ParquetObjectReader::new(object_store, object.location.clone()).with_file_size(object.size);
    let builder = ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata.clone());
    let (schema, geo) = geo_schema(&builder)?;
    Ok(Arc::new(OpenedFile {
        metadata,
        schema,
        geo,
    }))
}

/// The output schema together with the `geo` metadata it was derived from.
///
/// Geometry columns described in the file's GeoParquet metadata are decoded to
/// their native GeoArrow type. A plain Parquet file answers `None` for the
/// metadata and its own Arrow schema, so it is still readable.
fn geo_schema(builder: &GeoStreamBuilder) -> Result<(SchemaRef, Option<GeoParquetMetadata>)> {
    match builder.geoparquet_metadata() {
        Some(geo_meta) => {
            let geo_meta = geo_meta.map_err(|e| DataFusionError::External(Box::new(e)))?;
            let schema = builder
                .geoarrow_schema(&geo_meta, true, COORD_TYPE)
                .map_err(|e| DataFusionError::External(Box::new(e)))?;
            Ok((schema, Some(geo_meta)))
        }
        None => Ok((builder.schema().clone(), None)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use object_store::ObjectStoreExt;
    use object_store::local::LocalFileSystem;
    use parquet::arrow::ArrowWriter;

    fn write_file(path: &std::path::Path) {
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
        )
        .unwrap();
        let mut writer =
            ArrowWriter::try_new(std::fs::File::create(path).unwrap(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// Open `object` through `cache`, as a task can own it.
    async fn open_in(
        cache: Arc<GeoParquetFileCache>,
        store: Arc<dyn ObjectStore>,
        object: ObjectMeta,
    ) -> Result<Arc<OpenedFile>> {
        cache.open_file(store, object).await
    }

    /// Scan partitions open the same file at the same time. They must share one decode.
    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_opens_of_one_file_share_one_decode() {
        let dir = tempfile::tempdir().unwrap();
        write_file(&dir.path().join("a.parquet"));
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let object = store.head(&Path::from("a.parquet")).await.unwrap();
        let cache = Arc::new(GeoParquetFileCache::new());

        let mut opens = Vec::new();
        for _ in 0..24 {
            opens.push(tokio::spawn(open_in(
                Arc::clone(&cache),
                Arc::clone(&store),
                object.clone(),
            )));
        }
        let mut files = Vec::new();
        for open in opens {
            files.push(open.await.unwrap().unwrap());
        }
        for file in &files {
            assert!(
                Arc::ptr_eq(file, &files[0]),
                "each open decoded the footer again"
            );
        }
        assert_eq!(files[0].schema().fields().len(), 1);
    }

    /// The cache holds no page index.
    #[tokio::test]
    async fn an_opened_file_holds_no_page_index() {
        let dir = tempfile::tempdir().unwrap();
        write_file(&dir.path().join("c.parquet"));
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let object = store.head(&Path::from("c.parquet")).await.unwrap();

        let cache = GeoParquetFileCache::new();
        let file = cache.open_file(Arc::clone(&store), object).await.unwrap();
        assert!(file.metadata.metadata().offset_index().is_none());
    }

    /// Two engines in one process keep their own entries.
    #[tokio::test]
    async fn two_caches_do_not_share_entries() {
        let dir = tempfile::tempdir().unwrap();
        write_file(&dir.path().join("d.parquet"));
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let object = store.head(&Path::from("d.parquet")).await.unwrap();

        let first = GeoParquetFileCache::new();
        let second = GeoParquetFileCache::new();
        let a = first
            .open_file(Arc::clone(&store), object.clone())
            .await
            .unwrap();
        let b = second.open_file(Arc::clone(&store), object).await.unwrap();
        assert!(!Arc::ptr_eq(&a, &b), "each cache decodes on its own");
    }

    /// A session returns its registered cache, and a new one when it has none.
    #[test]
    fn a_session_returns_its_registered_cache() {
        let cache = Arc::new(GeoParquetFileCache::new());
        let config = SessionConfig::new().with_extension(Arc::clone(&cache));
        assert!(Arc::ptr_eq(
            &GeoParquetFileCache::of_session(&config),
            &cache
        ));

        let bare = SessionConfig::new();
        assert!(!Arc::ptr_eq(
            &GeoParquetFileCache::of_session(&bare),
            &cache
        ));
    }

    /// A file that changes on disk is decoded again, not served from the cache.
    #[tokio::test]
    async fn a_changed_file_is_decoded_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("b.parquet");
        write_file(&path);
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let location = Path::from("b.parquet");
        let first = store.head(&location).await.unwrap();
        let cache = GeoParquetFileCache::new();
        let before = cache
            .open_file(Arc::clone(&store), first.clone())
            .await
            .unwrap();

        let again = cache
            .open_file(Arc::clone(&store), first.clone())
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&before, &again),
            "the same version hits the cache"
        );

        std::fs::remove_file(&path).unwrap();
        write_file(&path);
        let mut changed = store.head(&location).await.unwrap();
        // A rewrite in the same microsecond keeps the time, so force a new tag.
        changed.e_tag = Some(format!("{:?}-new", changed.e_tag));
        let after = cache.open_file(Arc::clone(&store), changed).await.unwrap();
        assert!(!Arc::ptr_eq(&before, &after), "a new version decodes again");
    }
}
