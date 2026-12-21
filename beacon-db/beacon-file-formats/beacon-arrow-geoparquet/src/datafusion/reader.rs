//! Low-level helpers for opening GeoParquet files and deriving their GeoArrow
//! output schema.
//!
//! These wrap the upstream async Parquet reader together with the `geoparquet`
//! crate's [`GeoParquetReaderBuilder`] extension so geometry columns described
//! in the file's `geo` metadata are decoded to their native GeoArrow type.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use beacon_datafusion_ext::prefetch::{PrefetchOptions, PrefetchPlan, PrefetchReader};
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
use parquet::arrow::async_reader::{AsyncFileReader, ParquetObjectReader};
use parquet::file::metadata::PageIndexPolicy;

/// Coordinate layout used when decoding geometry columns to native GeoArrow.
///
/// `Separated` stores each coordinate dimension in its own child array (struct
/// of `x`/`y` arrays), which round-trips Beacon's own GeoParquet writer output.
pub(crate) const COORD_TYPE: CoordType = CoordType::Separated;

/// The concrete async Parquet reader builder used throughout this crate.
pub(crate) type GeoStreamBuilder = ParquetRecordBatchStreamBuilder<Box<dyn AsyncFileReader>>;

/// Upper bound for the decoded file metadata one cache keeps.
const FILE_CACHE_BYTES: u64 = 256 * 1024 * 1024;

/// A file that no query opened for this long leaves the cache.
const FILE_CACHE_IDLE: Duration = Duration::from_secs(10 * 60);

/// The string and binary columns of a file that read as view types.
///
/// The modes and the default are the same as for the Parquet format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum ViewTypes {
    /// `LargeUtf8` reads as `Utf8View`. Every other column keeps its type.
    #[default]
    LargeStrings,
    /// Each string column reads as `Utf8View`, and each binary column that is
    /// not a geometry column as `BinaryView`.
    All,
    /// Each column keeps its file type.
    Off,
}

impl ViewTypes {
    /// The name of this mode in the schema cache key.
    pub(crate) fn key(self) -> &'static str {
        match self {
            ViewTypes::LargeStrings => "large_strings",
            ViewTypes::All => "all",
            ViewTypes::Off => "off",
        }
    }
}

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
    ///
    /// With `read_ahead`, the reader requests the next row groups of the plan
    /// while the current one decodes.
    pub(crate) fn stream_builder(
        &self,
        object_store: Arc<dyn ObjectStore>,
        object: &ObjectMeta,
        read_ahead: Option<ReadAhead>,
    ) -> GeoStreamBuilder {
        let plain = ParquetObjectReader::new(Arc::clone(&object_store), object.location.clone())
            .with_file_size(object.size);
        let reader: Box<dyn AsyncFileReader> = match read_ahead {
            None => Box::new(plain),
            Some(read_ahead) => Box::new(
                PrefetchReader::new(
                    Box::new(plain),
                    object_store,
                    object.location.clone(),
                    read_ahead.range,
                    read_ahead.options,
                )
                .with_metadata(Arc::clone(self.metadata.metadata()))
                .with_plan(read_ahead.plan),
            ),
        };
        ParquetRecordBatchStreamBuilder::new_with_metadata(reader, self.metadata.clone())
    }
}

/// The read-ahead of one file of a scan.
pub(crate) struct ReadAhead {
    /// The byte range of the scan partition.
    pub(crate) range: Option<Range<u64>>,
    /// The row groups the scan reads, set once the opener pruned them.
    pub(crate) plan: PrefetchPlan,
    /// How far the reader reads ahead.
    pub(crate) options: PrefetchOptions,
}

/// Identifies one version of one file in one store, read with one view mode.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FileKey {
    /// The store's display name, so equal paths in two stores do not collide.
    store: String,
    location: Path,
    size: u64,
    modified_micros: i64,
    e_tag: Option<String>,
    /// The view mode changes the decoded schema, so each mode has its own entry.
    view_types: ViewTypes,
    /// True when the entry holds the page index.
    page_index: bool,
}

impl FileKey {
    fn new(
        object_store: &dyn ObjectStore,
        object: &ObjectMeta,
        view_types: ViewTypes,
        page_index: bool,
    ) -> Self {
        Self {
            store: object_store.to_string(),
            location: object.location.clone(),
            size: object.size,
            modified_micros: object.last_modified.timestamp_micros(),
            e_tag: object.e_tag.clone(),
            view_types,
            page_index,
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
        view_types: ViewTypes,
    ) -> Result<Arc<OpenedFile>> {
        self.open(object_store, object, view_types, false).await
    }

    /// Open a file's metadata with its page index, when the table sets `enable_page_index`.
    ///
    /// The offset index lets a row filter fetch only the pages of the other columns
    /// that hold selected rows. A file without a page index still opens.
    pub(crate) async fn open_file_with_page_index(
        &self,
        object_store: Arc<dyn ObjectStore>,
        object: ObjectMeta,
        view_types: ViewTypes,
    ) -> Result<Arc<OpenedFile>> {
        self.open(object_store, object, view_types, true).await
    }

    async fn open(
        &self,
        object_store: Arc<dyn ObjectStore>,
        object: ObjectMeta,
        view_types: ViewTypes,
        page_index: bool,
    ) -> Result<Arc<OpenedFile>> {
        let key = FileKey::new(object_store.as_ref(), &object, view_types, page_index);
        let decode = decode_file(object_store, object, view_types, page_index);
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
        view_types: ViewTypes,
    ) -> Result<SchemaRef> {
        let file = self.open_file(object_store, object, view_types).await?;
        Ok(Arc::clone(file.schema()))
    }
}

async fn decode_file(
    object_store: Arc<dyn ObjectStore>,
    object: ObjectMeta,
    view_types: ViewTypes,
    page_index: bool,
) -> Result<Arc<OpenedFile>> {
    let policy = if page_index {
        PageIndexPolicy::Optional
    } else {
        PageIndexPolicy::Skip
    };
    let footer = DFParquetMetadata::new(object_store.as_ref(), &object)
        .with_page_index_policy(Some(policy))
        .fetch_metadata()
        .await?;
    let metadata = arrow_metadata(Arc::clone(&footer), ArrowReaderOptions::new())?;
    let builder = builder_over(Arc::clone(&object_store), &object, &metadata);
    let (schema, geo) = geo_schema(&builder)?;

    // The reader decodes straight into the view types, so no cast follows the read.
    let Some(views) = view_schema(metadata.schema(), view_types, geo.as_ref()) else {
        return Ok(Arc::new(OpenedFile {
            metadata,
            schema,
            geo,
        }));
    };
    let metadata = arrow_metadata(footer, ArrowReaderOptions::new().with_schema(views))?;
    let builder = builder_over(object_store, &object, &metadata);
    let (schema, geo) = geo_schema(&builder)?;
    Ok(Arc::new(OpenedFile {
        metadata,
        schema,
        geo,
    }))
}

fn arrow_metadata(
    footer: Arc<parquet::file::metadata::ParquetMetaData>,
    options: ArrowReaderOptions,
) -> Result<ArrowReaderMetadata> {
    match ArrowReaderMetadata::try_new(footer, options) {
        Ok(metadata) => Ok(metadata),
        Err(e) => Err(DataFusionError::External(Box::new(e))),
    }
}

fn builder_over(
    object_store: Arc<dyn ObjectStore>,
    object: &ObjectMeta,
    metadata: &ArrowReaderMetadata,
) -> GeoStreamBuilder {
    let reader: Box<dyn AsyncFileReader> = Box::new(
        ParquetObjectReader::new(object_store, object.location.clone()).with_file_size(object.size),
    );
    ParquetRecordBatchStreamBuilder::new_with_metadata(reader, metadata.clone())
}

/// `schema` with the top-level columns that `view_types` selects read as view
/// types, or `None` when no column changes.
fn view_schema(
    schema: &SchemaRef,
    view_types: ViewTypes,
    geo: Option<&GeoParquetMetadata>,
) -> Option<SchemaRef> {
    let mut changed = false;
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        match view_type(field, view_types, geo) {
            Some(data_type) => {
                changed = true;
                fields.push(Arc::new(field.as_ref().clone().with_data_type(data_type)));
            }
            None => fields.push(Arc::clone(field)),
        }
    }
    if !changed {
        return None;
    }
    Some(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

/// The view type `field` reads as under `view_types`, or `None` when it keeps its type.
///
/// A geometry column keeps `Binary`, because WKB geometry decodes from it.
fn view_type(
    field: &Field,
    view_types: ViewTypes,
    geo: Option<&GeoParquetMetadata>,
) -> Option<DataType> {
    match (view_types, field.data_type()) {
        (ViewTypes::Off, _) => None,
        (_, DataType::LargeUtf8) => Some(DataType::Utf8View),
        (ViewTypes::All, DataType::Utf8) => Some(DataType::Utf8View),
        (ViewTypes::All, DataType::Binary | DataType::LargeBinary) => {
            let geometry = match geo {
                Some(geo) => geo.columns.contains_key(field.name()),
                None => false,
            };
            if geometry {
                None
            } else {
                Some(DataType::BinaryView)
            }
        }
        _ => None,
    }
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
        cache.open_file(store, object, ViewTypes::default()).await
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

    /// The plain entry and the page index entry of one file are kept apart.
    #[tokio::test]
    async fn only_the_page_index_variant_holds_the_offset_index() {
        let dir = tempfile::tempdir().unwrap();
        write_file(&dir.path().join("c.parquet"));
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let object = store.head(&Path::from("c.parquet")).await.unwrap();

        let cache = GeoParquetFileCache::new();
        let plain = cache
            .open_file(Arc::clone(&store), object.clone(), ViewTypes::default())
            .await
            .unwrap();
        let indexed = cache
            .open_file_with_page_index(Arc::clone(&store), object, ViewTypes::default())
            .await
            .unwrap();
        assert!(plain.metadata.metadata().offset_index().is_none());
        assert!(indexed.metadata.metadata().offset_index().is_some());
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
            .open_file(Arc::clone(&store), object.clone(), ViewTypes::default())
            .await
            .unwrap();
        let b = second
            .open_file(Arc::clone(&store), object, ViewTypes::default())
            .await
            .unwrap();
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
            .open_file(Arc::clone(&store), first.clone(), ViewTypes::default())
            .await
            .unwrap();

        let again = cache
            .open_file(Arc::clone(&store), first.clone(), ViewTypes::default())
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
        let after = cache
            .open_file(Arc::clone(&store), changed, ViewTypes::default())
            .await
            .unwrap();
        assert!(!Arc::ptr_eq(&before, &after), "a new version decodes again");
    }

    /// A schema with each string and binary type, and a WKB geometry column.
    fn mixed_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("large", DataType::LargeUtf8, true),
            Field::new("small", DataType::Utf8, false),
            Field::new("blob", DataType::Binary, true),
            Field::new("geometry", DataType::Binary, true),
            Field::new("n", DataType::Int64, false),
        ]))
    }

    /// `geo` metadata that names `geometry` as a WKB column.
    fn geo_with_geometry() -> GeoParquetMetadata {
        serde_json::from_str(
            r#"{"version":"1.1.0","primary_column":"geometry",
                "columns":{"geometry":{"encoding":"WKB","geometry_types":[]}}}"#,
        )
        .unwrap()
    }

    /// The data types of `schema`, in order.
    fn types_of(schema: &SchemaRef) -> Vec<DataType> {
        let mut types = Vec::new();
        for field in schema.fields() {
            types.push(field.data_type().clone());
        }
        types
    }

    #[test]
    fn the_default_reads_only_large_strings_as_views() {
        let geo = geo_with_geometry();
        let views = view_schema(&mixed_schema(), ViewTypes::LargeStrings, Some(&geo))
            .expect("the large string changes");
        assert_eq!(
            types_of(&views),
            vec![
                DataType::Utf8View,
                DataType::Utf8,
                DataType::Binary,
                DataType::Binary,
                DataType::Int64,
            ]
        );
        assert!(views.field(0).is_nullable());
    }

    #[test]
    fn all_reads_strings_and_binaries_as_views_but_not_geometry() {
        let geo = geo_with_geometry();
        let views = view_schema(&mixed_schema(), ViewTypes::All, Some(&geo))
            .expect("the string and binary columns change");
        assert_eq!(
            types_of(&views),
            vec![
                DataType::Utf8View,
                DataType::Utf8View,
                DataType::BinaryView,
                DataType::Binary,
                DataType::Int64,
            ]
        );
    }

    #[test]
    fn off_keeps_every_type() {
        let geo = geo_with_geometry();
        assert!(view_schema(&mixed_schema(), ViewTypes::Off, Some(&geo)).is_none());
    }

    /// Each view mode has its own cache entry, with its own schema.
    #[tokio::test]
    async fn each_view_mode_has_its_own_entry() {
        let dir = tempfile::tempdir().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow::array::StringArray::from(vec!["a", "b"]))],
        )
        .unwrap();
        let file = std::fs::File::create(dir.path().join("e.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let object = store.head(&Path::from("e.parquet")).await.unwrap();

        let cache = GeoParquetFileCache::new();
        let plain = cache
            .fetch_schema(Arc::clone(&store), object.clone(), ViewTypes::LargeStrings)
            .await
            .unwrap();
        let views = cache
            .fetch_schema(Arc::clone(&store), object, ViewTypes::All)
            .await
            .unwrap();
        assert_eq!(plain.field(0).data_type(), &DataType::Utf8);
        assert_eq!(views.field(0).data_type(), &DataType::Utf8View);
    }
}
