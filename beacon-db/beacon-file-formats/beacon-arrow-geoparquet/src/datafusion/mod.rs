use std::{collections::HashMap, fmt::Debug, sync::Arc};

use arrow::datatypes::SchemaRef;
use beacon_common::file_descriptors::file_open_parallelism;
use beacon_datafusion_ext::format_ext::{DatasetMetadata, FileFormatFactoryExt, SchemaOptions};
use beacon_datafusion_ext::format_options::format_option;
use beacon_datafusion_ext::prefetch::PrefetchOptions;
use beacon_type_widening::{label_by_object, session_widening};
use datafusion::{
    catalog::{Session, memory::DataSourceExec},
    common::{ColumnStatistics, GetExt, Statistics, exec_datafusion_err},
    datasource::{
        file_format::{FileFormat, FileFormatFactory, file_compression_type::FileCompressionType},
        physical_plan::{FileScanConfig, FileScanConfigBuilder, FileSinkConfig, FileSource},
        sink::{DataSink, DataSinkExec},
        table_schema::TableSchema,
    },
    physical_expr::LexRequirement,
    physical_plan::ExecutionPlan,
};
use datafusion_datasource_parquet::metadata::DFParquetMetadata;
use futures::{StreamExt, TryStreamExt, stream};

use object_store::{ObjectMeta, ObjectStore};

use crate::datafusion::source::GeoParquetSource;

pub use geometry::WriteGeometry;
pub use reader::{GeoParquetFileCache, ViewTypes};

mod bbox;
mod decode;
mod filters;
mod geometry;
pub mod opener;
mod pruning;
mod reader;
mod row_filter;
pub mod sink;
pub mod source;

pub const GEOPARQUET_EXTENSION: &str = "geoparquet";

/// The options of GeoParquet. `force_view_types`, `pushdown_filters` and `enable_page_index`
/// are read options. The other options are write options.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct GeoParquetOptions {
    /// The column with the longitude of the point column.
    pub longitude_column: Option<String>,
    /// The column with the latitude of the point column.
    pub latitude_column: Option<String>,
    /// The name of the primary geometry column.
    #[serde(default)]
    pub geometry_column: Option<String>,
    /// The encoding of the geometry columns. `None` is [`GeometryEncoding::GeoArrow`].
    #[serde(default)]
    pub geometry_encoding: Option<GeometryEncoding>,
    /// `Some(true)` reads each string and binary column as a view type, `Some(false)`
    /// keeps the file types. `None` reads only `LargeUtf8` as `Utf8View`.
    #[serde(default)]
    pub force_view_types: Option<bool>,
    /// True when the scan filters rows while it decodes, and applies the
    /// filters on plain columns in full. `None` is `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pushdown_filters: Option<bool>,
    /// True when the scan loads the page index of each file, so the row
    /// filter reads only the pages it needs. `None` is `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_page_index: Option<bool>,
    /// True when the scan fetches the next row groups while the current one
    /// decodes. `None` is `false`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_group_read_ahead: Option<bool>,
    /// True when the read-ahead fetches the output columns after a row filter
    /// only while the filter keeps rows in at least half of the row groups.
    /// False reads every column ahead. `None` is `true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lead_column_read_ahead: Option<bool>,
}

/// The encoding of the geometry columns in a GeoParquet file.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GeometryEncoding {
    /// Native GeoArrow for a single geometry type, WKB for a mixed column.
    #[default]
    GeoArrow,
    /// WKB for each geometry column.
    Wkb,
}

impl std::str::FromStr for GeometryEncoding {
    type Err = datafusion::error::DataFusionError;

    fn from_str(value: &str) -> datafusion::error::Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "geoarrow" => Ok(GeometryEncoding::GeoArrow),
            "wkb" => Ok(GeometryEncoding::Wkb),
            other => Err(exec_datafusion_err!(
                "GeoParquet has no geometry encoding '{other}'. The encodings are 'geoarrow' \
                 and 'wkb'."
            )),
        }
    }
}

impl GeoParquetOptions {
    /// The option keys, without the `format.` prefix.
    pub const KEYS: [&str; 9] = [
        "longitude_column",
        "latitude_column",
        "geometry_column",
        "geometry_encoding",
        "force_view_types",
        "pushdown_filters",
        "enable_page_index",
        "row_group_read_ahead",
        "lead_column_read_ahead",
    ];

    /// The string and binary columns that read as view types.
    pub fn view_types(&self) -> ViewTypes {
        match self.force_view_types {
            None => ViewTypes::LargeStrings,
            Some(true) => ViewTypes::All,
            Some(false) => ViewTypes::Off,
        }
    }

    /// True when the scan filters rows while it decodes. On when not set.
    pub fn pushdown_filters(&self) -> bool {
        self.pushdown_filters.unwrap_or(true)
    }

    /// True when the scan loads the page index of each file. Off when not set.
    pub fn enable_page_index(&self) -> bool {
        self.enable_page_index.unwrap_or(false)
    }

    /// The read-ahead of the scan, or `None` when `row_group_read_ahead` is off.
    /// Off when not set. The lead column rule is on when not set.
    pub fn read_ahead(&self) -> Option<PrefetchOptions> {
        if !self.row_group_read_ahead.unwrap_or(false) {
            return None;
        }
        let lead_columns = self.lead_column_read_ahead.unwrap_or(true);
        Some(PrefetchOptions::REMOTE.with_lead_columns(lead_columns))
    }

    /// Apply the `OPTIONS` of a `COPY` or a table. A key in `format_options`
    /// wins over the value in `self`.
    pub fn apply_format_options(
        &mut self,
        format_options: &HashMap<String, String>,
    ) -> datafusion::error::Result<()> {
        for key in format_options.keys() {
            // DataFusion gives the `COPY` sink keys to the format too.
            if key.starts_with("execution.") {
                continue;
            }
            let bare = key.strip_prefix("format.").unwrap_or(key);
            if !Self::KEYS.contains(&bare) {
                return Err(exec_datafusion_err!(
                    "GeoParquet has no option '{bare}'. The options are 'longitude_column', \
                     'latitude_column', 'geometry_column', 'geometry_encoding', \
                     'force_view_types', 'pushdown_filters', 'enable_page_index', \
                     'row_group_read_ahead' and 'lead_column_read_ahead'."
                ));
            }
        }
        let value = |key| format_option(format_options, key).cloned();
        if let Some(column) = value("longitude_column") {
            self.longitude_column = Some(column);
        }
        if let Some(column) = value("latitude_column") {
            self.latitude_column = Some(column);
        }
        if let Some(column) = value("geometry_column") {
            self.geometry_column = Some(column);
        }
        if let Some(encoding) = value("geometry_encoding") {
            self.geometry_encoding = Some(encoding.parse()?);
        }
        if let Some(force) = value("force_view_types") {
            self.force_view_types = Some(parse_bool("force_view_types", &force)?);
        }
        if let Some(flag) = value("pushdown_filters") {
            self.pushdown_filters = Some(parse_bool("pushdown_filters", &flag)?);
        }
        if let Some(flag) = value("enable_page_index") {
            self.enable_page_index = Some(parse_bool("enable_page_index", &flag)?);
        }
        if let Some(flag) = value("row_group_read_ahead") {
            self.row_group_read_ahead = Some(parse_bool("row_group_read_ahead", &flag)?);
        }
        if let Some(flag) = value("lead_column_read_ahead") {
            self.lead_column_read_ahead = Some(parse_bool("lead_column_read_ahead", &flag)?);
        }
        Ok(())
    }
}

/// `true` or `false` for the option `key`, in any case. Another value is an error.
fn parse_bool(key: &str, value: &str) -> datafusion::error::Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(datafusion::error::DataFusionError::Configuration(format!(
            "{key} must be true or false, not '{other}'"
        ))),
    }
}

#[derive(Debug, Clone, Default)]
pub struct GeoParquetFormatFactory {
    pub options: GeoParquetOptions,
}

impl GeoParquetFormatFactory {
    pub fn new(options: GeoParquetOptions) -> Self {
        Self { options }
    }
}

impl FileFormatFactory for GeoParquetFormatFactory {
    fn create(
        &self,
        _state: &dyn Session,
        format_options: &HashMap<String, String>,
    ) -> datafusion::error::Result<Arc<dyn FileFormat>> {
        let mut options = self.options.clone();
        options.apply_format_options(format_options)?;
        Ok(Arc::new(GeoParquetFormat::new(options)))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        Arc::new(GeoParquetFormat::new(self.options.clone()))
    }

}

impl GetExt for GeoParquetFormatFactory {
    fn get_ext(&self) -> String {
        GEOPARQUET_EXTENSION.to_string()
    }
}

impl FileFormatFactoryExt for GeoParquetFormatFactory {
    /// GeoParquet opts into the schema cache on its options.
    fn schema_options_fingerprint(&self, format: &dyn FileFormat) -> Option<u64> {
        let format = format.downcast_ref::<GeoParquetFormat>()?;
        Some(
            SchemaOptions::new("geoparquet")
                .opt_str(format.options.longitude_column.as_deref())
                .opt_str(format.options.latitude_column.as_deref())
                .opt_str(format.options.geometry_column.as_deref())
                .str(format.options.view_types().key())
                .finish(),
        )
    }

    fn discover_datasets(
        &self,
        objects: &[ObjectMeta],
    ) -> datafusion::error::Result<Vec<DatasetMetadata>> {
        let datasets = objects
            .iter()
            .filter(|obj| {
                obj.location
                    .extension()
                    .map(|ext| ext == GEOPARQUET_EXTENSION)
                    .unwrap_or(false)
            })
            .map(|obj| DatasetMetadata::new(obj.location.to_string(), self.get_ext()))
            .collect();
        Ok(datasets)
    }

    fn file_format_name(&self) -> String {
        self.get_ext()
    }
}

#[derive(Debug, Clone)]
pub struct GeoParquetFormat {
    pub options: GeoParquetOptions,
}

impl GeoParquetFormat {
    pub fn new(options: GeoParquetOptions) -> Self {
        Self { options }
    }
}

#[async_trait::async_trait]
impl FileFormat for GeoParquetFormat {
    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    fn get_ext(&self) -> String {
        GEOPARQUET_EXTENSION.to_string()
    }

    fn get_ext_with_compression(
        &self,
        _file_compression_type: &FileCompressionType,
    ) -> datafusion::error::Result<String> {
        Ok(GEOPARQUET_EXTENSION.to_string())
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> datafusion::error::Result<SchemaRef> {
        // Read the GeoArrow schema of each file at the same time. Then merge the
        // schemas into one. The plain Parquet format does the same.
        let file_cache = GeoParquetFileCache::of_session(state.config());
        let view_types = self.options.view_types();
        let schemas = stream::iter(objects.iter().cloned())
            .map(|object| {
                let store = Arc::clone(store);
                let file_cache = Arc::clone(&file_cache);
                async move { file_cache.fetch_schema(store, object, view_types).await }
            })
            .buffered(file_open_parallelism())
            .try_collect::<Vec<_>>()
            .await?;

        if schemas.is_empty() {
            return Ok(Arc::new(arrow::datatypes::Schema::empty()));
        }

        // The rule of the session decides the result for a column that two
        // files describe differently. Each schema names its file, so a refused
        // column names both files.
        let super_schema = session_widening(state)
            .merge_schemas(&label_by_object(objects, &schemas))
            .map_err(|e| {
                exec_datafusion_err!("Failed to merge the schemas of the GeoParquet files: {}", e)
            })?;

        Ok(Arc::new(reconcile_field_metadata(&super_schema, &schemas)))
    }

    /// A GeoParquet file is a Parquet file, so the same converter the plain
    /// Parquet format uses reads it, and the two report the same numbers for the
    /// same bytes. Only the footer is read; no row group is decoded.
    ///
    /// A geometry column gets no range. DataFusion states a column's statistics
    /// as one minimum and one maximum scalar, and a bounding box is neither. The
    /// boxes a GeoParquet file does hold are per row group, and the scan reads
    /// them there, in `GeoParquetSource::try_pushdown_filters`, which is where
    /// they can drop work rather than only describe it.
    async fn infer_stats(
        &self,
        _state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::error::Result<Statistics> {
        let statistics = DFParquetMetadata::new(store.as_ref(), object)
            .fetch_statistics(&table_schema)
            .await?;

        Ok(drop_nested_column_ranges(statistics, &table_schema))
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let table_schema = TableSchema::new(
            conf.file_schema().clone(),
            conf.table_partition_cols().to_vec(),
        );
        // Preserve a projection that the scan pushed down into the incoming
        // source — rebuilding the source below would otherwise drop it.
        let projection = conf.file_source().projection().cloned();
        let source = GeoParquetSource::new(table_schema)
            .with_projection(projection)
            .with_type_widening(Arc::clone(&session_widening(state).strategy))
            .with_file_cache(GeoParquetFileCache::of_session(state.config()))
            .with_view_types(self.options.view_types())
            .with_pushdown_filters(self.options.pushdown_filters())
            .with_page_index(self.options.enable_page_index())
            .with_read_ahead(self.options.read_ahead());

        let conf = FileScanConfigBuilder::from(conf)
            .with_source(Arc::new(source))
            .build();

        Ok(DataSourceExec::from_data_source(conf))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let object_store = state.runtime_env().object_store(&conf.object_store_url)?;
        let geometry = WriteGeometry::plan(&input.schema(), &self.options)?;
        let sink = Arc::new(
            sink::GeoParquetSink::new(input.clone(), conf, object_store, geometry)?
                .with_geometry_encoding(self.options.geometry_encoding.unwrap_or_default()),
        ) as Arc<dyn DataSink>;

        Ok(Arc::new(DataSinkExec::new(input, sink, order_requirements)))
    }

    fn file_source(
        &self,
        table_schema: datafusion::datasource::table_schema::TableSchema,
    ) -> Arc<dyn FileSource> {
        Arc::new(
            GeoParquetSource::new(table_schema)
                .with_view_types(self.options.view_types())
                .with_pushdown_filters(self.options.pushdown_filters())
                .with_page_index(self.options.enable_page_index())
                .with_read_ahead(self.options.read_ahead()),
        )
    }
}

/// Report a nested column's range as unknown.
fn drop_nested_column_ranges(mut statistics: Statistics, table_schema: &SchemaRef) -> Statistics {
    for (field, column) in table_schema
        .fields()
        .iter()
        .zip(statistics.column_statistics.iter_mut())
    {
        if field.data_type().is_nested() {
            *column = ColumnStatistics::new_unknown();
        }
    }
    statistics
}

/// Settle the metadata of each field against the files behind it.
///
/// The GeoArrow extension keys mark a column as a geometry. They live in field
/// metadata. Without them a spatial function sees a plain struct of `x` and `y`
/// and refuses it. A geometry column then reads in no spatial function.
fn reconcile_field_metadata(
    merged: &arrow::datatypes::Schema,
    schemas: &[SchemaRef],
) -> arrow::datatypes::Schema {
    let fields = merged
        .fields()
        .iter()
        .map(|merged_field| {
            let mut sources = schemas
                .iter()
                .filter_map(|schema| schema.field_with_name(merged_field.name()).ok());

            let agreed = match sources.next() {
                Some(first)
                    if !first.metadata().is_empty()
                        && first.data_type() == merged_field.data_type()
                        && !sources.any(|other| {
                            other.metadata() != first.metadata()
                                || other.data_type() != first.data_type()
                        }) =>
                {
                    first.metadata().clone()
                }
                _ => std::collections::HashMap::new(),
            };

            if &agreed == merged_field.metadata() {
                return merged_field.clone();
            }
            Arc::new(merged_field.as_ref().clone().with_metadata(agreed))
        })
        .collect::<Vec<_>>();

    arrow::datatypes::Schema::new_with_metadata(fields, merged.metadata().clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, AsArray, Int32Array};
    use arrow::datatypes::{DataType, Field, Float64Type, Int32Type, Schema};
    use arrow::record_batch::RecordBatch;
    use beacon_type_widening::{
        ArrowTypeWideningStrategy, DefaultArrowTypeWidening,
    };
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::physical_plan::{FileOpener, FileScanConfigBuilder};
    use datafusion::execution::object_store::ObjectStoreUrl;
    use futures::StreamExt;
    use geoarrow::array::PointBuilder;
    use geoarrow::datatypes::{Dimension, Metadata, PointType};
    use geoarrow_array::GeoArrowArray;
    use geoparquet::writer::{
        GeoParquetRecordBatchEncoder, GeoParquetWriterEncoding, GeoParquetWriterOptionsBuilder,
    };
    use object_store::ObjectStore;
    use object_store::ObjectStoreExt;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use parquet::arrow::ArrowWriter;

    /// Build an in-memory GeoParquet file with a native GeoArrow point column
    /// (`geometry`) and an `id` column, returning the encoded bytes.
    fn write_geoparquet_fixture() -> Vec<u8> {
        write_geoparquet_fixture_with(Metadata::default())
    }

    /// The same file, with the GeoArrow metadata that the caller states. A
    /// coordinate reference system lands in that metadata, so two calls give two
    /// files that describe the same geometry differently.
    fn write_geoparquet_fixture_with(metadata: Metadata) -> Vec<u8> {
        let point_type = PointType::new(Dimension::XY, Arc::new(metadata));
        let geometry_field = Arc::new(point_type.to_field("geometry", true));
        let id_field = Arc::new(Field::new("id", DataType::Int32, false));
        let schema = Arc::new(Schema::new(vec![id_field, geometry_field]));

        let mut point_builder =
            PointBuilder::new(PointType::new(Dimension::XY, Arc::new(Metadata::default())));
        for coord in [(1.0_f64, 2.0_f64), (3.0, 4.0), (5.0, 6.0)] {
            point_builder.push_coord(Some(&coord));
        }
        let geometry: ArrayRef = point_builder.finish().to_array_ref();
        let ids: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));

        let batch = RecordBatch::try_new(schema.clone(), vec![ids, geometry]).unwrap();

        let options = GeoParquetWriterOptionsBuilder::default()
            .set_encoding(GeoParquetWriterEncoding::GeoArrow)
            .build();
        let mut encoder = GeoParquetRecordBatchEncoder::try_new(&schema, &options).unwrap();

        let mut buf: Vec<u8> = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, encoder.target_schema(), None).unwrap();
            let encoded = encoder.encode_record_batch(&batch).unwrap();
            writer.write(&encoded).unwrap();
            let kv = encoder.into_keyvalue().unwrap();
            writer.append_key_value_metadata(kv);
            writer.finish().unwrap();
        }
        buf
    }

    async fn put_fixture(store: &Arc<InMemory>, path: &Path) -> ObjectMeta {
        put_bytes(store, path, write_geoparquet_fixture()).await
    }

    async fn put_bytes(store: &Arc<InMemory>, path: &Path, bytes: Vec<u8>) -> ObjectMeta {
        store
            .put(path, bytes::Bytes::from(bytes).into())
            .await
            .expect("write fixture");
        store.head(path).await.expect("head fixture")
    }

    #[tokio::test]
    async fn infer_schema_decodes_geometry_to_native_geoarrow() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let path = Path::from("test.geoparquet");
        let object = put_fixture(&store, &path).await;

        let format = GeoParquetFormat::new(GeoParquetOptions::default());
        let ctx = datafusion::prelude::SessionContext::new();

        let schema = format
            .infer_schema(&ctx.state(), &object_store, &[object])
            .await
            .expect("infer schema");

        let geometry = schema.field_with_name("geometry").expect("geometry field");
        // Geometry is decoded to its native GeoArrow storage (a struct of x/y
        // child arrays for the Separated coord layout), not left as opaque WKB
        // binary.
        let DataType::Struct(children) = geometry.data_type() else {
            panic!(
                "geometry should decode to a native GeoArrow struct, got {:?}",
                geometry.data_type()
            );
        };
        let child_names: Vec<&str> = children.iter().map(|f| f.name().as_str()).collect();
        assert!(
            child_names.contains(&"x") && child_names.contains(&"y"),
            "geometry struct should have x/y children, got {child_names:?}"
        );
        assert!(schema.field_with_name("id").is_ok());

        // The GeoArrow extension name survives the schema merge. Without it the
        // spatial functions read the column as a plain struct and refuse it.
        assert_eq!(
            geometry
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str),
            Some("geoarrow.point")
        );
    }

    #[tokio::test]
    async fn opener_reads_back_rows_and_geometry() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let path = Path::from("test.geoparquet");
        let object = put_fixture(&store, &path).await;

        let table_schema = GeoParquetFileCache::new()
            .fetch_schema(object_store.clone(), object.clone(), ViewTypes::default())
            .await
            .expect("schema");
        let ts = TableSchema::from_file_schema(table_schema);
        let source = GeoParquetSource::new(ts);

        let conf = FileScanConfigBuilder::new(
            ObjectStoreUrl::parse("memory://").unwrap(),
            Arc::new(source.clone()) as Arc<dyn FileSource>,
        )
        .build();
        let opener = source
            .create_file_opener(object_store, &conf, 0)
            .expect("opener");

        let stream = opener
            .open(PartitionedFile::from(object))
            .expect("open")
            .await
            .expect("stream");
        let batches: Vec<_> = stream
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("batches ok");

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, 3);

        let full = arrow::compute::concat_batches(&batches[0].schema(), &batches).expect("concat");
        let id_idx = full.schema().index_of("id").expect("id column");
        let ids = full.column(id_idx).as_primitive::<Int32Type>();
        assert_eq!(ids.values(), &[1, 2, 3]);

        // Geometry column round-trips as a native GeoArrow struct (x, y children).
        let geom_idx = full.schema().index_of("geometry").expect("geometry column");
        let geom = full.column(geom_idx).as_struct();
        let x = geom
            .column_by_name("x")
            .expect("x child")
            .as_primitive::<Float64Type>();
        let y = geom
            .column_by_name("y")
            .expect("y child")
            .as_primitive::<Float64Type>();
        assert_eq!(x.values(), &[1.0, 3.0, 5.0]);
        assert_eq!(y.values(), &[2.0, 4.0, 6.0]);
    }

    #[tokio::test]
    async fn opener_applies_column_projection() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let path = Path::from("test.geoparquet");
        let object = put_fixture(&store, &path).await;

        let file_cache = Arc::new(GeoParquetFileCache::new());
        let file_schema = file_cache
            .fetch_schema(object_store.clone(), object.clone(), ViewTypes::default())
            .await
            .expect("schema");
        // Project to the `id` column only — geometry should be dropped.
        let id_idx = file_schema.index_of("id").expect("id column");
        let projected: SchemaRef = Arc::new(file_schema.project(&[id_idx]).expect("project"));

        let opener = opener::GeoParquetOpener::new(
            object_store,
            projected,
            128 * 1024,
            None,
            filters::ScanFilters::new(true),
            file_schema.clone(),
            &Default::default(),
            DefaultArrowTypeWidening::new().physical_expr_adapter_factory(),
            file_cache,
            ViewTypes::default(),
        );
        let stream = opener
            .open(PartitionedFile::from(object))
            .expect("open")
            .await
            .expect("stream");
        let batches: Vec<_> = stream
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("batches ok");

        let full = arrow::compute::concat_batches(&batches[0].schema(), &batches).expect("concat");
        let out_schema = full.schema();
        let names: Vec<&str> = out_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(names, vec!["id"], "only the projected column should remain");
        assert_eq!(full.num_rows(), 3);
        assert_eq!(
            full.column(0).as_primitive::<Int32Type>().values(),
            &[1, 2, 3]
        );
    }

    /// A field keeps its metadata while every file agrees on it, and loses it
    /// as soon as two files disagree. The GeoArrow extension keys travel in that
    /// metadata, and they are what make a column a geometry.
    /// Two files with the same geometry merge into one geometry column. The
    /// column keeps the GeoArrow keys, so the spatial functions still read it.
    #[tokio::test]
    async fn two_files_with_the_same_geometry_merge() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let first = put_fixture(&store, &Path::from("a.geoparquet")).await;
        let second = put_fixture(&store, &Path::from("b.geoparquet")).await;

        let ctx = datafusion::prelude::SessionContext::new();
        let schema = GeoParquetFormat::new(GeoParquetOptions::default())
            .infer_schema(&ctx.state(), &object_store, &[first, second])
            .await
            .expect("two equal geometry columns merge");

        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            vec!["id", "geometry"],
            "the union holds each name once"
        );
        let geometry = schema.field_with_name("geometry").expect("geometry field");
        assert!(matches!(geometry.data_type(), DataType::Struct(_)));
        assert_eq!(
            geometry
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str),
            Some("geoarrow.point"),
            "the merge keeps the GeoArrow keys of the column"
        );
    }

    /// Two files that state two coordinate reference systems still merge, and the
    /// column keeps its GeoArrow keys.
    ///
    /// The reader does not carry the system into the field metadata. It reads the
    /// extension name alone, so the merge sees two equal fields. A query over both
    /// files therefore reads two systems as one column.
    #[tokio::test]
    async fn two_files_with_two_coordinate_systems_still_merge() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let crs = |code: &str| {
            Metadata::new(
                geoarrow_schema::Crs::from_authority_code(code.to_string()),
                None,
            )
        };
        let first = put_bytes(
            &store,
            &Path::from("wgs84.geoparquet"),
            write_geoparquet_fixture_with(crs("EPSG:4326")),
        )
        .await;
        let second = put_bytes(
            &store,
            &Path::from("web.geoparquet"),
            write_geoparquet_fixture_with(crs("EPSG:3857")),
        )
        .await;

        let ctx = datafusion::prelude::SessionContext::new();
        let schema = GeoParquetFormat::new(GeoParquetOptions::default())
            .infer_schema(&ctx.state(), &object_store, &[first, second])
            .await
            .expect("the two fields are equal, so the merge succeeds");

        let geometry = schema.field_with_name("geometry").expect("geometry field");
        assert!(matches!(geometry.data_type(), DataType::Struct(_)));
        assert_eq!(
            geometry
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str),
            Some("geoarrow.point")
        );
        assert!(
            !geometry.metadata().contains_key("ARROW:extension:metadata"),
            "the reader drops the coordinate system, so the merge cannot see it"
        );
    }

    /// One file states a geometry for a column, and one file states a number. The
    /// merge refuses the pair, in either order.
    #[tokio::test]
    async fn a_geometry_column_and_a_plain_column_do_not_merge() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let geometry = put_fixture(&store, &Path::from("points.geoparquet")).await;

        // A plain Parquet file that gives `geometry` a number.
        let plain_schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("geometry", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            plain_schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![1])) as ArrayRef,
                Arc::new(arrow::array::Float64Array::from(vec![1.5])) as ArrayRef,
            ],
        )
        .unwrap();
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, plain_schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let plain = put_bytes(&store, &Path::from("plain.parquet"), buf).await;

        let ctx = datafusion::prelude::SessionContext::new();
        let format = GeoParquetFormat::new(GeoParquetOptions::default());
        for pair in [[geometry.clone(), plain.clone()], [plain, geometry]] {
            assert!(
                format
                    .infer_schema(&ctx.state(), &object_store, &pair)
                    .await
                    .is_err(),
                "a geometry column and a Float64 column have no single type"
            );
        }
    }

    #[test]
    fn field_metadata_survives_only_while_the_files_agree() {
        // A real GeoArrow point field, as a file states it. The coordinate
        // reference system lands in `ARROW:extension:metadata`, so two systems
        // give two metadata sets.
        let point = |crs: Option<&str>| {
            let metadata = match crs {
                Some(code) => Metadata::new(
                    geoarrow_schema::Crs::from_authority_code(code.to_string()),
                    None,
                ),
                None => Metadata::default(),
            };
            let point_type = PointType::new(Dimension::XY, Arc::new(metadata));
            Arc::new(Schema::new(vec![point_type.to_field("geometry", true)])) as SchemaRef
        };
        let geometry_type = point(None)
            .field_with_name("geometry")
            .unwrap()
            .data_type()
            .clone();
        let plain = Arc::new(Schema::new(vec![Field::new(
            "geometry",
            geometry_type,
            true,
        )])) as SchemaRef;

        let extension = |schemas: &[SchemaRef]| {
            let labeled: Vec<_> = schemas
                .iter()
                .map(|schema| {
                    beacon_type_widening::LabeledSchema::unlabeled(Arc::clone(
                        schema,
                    ))
                })
                .collect();
            let merged =
                beacon_type_widening::ArrowTypeWidening::default_extension()
                    .merge_schemas(&labeled)
                    .expect("merge");
            reconcile_field_metadata(&merged, schemas)
                .field_with_name("geometry")
                .expect("geometry")
                .metadata()
                .get("ARROW:extension:name")
                .cloned()
        };

        let agreeing = [point(None), point(None)];
        assert_eq!(extension(&agreeing), Some("geoarrow.point".to_string()));

        // Two coordinate systems are two metadata sets, so the column goes plain.
        let disagreeing = [point(Some("EPSG:4326")), point(Some("EPSG:3857"))];
        assert_eq!(extension(&disagreeing), None);

        // A file that states nothing is a disagreement too.
        assert_eq!(extension(&[point(None), plain]), None);
    }

    #[tokio::test]
    async fn discover_datasets_filters_by_extension() {
        let factory = <GeoParquetFormatFactory as Default>::default();
        let objects = vec![
            object_meta("a.geoparquet"),
            object_meta("nested/b.geoparquet"),
            object_meta("c.parquet"),
            object_meta("d.csv"),
            object_meta("no_extension"),
        ];

        let discovered = factory.discover_datasets(&objects).expect("discover");
        let paths: Vec<&str> = discovered.iter().map(|d| d.file_path.as_str()).collect();

        assert_eq!(paths, vec!["a.geoparquet", "nested/b.geoparquet"]);
        assert!(discovered.iter().all(|d| d.format == "geoparquet"));
    }

    #[tokio::test]
    async fn reads_plain_parquet_without_geo_metadata() {
        // A regular Parquet file (no `geo` key) should still be readable: the
        // schema falls back to plain Arrow and no geometry decoding occurs.
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let path = Path::from("plain.parquet");

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![7, 8]))])
                .unwrap();
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), None).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        store
            .put(&path, bytes::Bytes::from(buf).into())
            .await
            .unwrap();
        let object = store.head(&path).await.unwrap();

        let file_cache = Arc::new(GeoParquetFileCache::new());
        let inferred = file_cache
            .fetch_schema(object_store.clone(), object.clone(), ViewTypes::default())
            .await
            .expect("plain parquet should infer a schema");
        assert!(inferred.field_with_name("id").is_ok());
        assert!(inferred.field_with_name("geometry").is_err());

        let opener = opener::GeoParquetOpener::new(
            object_store,
            inferred.clone(),
            128 * 1024,
            None,
            filters::ScanFilters::new(true),
            inferred.clone(),
            &Default::default(),
            DefaultArrowTypeWidening::new().physical_expr_adapter_factory(),
            file_cache,
            ViewTypes::default(),
        );
        let stream = opener
            .open(PartitionedFile::from(object))
            .expect("open")
            .await
            .expect("stream");
        let batches: Vec<_> = stream
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .expect("batches ok");
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 2);
    }

    // ── lon/lat column auto-detection ──────────────────────────────────

    fn float_schema(names: &[&str]) -> Schema {
        Schema::new(
            names
                .iter()
                .map(|name| Field::new(*name, DataType::Float64, true))
                .collect::<Vec<_>>(),
        )
    }

    fn point_plan(longitude: &str, latitude: &str) -> WriteGeometry {
        WriteGeometry::Point {
            longitude: longitude.to_string(),
            latitude: latitude.to_string(),
            name: "geometry".to_string(),
        }
    }

    #[test]
    fn detection_knows_each_coordinate_name_in_any_case() {
        for longitude in ["lon", "Long", "LNG", "longitude", "X"] {
            for latitude in ["LAT", "Latitude", "y"] {
                let schema = float_schema(&["id", longitude, latitude]);
                assert_eq!(
                    WriteGeometry::plan(&schema, &GeoParquetOptions::default()).unwrap(),
                    point_plan(longitude, latitude)
                );
            }
        }
    }

    #[test]
    fn detection_skips_a_name_that_only_contains_a_coordinate_name() {
        let schema = float_schema(&[
            "salinity",
            "platform",
            "max_depth",
            "easting",
            "northing",
            "lat_deg",
            "lon",
            "lat",
        ]);
        assert_eq!(
            WriteGeometry::plan(&schema, &GeoParquetOptions::default()).unwrap(),
            point_plan("lon", "lat")
        );
    }

    #[test]
    fn one_named_column_detects_the_other() {
        let schema = float_schema(&["east", "lat"]);
        let options = GeoParquetOptions {
            longitude_column: Some("east".to_string()),
            ..Default::default()
        };
        assert_eq!(
            WriteGeometry::plan(&schema, &options).unwrap(),
            point_plan("east", "lat")
        );
    }

    #[test]
    fn the_coordinate_options_win_over_a_geometry_column() {
        let point = PointType::new(Dimension::XY, Arc::new(Metadata::default()));
        let schema = Schema::new(vec![
            Field::new("east", DataType::Float64, true),
            Field::new("north", DataType::Float64, true),
            point.to_field("shape", true),
        ]);
        let options = GeoParquetOptions {
            longitude_column: Some("east".to_string()),
            latitude_column: Some("north".to_string()),
            geometry_column: None,
            geometry_encoding: None,
            force_view_types: None,
            pushdown_filters: None,
            enable_page_index: None,
            row_group_read_ahead: None,
            lead_column_read_ahead: None,
        };
        assert_eq!(
            WriteGeometry::plan(&schema, &options).unwrap(),
            point_plan("east", "north")
        );
    }

    #[test]
    fn a_geometry_column_option_that_names_no_geometry_column_is_an_error() {
        let point = PointType::new(Dimension::XY, Arc::new(Metadata::default()));
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            point.to_field("shape", true),
        ]);
        let options = GeoParquetOptions {
            geometry_column: Some("id".to_string()),
            ..Default::default()
        };
        let error = WriteGeometry::plan(&schema, &options)
            .unwrap_err()
            .to_string();
        assert!(error.contains("'id'") && error.contains("shape"), "{error}");
    }

    #[test]
    fn options_read_the_bare_and_the_prefixed_keys() {
        let mut options = GeoParquetOptions::default();
        options
            .apply_format_options(&HashMap::from([
                ("format.longitude_column".to_string(), "East".to_string()),
                ("latitude_column".to_string(), "North".to_string()),
                ("format.geometry_column".to_string(), "Geom".to_string()),
                ("format.geometry_encoding".to_string(), " WKB ".to_string()),
                (
                    "execution.keep_partition_by_columns".to_string(),
                    "true".to_string(),
                ),
            ]))
            .unwrap();
        assert_eq!(options.longitude_column.as_deref(), Some("East"));
        assert_eq!(options.latitude_column.as_deref(), Some("North"));
        assert_eq!(options.geometry_column.as_deref(), Some("Geom"));
        assert_eq!(options.geometry_encoding, Some(GeometryEncoding::Wkb));
        assert!(
            options.pushdown_filters(),
            "the row filter is on when not set"
        );
    }

    #[test]
    fn the_pushdown_filters_option_reads_a_flag() {
        let mut options = GeoParquetOptions::default();
        options
            .apply_format_options(&HashMap::from([(
                "format.pushdown_filters".to_string(),
                " FALSE ".to_string(),
            )]))
            .unwrap();
        assert!(!options.pushdown_filters());

        let error = options
            .apply_format_options(&HashMap::from([(
                "pushdown_filters".to_string(),
                "maybe".to_string(),
            )]))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("pushdown_filters must be true or false"),
            "{error}"
        );
    }

    /// The option value of `force_view_types`, or the error it gives.
    fn view_types_of(value: &str) -> datafusion::error::Result<ViewTypes> {
        let mut options = GeoParquetOptions::default();
        options.apply_format_options(&HashMap::from([(
            "format.force_view_types".to_string(),
            value.to_string(),
        )]))?;
        Ok(options.view_types())
    }

    #[test]
    fn force_view_types_selects_the_view_mode() {
        assert_eq!(
            GeoParquetOptions::default().view_types(),
            ViewTypes::LargeStrings
        );
        assert_eq!(view_types_of("true").unwrap(), ViewTypes::All);
        assert_eq!(view_types_of("FALSE").unwrap(), ViewTypes::Off);
        let error = view_types_of("yes").unwrap_err().to_string();
        assert!(
            error.contains("force_view_types") && error.contains("'yes'"),
            "{error}"
        );
    }

    /// Two tables with other view modes do not share a cached schema.
    #[test]
    fn each_view_mode_has_its_own_schema_fingerprint() {
        let factory = GeoParquetFormatFactory::new(GeoParquetOptions::default());
        let mut fingerprints = Vec::new();
        for force in [None, Some(true), Some(false)] {
            let format = GeoParquetFormat::new(GeoParquetOptions {
                force_view_types: force,
                ..Default::default()
            });
            fingerprints.push(factory.schema_options_fingerprint(&format).unwrap());
        }
        assert_ne!(fingerprints[0], fingerprints[1]);
        assert_ne!(fingerprints[0], fingerprints[2]);
        assert_ne!(fingerprints[1], fingerprints[2]);
    }

    #[test]
    fn the_enable_page_index_option_reads_a_flag() {
        let mut options = GeoParquetOptions::default();
        assert!(!options.enable_page_index(), "off when not set");
        options
            .apply_format_options(&HashMap::from([(
                "format.enable_page_index".to_string(),
                "True".to_string(),
            )]))
            .unwrap();
        assert!(options.enable_page_index());

        let error = options
            .apply_format_options(&HashMap::from([(
                "enable_page_index".to_string(),
                "1".to_string(),
            )]))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("enable_page_index must be true or false"),
            "{error}"
        );
    }

    #[test]
    fn the_read_ahead_options_read_a_flag() {
        let mut options = GeoParquetOptions::default();
        assert_eq!(options.read_ahead(), None, "off when not set");
        options
            .apply_format_options(&HashMap::from([(
                "format.row_group_read_ahead".to_string(),
                "true".to_string(),
            )]))
            .unwrap();
        assert_eq!(options.read_ahead(), Some(PrefetchOptions::REMOTE));
        options
            .apply_format_options(&HashMap::from([(
                "lead_column_read_ahead".to_string(),
                "FALSE".to_string(),
            )]))
            .unwrap();
        assert_eq!(
            options.read_ahead(),
            Some(PrefetchOptions::REMOTE.with_lead_columns(false))
        );

        for key in ["row_group_read_ahead", "lead_column_read_ahead"] {
            let error = options
                .apply_format_options(&HashMap::from([(key.to_string(), "yes".to_string())]))
                .unwrap_err()
                .to_string();
            assert!(
                error.contains(&format!("{key} must be true or false")),
                "{error}"
            );
        }
    }

    #[test]
    fn a_copy_option_wins_over_the_factory_option() {
        let factory = GeoParquetFormatFactory::new(GeoParquetOptions {
            longitude_column: Some("a".to_string()),
            latitude_column: Some("b".to_string()),
            geometry_column: None,
            geometry_encoding: None,
            force_view_types: None,
            pushdown_filters: None,
            enable_page_index: None,
            row_group_read_ahead: None,
            lead_column_read_ahead: None,
        });
        let ctx = datafusion::prelude::SessionContext::new();
        let format = factory
            .create(
                &ctx.state(),
                &HashMap::from([("format.latitude_column".to_string(), "c".to_string())]),
            )
            .unwrap();
        let format = format.downcast_ref::<GeoParquetFormat>().unwrap();
        assert_eq!(format.options.longitude_column.as_deref(), Some("a"));
        assert_eq!(format.options.latitude_column.as_deref(), Some("c"));
    }

    #[tokio::test]
    async fn create_writer_physical_plan_errors_when_no_coordinates_found() {
        use datafusion::physical_plan::empty::EmptyExec;

        let ctx = datafusion::prelude::SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("temperature", DataType::Float64, true),
        ]));
        let input = Arc::new(EmptyExec::new(schema.clone()));

        let format = GeoParquetFormat::new(GeoParquetOptions::default());
        let conf = writer_sink_config(schema);
        let err = format
            .create_writer_physical_plan(input, &ctx.state(), conf, None)
            .await
            .expect_err("a schema without coordinates cannot be written as GeoParquet");
        assert!(
            err.to_string().contains("no longitude column"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn create_writer_physical_plan_errors_on_unknown_explicit_column() {
        use datafusion::physical_plan::empty::EmptyExec;

        let ctx = datafusion::prelude::SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("lon", DataType::Float64, true),
            Field::new("lat", DataType::Float64, true),
        ]));
        let input = Arc::new(EmptyExec::new(schema.clone()));

        // An explicitly configured column that does not exist must be reported
        // rather than silently falling back to the name heuristics.
        let format = GeoParquetFormat::new(GeoParquetOptions {
            longitude_column: Some("does_not_exist".to_string()),
            ..Default::default()
        });
        let conf = writer_sink_config(schema);
        let err = format
            .create_writer_physical_plan(input, &ctx.state(), conf, None)
            .await
            .expect_err("unknown explicit longitude column should error");
        assert!(
            err.to_string()
                .contains("'longitude_column' names 'does_not_exist'"),
            "unexpected error: {err}"
        );
    }

    fn writer_sink_config(schema: SchemaRef) -> FileSinkConfig {
        FileSinkConfig {
            original_url: String::new(),
            object_store_url: datafusion::execution::object_store::ObjectStoreUrl::local_filesystem(
            ),
            file_group: datafusion::datasource::physical_plan::FileGroup::default(),
            table_paths: vec![],
            output_schema: schema,
            table_partition_cols: vec![],
            insert_op: datafusion::logical_expr::dml::InsertOp::Append,
            keep_partition_by_columns: false,
            file_extension: GEOPARQUET_EXTENSION.to_string(),
            file_output_mode: datafusion::datasource::physical_plan::FileOutputMode::SingleFile,
        }
    }

    fn object_meta(path: &str) -> ObjectMeta {
        ObjectMeta {
            location: Path::from(path),
            last_modified: Default::default(),
            size: 0,
            e_tag: None,
            version: None,
        }
    }
}

pub mod table_function;
pub use table_function::ReadGeoParquetFunc;
