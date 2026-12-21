use std::sync::Arc;

use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit};
use beacon_datafusion_ext::format_ext::DatasetMetadata;
use datafusion::{
    catalog::Session,
    common::{Column, DFSchema, GetExt, Statistics},
    datasource::{
        file_format::{FileFormat, FileFormatFactory, file_compression_type::FileCompressionType},
        physical_plan::{FileScanConfig, FileSinkConfig, FileSource},
    },
    physical_expr::LexRequirement,
    physical_plan::{ExecutionPlan, PhysicalExpr, projection::ProjectionExec},
    prelude::{Expr, cast},
};
use object_store::{ObjectMeta, ObjectStore};

use futures::{StreamExt, TryStreamExt, stream};

use beacon_common::file_descriptors::file_open_parallelism;
use beacon_datafusion_ext::format_ext::{FileFormatFactoryExt, SchemaOptions};
use beacon_datafusion_ext::prefetch::{PrefetchOptions, parquet_scan_with_read_ahead};
use beacon_type_widening::{label_by_object, session_widening};

#[derive(Debug)]
pub struct ParquetFormatFactory;

impl GetExt for ParquetFormatFactory {
    fn get_ext(&self) -> String {
        "parquet".to_string()
    }
}

impl FileFormatFactory for ParquetFormatFactory {
    fn create(
        &self,
        _state: &dyn Session,
        format_options: &std::collections::HashMap<String, String>,
    ) -> datafusion::error::Result<Arc<dyn FileFormat>> {
        let view_types = match bool_option(format_options, "force_view_types")? {
            None => ViewTypes::LargeStrings,
            Some(true) => ViewTypes::All,
            Some(false) => ViewTypes::Off,
        };
        let pushdown = bool_option(format_options, "pushdown_filters")?.unwrap_or(true);
        let read_ahead = bool_option(format_options, "row_group_read_ahead")?.unwrap_or(false);
        let lead_columns = bool_option(format_options, "lead_column_read_ahead")?.unwrap_or(true);
        Ok(Arc::new(
            ParquetFormat::new()
                .with_view_types(view_types)
                .with_filter_pushdown(pushdown)
                .with_read_ahead(read_ahead, lead_columns),
        ))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        Arc::new(ParquetFormat::new())
    }
}

impl FileFormatFactoryExt for ParquetFormatFactory {
    /// Parquet keys the schema cache on its name and its view types.
    ///
    /// A Parquet file carries its schema in its footer, and
    /// [`ParquetFormat::new`] pins metadata skipping and pruning. The view
    /// types are the only part that varies per table.
    fn schema_options_fingerprint(&self, format: &dyn FileFormat) -> Option<u64> {
        let format = format.downcast_ref::<ParquetFormat>()?;
        Some(
            SchemaOptions::new("parquet")
                .str(format.view_types.key())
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
                    .map(|ext| ext == "parquet")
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

/// `Some(true)` or `Some(false)` for the table option `key`, or `None` when the table does not set it.
///
/// DataFusion prefixes bare OPTIONS keys with `format.`, so this looks up both
/// spellings. A value other than `true` or `false` is an error.
fn bool_option(
    options: &std::collections::HashMap<String, String>,
    key: &str,
) -> datafusion::error::Result<Option<bool>> {
    let value = match options.get(key) {
        Some(value) => value,
        None => match options.get(&format!("format.{key}")) {
            Some(value) => value,
            None => return Ok(None),
        },
    };
    match value.to_ascii_lowercase().as_str() {
        "true" => Ok(Some(true)),
        "false" => Ok(Some(false)),
        other => Err(datafusion::error::DataFusionError::Configuration(format!(
            "{key} must be true or false, not '{other}'"
        ))),
    }
}

/// The string and binary columns of a file that read as view types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ViewTypes {
    /// `LargeUtf8` reads as `Utf8View`. Every other column keeps its type.
    #[default]
    LargeStrings,
    /// Each string column reads as `Utf8View` and each binary column as `BinaryView`.
    All,
    /// Each column keeps its file type.
    Off,
}

impl ViewTypes {
    /// The name of this choice in the schema cache key.
    fn key(self) -> &'static str {
        match self {
            ViewTypes::LargeStrings => "large_strings",
            ViewTypes::All => "all",
            ViewTypes::Off => "off",
        }
    }
}

#[derive(Debug)]
pub struct ParquetFormat {
    inner: datafusion::datasource::file_format::parquet::ParquetFormat,
    view_types: ViewTypes,
    /// The read-ahead of each scan partition, or `None` for no read-ahead.
    read_ahead: Option<PrefetchOptions>,
}

impl ParquetFormat {
    pub fn new() -> Self {
        Self {
            inner: datafusion::datasource::file_format::parquet::ParquetFormat::default()
                .with_enable_pruning(true)
                .with_skip_metadata(true)
                .with_force_view_types(false),
            view_types: ViewTypes::default(),
            read_ahead: None,
        }
        .with_filter_pushdown(true)
    }

    /// Fetch the next row groups while the current one decodes.
    ///
    /// Each partition then has up to 8 row groups and 64 MiB in flight. This
    /// helps a remote store, where each request waits one round trip. With
    /// `lead_columns`, the output columns after a row filter are read ahead
    /// only while the filter keeps rows in at least half of the row groups.
    pub fn with_read_ahead(mut self, read_ahead: bool, lead_columns: bool) -> Self {
        self.read_ahead = if read_ahead {
            Some(PrefetchOptions::REMOTE.with_lead_columns(lead_columns))
        } else {
            None
        };
        self
    }

    /// Read the columns that `view_types` selects as view types.
    ///
    /// Views make a scan or a filter on strings faster, because the reader does
    /// not copy each string. On ClickBench with DataFusion 53, a group by on a
    /// `Utf8View` column with many values was up to 50 times slower than on
    /// `Utf8`. So the default keeps `Utf8` and changes only `LargeUtf8`.
    pub fn with_view_types(mut self, view_types: ViewTypes) -> Self {
        self.inner = self
            .inner
            .with_force_view_types(view_types == ViewTypes::All);
        self.view_types = view_types;
        self
    }

    /// Evaluate the scan's filters while the file decodes, or after it.
    ///
    /// With pushdown, the reader decodes the filter columns first and decodes
    /// the other columns only for the rows that pass. It also orders the filters
    /// by the cost of their columns. On 59M ocean rows this was 1.1 to 2.9 times
    /// faster for selective filters, and down to 0.78 times for filters that
    /// keep most rows. Session setting `datafusion.execution.parquet.pushdown_filters`
    /// cannot turn it off, because DataFusion pushes down when either is on.
    pub fn with_filter_pushdown(mut self, pushdown: bool) -> Self {
        let mut options = self.inner.options().clone();
        options.global.pushdown_filters = pushdown;
        options.global.reorder_filters = pushdown;
        self.inner = self.inner.with_options(options);
        self
    }
}

impl Default for ParquetFormat {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl FileFormat for ParquetFormat {
    /// Returns whether this instance uses compression if applicable
    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    fn get_ext(&self) -> String {
        self.inner.get_ext()
    }

    fn get_ext_with_compression(
        &self,
        file_compression_type: &FileCompressionType,
    ) -> datafusion::error::Result<String> {
        self.inner.get_ext_with_compression(file_compression_type)
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> datafusion::error::Result<SchemaRef> {
        let schemas = stream::iter(objects.iter().cloned())
            .map(|object| {
                let store = Arc::clone(store);
                async move { self.inner.infer_schema(state, &store, &[object]).await }
            })
            .buffered(file_open_parallelism())
            .try_collect::<Vec<_>>()
            .await?;
        let schemas = if self.view_types == ViewTypes::LargeStrings {
            let mut narrowed = Vec::with_capacity(schemas.len());
            for schema in &schemas {
                narrowed.push(large_strings_as_views(schema));
            }
            narrowed
        } else {
            schemas
        };

        // The rule of the session decides the result for a column that two
        // files describe differently. Each schema names its file, so a refused
        // column names both files.
        session_widening(state)
            .merge_schemas(&label_by_object(objects, &schemas))
            .map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "Failed to infer schema: {}",
                    e
                ))
            })
    }

    async fn infer_stats(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::error::Result<Statistics> {
        self.inner
            .infer_stats(state, store, table_schema, object)
            .await
    }

    /// Take a list of files and convert it to the appropriate executor
    /// according to this file format.
    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let Some(options) = self.read_ahead else {
            return self.inner.create_physical_plan(state, conf).await;
        };
        let store = state.runtime_env().object_store(&conf.object_store_url)?;
        let plan = self.inner.create_physical_plan(state, conf).await?;
        Ok(parquet_scan_with_read_ahead(plan, store, options))
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        state: &dyn Session,
        mut conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // ensure all Timestamp(Second) columns are cast to Timestamp(Millisecond)
        let adjusted_input = cast_ts_seconds_to_ms(input, state)?;
        let output_schema = adjusted_input.schema();
        conf.output_schema = output_schema;

        self.inner
            .create_writer_physical_plan(adjusted_input, state, conf, order_requirements)
            .await
    }

    fn file_source(
        &self,
        table_schema: datafusion::datasource::table_schema::TableSchema,
    ) -> Arc<dyn FileSource> {
        self.inner.file_source(table_schema)
    }
}

/// `schema` with each top-level `LargeUtf8` column as `Utf8View`.
///
/// pandas writes its strings as `large_string`, and the Arrow schema in the
/// file keeps that type. Copying each string into a `LargeUtf8` array is the
/// slow part of a scan that groups on such a column. For a `Utf8View` table
/// column, DataFusion decodes the file column straight into views, with no
/// copy and no cast. A `Utf8` column keeps its type: see
/// `infer_schema_keeps_utf8_instead_of_utf8_view`.
fn large_strings_as_views(schema: &SchemaRef) -> SchemaRef {
    let mut changed = false;
    let mut fields = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if field.data_type() == &DataType::LargeUtf8 {
            changed = true;
            fields.push(Arc::new(
                field.as_ref().clone().with_data_type(DataType::Utf8View),
            ));
        } else {
            fields.push(Arc::clone(field));
        }
    }
    if !changed {
        return Arc::clone(schema);
    }
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn cast_ts_seconds_to_ms(
    input: Arc<dyn ExecutionPlan>,
    session: &dyn Session,
) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let df_schema: DFSchema = DFSchema::try_from(schema.clone())?;

    // Build a projection: cast SECOND -> MILLISECOND; keep everything else as-is
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .map(|f| {
            let name = f.name().to_string();
            let expr: Arc<dyn PhysicalExpr> = match f.data_type() {
                DataType::Timestamp(TimeUnit::Second, tz) => {
                    // keep timezone if present
                    let target = DataType::Timestamp(TimeUnit::Millisecond, tz.clone());
                    let expr = cast(Expr::Column(Column::new_unqualified(&name)), target);
                    session.create_physical_expr(expr, &df_schema)?
                }
                _ => session.create_physical_expr(
                    Expr::Column(Column::new_unqualified(&name)),
                    &df_schema,
                )?,
            };
            Ok((expr, name))
        })
        .collect::<datafusion::error::Result<Vec<_>>>()?;

    // Wrap the input with the projection so downstream sees the casted schema
    let projected = Arc::new(ProjectionExec::try_new(exprs, input)?);
    Ok(projected)
}

pub mod table_function;
pub use table_function::ReadParquetFunc;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
    use arrow::datatypes::{Field, Schema};
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::prelude::SessionContext;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};

    /// Writes a single-column parquet file into an in-memory store.
    async fn put_parquet(
        store: &Arc<InMemory>,
        path: &Path,
        field: Field,
        column: ArrayRef,
    ) -> ObjectMeta {
        let schema = Arc::new(Schema::new(vec![field]));
        let batch = RecordBatch::try_new(schema.clone(), vec![column]).expect("valid batch");
        let mut buf: Vec<u8> = Vec::new();
        {
            let mut writer =
                datafusion::parquet::arrow::ArrowWriter::try_new(&mut buf, schema, None)
                    .expect("parquet writer");
            writer.write(&batch).expect("write batch");
            writer.close().expect("close parquet file");
        }
        store
            .put(path, PutPayload::from(buf))
            .await
            .expect("should write parquet fixture");
        store.head(path).await.expect("should stat parquet fixture")
    }

    /// Materializes empty objects so extension-only logic can be exercised.
    async fn metas(locations: &[&str]) -> Vec<ObjectMeta> {
        let store = Arc::new(InMemory::new());
        let mut out = Vec::new();
        for loc in locations {
            let path = Path::from(*loc);
            store
                .put(&path, PutPayload::from(Vec::new()))
                .await
                .expect("put");
            out.push(store.head(&path).await.expect("head"));
        }
        out
    }

    /// Parquet has a single spelling, so the alias list must collapse to the
    /// canonical extension used by the session registry.
    #[test]
    fn factory_extension_identity_is_parquet() {
        let factory = ParquetFormatFactory;
        assert_eq!(factory.get_ext(), "parquet");
        assert_eq!(factory.file_format_name(), "parquet");
        assert_eq!(factory.file_extensions(), vec!["parquet"]);
    }

    /// Only `.parquet` objects may be surfaced as parquet datasets; look-alikes
    /// such as `.parq` or extension-less files must be skipped.
    #[tokio::test]
    async fn discover_datasets_selects_only_parquet_objects() {
        let objects = metas(&["p/a.parquet", "p/b.parq", "p/c.csv", "p/plain"]).await;
        let datasets = ParquetFormatFactory.discover_datasets(&objects).unwrap();
        let paths: Vec<&str> = datasets.iter().map(|d| d.file_path.as_str()).collect();
        assert_eq!(paths, vec!["p/a.parquet"]);
        assert_eq!(datasets[0].format, "parquet");
    }

    /// The rule of the session merges the schemas of several files. It unions the
    /// columns, and it widens a numeric column that two files give two widths. The
    /// answer may not depend on the disk answer order. See issue #377.
    #[tokio::test]
    async fn infer_schema_merges_across_multiple_files() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let a = put_parquet(
            &store,
            &Path::from("ints.parquet"),
            Field::new("value", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        )
        .await;
        let b = put_parquet(
            &store,
            &Path::from("floats.parquet"),
            Field::new("value", DataType::Float64, true),
            Arc::new(Float64Array::from(vec![1.5])),
        )
        .await;

        let ctx = SessionContext::new();
        for pair in [[a.clone(), b.clone()], [b, a]] {
            let schema = ParquetFormat::default()
                .infer_schema(&ctx.state(), &object_store, &pair)
                .await
                .expect("two numeric widths merge");
            assert_eq!(
                schema.field_with_name("value").unwrap().data_type(),
                &DataType::Float64,
                "an Int64 column beside a Float64 one needs a Float64"
            );
        }

        // Files that agree union into one schema.
        let c = put_parquet(
            &store,
            &Path::from("more_ints.parquet"),
            Field::new("other", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![4])),
        )
        .await;
        let ints = put_parquet(
            &store,
            &Path::from("ints2.parquet"),
            Field::new("value", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![5])),
        )
        .await;
        let schema = ParquetFormat::default()
            .infer_schema(&ctx.state(), &object_store, &[ints, c])
            .await
            .expect("agreeing files merge");
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["value", "other"]);
    }

    /// `force_view_types(false)` is deliberate: string columns must come back as
    /// `Utf8`, not `Utf8View`.
    ///
    /// Measured on ClickBench (100M rows) with DataFusion 53: emitting `Utf8View`
    /// made every grouped string aggregation dramatically slower - Q17 1.0s ->
    /// 50.1s, Q16 1.0s -> 35.3s, Q13 0.8s -> 17.5s, Q18 4.2s -> 90.6s. The view
    /// layout costs 16 bytes per value against 4 for an offset, and DataFusion's
    /// group-by hashes it far less efficiently at this cardinality.
    #[tokio::test]
    async fn infer_schema_keeps_utf8_instead_of_utf8_view() {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let obj = put_parquet(
            &store,
            &Path::from("strings.parquet"),
            Field::new("name", DataType::Utf8, true),
            Arc::new(arrow::array::StringArray::from(vec!["a", "b"])),
        )
        .await;

        let ctx = SessionContext::new();
        let schema = ParquetFormat::default()
            .infer_schema(&ctx.state(), &object_store, &[obj])
            .await
            .expect("parquet file should be inferable");
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8);
    }

    /// A `large_string` column, as pandas writes it, reads as `Utf8View`, and a
    /// scan returns its values as views.
    #[tokio::test]
    async fn large_strings_read_as_views() {
        use arrow::array::{Array, AsArray};
        use datafusion::datasource::listing::{
            ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
        };

        let store = Arc::new(InMemory::new());
        put_parquet(
            &store,
            &Path::from("large.parquet"),
            Field::new("name", DataType::LargeUtf8, true),
            Arc::new(arrow::array::LargeStringArray::from(vec![
                Some("a"),
                None,
                Some("bb"),
            ])),
        )
        .await;

        let ctx = SessionContext::new();
        let url = datafusion::execution::object_store::ObjectStoreUrl::parse("memory://").unwrap();
        ctx.register_object_store(url.as_ref(), store);
        let options =
            ListingOptions::new(Arc::new(ParquetFormat::default())).with_file_extension(".parquet");
        let table_url = ListingTableUrl::parse("memory:///").unwrap();
        let schema = options
            .infer_schema(&ctx.state(), &table_url)
            .await
            .unwrap();
        assert_eq!(schema.field(0).data_type(), &DataType::Utf8View);

        let config = ListingTableConfig::new(table_url)
            .with_listing_options(options)
            .with_schema(schema);
        ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
            .unwrap();
        let batches = ctx
            .sql("SELECT name FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut values = Vec::new();
        for batch in &batches {
            assert_eq!(batch.column(0).data_type(), &DataType::Utf8View);
            let names = batch.column(0).as_string_view();
            for row in 0..names.len() {
                if names.is_valid(row) {
                    values.push(Some(names.value(row).to_string()));
                } else {
                    values.push(None);
                }
            }
        }
        assert_eq!(
            values,
            vec![Some("a".to_string()), None, Some("bb".to_string())]
        );
    }

    /// The types of a `Utf8`, a `LargeUtf8` and a `Binary` file column under the table `options`.
    async fn inferred_types(options: &[(&str, &str)]) -> Vec<DataType> {
        let store = Arc::new(InMemory::new());
        let object_store: Arc<dyn ObjectStore> = store.clone();
        let objects = [
            put_parquet(
                &store,
                &Path::from("utf8.parquet"),
                Field::new("v", DataType::Utf8, true),
                Arc::new(arrow::array::StringArray::from(vec!["a"])),
            )
            .await,
            put_parquet(
                &store,
                &Path::from("large.parquet"),
                Field::new("v", DataType::LargeUtf8, true),
                Arc::new(arrow::array::LargeStringArray::from(vec!["a"])),
            )
            .await,
            put_parquet(
                &store,
                &Path::from("binary.parquet"),
                Field::new("v", DataType::Binary, true),
                Arc::new(arrow::array::BinaryArray::from(vec![b"a".as_slice()])),
            )
            .await,
        ];

        let ctx = SessionContext::new();
        let mut format_options = std::collections::HashMap::new();
        for (key, value) in options {
            format_options.insert(key.to_string(), value.to_string());
        }
        let format = ParquetFormatFactory
            .create(&ctx.state(), &format_options)
            .unwrap();
        let mut types = Vec::new();
        for object in objects {
            let schema = format
                .infer_schema(&ctx.state(), &object_store, &[object])
                .await
                .unwrap();
            types.push(schema.field(0).data_type().clone());
        }
        types
    }

    #[tokio::test]
    async fn the_view_option_picks_the_view_columns() {
        use DataType::*;
        assert_eq!(inferred_types(&[]).await, [Utf8, Utf8View, Binary]);
        for key in ["force_view_types", "format.force_view_types"] {
            assert_eq!(
                inferred_types(&[(key, "true")]).await,
                [Utf8View, Utf8View, BinaryView],
                "{key}"
            );
            assert_eq!(
                inferred_types(&[(key, "false")]).await,
                [Utf8, LargeUtf8, Binary],
                "{key}"
            );
        }
    }

    #[tokio::test]
    async fn an_invalid_view_option_is_an_error() {
        let ctx = SessionContext::new();
        let mut options = std::collections::HashMap::new();
        options.insert("force_view_types".to_string(), "maybe".to_string());
        let error = ParquetFormatFactory
            .create(&ctx.state(), &options)
            .unwrap_err();
        assert!(error.to_string().contains("force_view_types"), "{error}");
    }

    /// Each view choice gives a different schema, so each gets its own cache key.
    #[test]
    fn view_choices_give_different_fingerprints() {
        let mut fingerprints = Vec::new();
        for view_types in [ViewTypes::LargeStrings, ViewTypes::All, ViewTypes::Off] {
            let format = ParquetFormat::new().with_view_types(view_types);
            fingerprints.push(ParquetFormatFactory.schema_options_fingerprint(&format));
        }
        assert_ne!(fingerprints[0], fingerprints[1]);
        assert_ne!(fingerprints[0], fingerprints[2]);
        assert_ne!(fingerprints[1], fingerprints[2]);
    }

    /// The plan and the result of `SELECT v FROM t WHERE v > 2` over a format from `options`.
    async fn filtered_scan(options: &[(&str, &str)]) -> (String, Vec<i64>) {
        use arrow::array::AsArray;
        use arrow::datatypes::Int64Type;
        use datafusion::datasource::listing::{
            ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
        };

        let store = Arc::new(InMemory::new());
        put_parquet(
            &store,
            &Path::from("values.parquet"),
            Field::new("v", DataType::Int64, false),
            Arc::new(arrow::array::Int64Array::from(vec![1, 2, 3, 4])),
        )
        .await;

        let ctx = SessionContext::new();
        let url = datafusion::execution::object_store::ObjectStoreUrl::parse("memory://").unwrap();
        ctx.register_object_store(url.as_ref(), store);
        let mut format_options = std::collections::HashMap::new();
        for (key, value) in options {
            format_options.insert(key.to_string(), value.to_string());
        }
        let format = ParquetFormatFactory
            .create(&ctx.state(), &format_options)
            .unwrap();
        let listing = ListingOptions::new(format).with_file_extension(".parquet");
        let table_url = ListingTableUrl::parse("memory:///").unwrap();
        let schema = listing
            .infer_schema(&ctx.state(), &table_url)
            .await
            .unwrap();
        let config = ListingTableConfig::new(table_url)
            .with_listing_options(listing)
            .with_schema(schema);
        ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
            .unwrap();

        let frame = ctx.sql("SELECT v FROM t WHERE v > 2").await.unwrap();
        let plan = frame.clone().create_physical_plan().await.unwrap();
        let plan = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(true)
            .to_string();
        let mut values = Vec::new();
        for batch in frame.collect().await.unwrap() {
            for value in batch.column(0).as_primitive::<Int64Type>().values() {
                values.push(*value);
            }
        }
        (plan, values)
    }

    /// The scan evaluates the filter, so the plan holds no separate filter step.
    #[tokio::test]
    async fn filters_are_pushed_into_the_scan_by_default() {
        let (plan, values) = filtered_scan(&[]).await;
        assert!(!plan.contains("FilterExec"), "{plan}");
        assert_eq!(values, vec![3, 4]);
    }

    #[tokio::test]
    async fn a_table_option_turns_filter_pushdown_off() {
        for key in ["pushdown_filters", "format.pushdown_filters"] {
            let (plan, values) = filtered_scan(&[(key, "false")]).await;
            assert!(plan.contains("FilterExec"), "{key}: {plan}");
            assert_eq!(values, vec![3, 4]);
        }
    }

    #[tokio::test]
    async fn an_invalid_pushdown_option_is_an_error() {
        let ctx = SessionContext::new();
        let mut options = std::collections::HashMap::new();
        options.insert("pushdown_filters".to_string(), "maybe".to_string());
        let error = ParquetFormatFactory
            .create(&ctx.state(), &options)
            .unwrap_err();
        assert!(error.to_string().contains("pushdown_filters"), "{error}");
    }

    /// The reader factory of the first Parquet scan in `plan`, as debug text.
    fn reader_factory_of(plan: &Arc<dyn ExecutionPlan>) -> Option<String> {
        use datafusion::datasource::physical_plan::ParquetSource;
        use datafusion::datasource::source::DataSourceExec;

        let mut stack = vec![Arc::clone(plan)];
        while let Some(node) = stack.pop() {
            if let Some(exec) = node.downcast_ref::<DataSourceExec>()
                && let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>()
                && let Some(source) = config.file_source().downcast_ref::<ParquetSource>()
            {
                return Some(format!("{:?}", source.parquet_file_reader_factory()));
            }
            for child in node.children() {
                stack.push(Arc::clone(child));
            }
        }
        None
    }

    /// The reader factory and the result of a filtered scan of a file with 10
    /// row groups, over a format from `options`.
    async fn read_ahead_scan(options: &[(&str, &str)]) -> (String, Vec<i64>) {
        use arrow::array::AsArray;
        use arrow::datatypes::Int64Type;
        use datafusion::datasource::listing::{
            ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
        };
        use datafusion::parquet::file::properties::WriterProperties;

        let schema = Arc::new(Schema::new(vec![
            Field::new("v", DataType::Int64, false),
            Field::new("w", DataType::Int64, false),
        ]));
        let mut v = Vec::new();
        let mut w = Vec::new();
        for i in 0..1000 {
            v.push(i);
            w.push(i * 2);
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(v)), Arc::new(Int64Array::from(w))],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .build();
        let mut buffer = Vec::new();
        let mut writer =
            datafusion::parquet::arrow::ArrowWriter::try_new(&mut buffer, schema, Some(properties))
                .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let store = Arc::new(InMemory::new());
        store
            .put(&Path::from("groups.parquet"), PutPayload::from(buffer))
            .await
            .unwrap();

        let ctx = SessionContext::new();
        let url = datafusion::execution::object_store::ObjectStoreUrl::parse("memory://").unwrap();
        ctx.register_object_store(url.as_ref(), store);
        let mut format_options = std::collections::HashMap::new();
        for (key, value) in options {
            format_options.insert(key.to_string(), value.to_string());
        }
        let format = ParquetFormatFactory
            .create(&ctx.state(), &format_options)
            .unwrap();
        let listing = ListingOptions::new(format).with_file_extension(".parquet");
        let table_url = ListingTableUrl::parse("memory:///").unwrap();
        let schema = listing
            .infer_schema(&ctx.state(), &table_url)
            .await
            .unwrap();
        let config = ListingTableConfig::new(table_url)
            .with_listing_options(listing)
            .with_schema(schema);
        ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
            .unwrap();

        let frame = ctx
            .sql("SELECT w FROM t WHERE v % 7 = 0 ORDER BY w")
            .await
            .unwrap();
        let plan = frame.clone().create_physical_plan().await.unwrap();
        let factory = reader_factory_of(&plan).expect("a Parquet scan");
        let mut values = Vec::new();
        for batch in frame.collect().await.unwrap() {
            for value in batch.column(0).as_primitive::<Int64Type>().values() {
                values.push(*value);
            }
        }
        (factory, values)
    }

    #[tokio::test]
    async fn row_group_read_ahead_is_off_by_default() {
        let (factory, _) = read_ahead_scan(&[]).await;
        assert!(!factory.contains("PrefetchReaderFactory"), "{factory}");
    }

    #[tokio::test]
    async fn a_table_option_turns_row_group_read_ahead_on() {
        for key in ["row_group_read_ahead", "format.row_group_read_ahead"] {
            let (factory, _) = read_ahead_scan(&[(key, "true")]).await;
            assert!(
                factory.contains("PrefetchReaderFactory"),
                "{key}: {factory}"
            );
            assert!(factory.contains("lead_columns: true"), "{key}: {factory}");
        }
        let (factory, _) = read_ahead_scan(&[
            ("row_group_read_ahead", "true"),
            ("lead_column_read_ahead", "false"),
        ])
        .await;
        assert!(factory.contains("lead_columns: false"), "{factory}");
    }

    #[tokio::test]
    async fn row_group_read_ahead_returns_the_same_rows() {
        let (_, off) = read_ahead_scan(&[("row_group_read_ahead", "false")]).await;
        let (_, on) = read_ahead_scan(&[("row_group_read_ahead", "true")]).await;
        let (_, all_columns) = read_ahead_scan(&[
            ("row_group_read_ahead", "true"),
            ("lead_column_read_ahead", "false"),
        ])
        .await;
        assert_eq!(off.len(), 143);
        assert_eq!(on, off);
        assert_eq!(all_columns, off);
    }

    #[tokio::test]
    async fn an_invalid_read_ahead_option_is_an_error() {
        let ctx = SessionContext::new();
        for key in ["row_group_read_ahead", "lead_column_read_ahead"] {
            let mut options = std::collections::HashMap::new();
            options.insert(key.to_string(), "sometimes".to_string());
            let error = ParquetFormatFactory
                .create(&ctx.state(), &options)
                .unwrap_err();
            assert!(error.to_string().contains(key), "{error}");
        }
    }

    /// Parquet is internally compressed, so the format reports no container-level
    /// compression and the written extension never gains a suffix.
    #[test]
    fn extension_ignores_container_compression() {
        let format = ParquetFormat::default();
        assert_eq!(format.get_ext(), "parquet");
        assert_eq!(format.compression_type(), None);
        assert_eq!(
            format
                .get_ext_with_compression(&FileCompressionType::UNCOMPRESSED)
                .unwrap(),
            "parquet"
        );
    }

    /// Parquet cannot represent second-granularity timestamps, so the writer path
    /// rewrites them to milliseconds. Everything else, including column order,
    /// names and the timezone of the rewritten column, must be preserved.
    #[test]
    fn cast_ts_seconds_to_ms_rewrites_only_second_timestamps() {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new(
                "naive_ts",
                DataType::Timestamp(TimeUnit::Second, None),
                true,
            ),
            Field::new(
                "utc_ts",
                DataType::Timestamp(TimeUnit::Second, Some("UTC".into())),
                true,
            ),
            Field::new(
                "micro_ts",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                true,
            ),
        ]));

        let input = Arc::new(EmptyExec::new(schema.clone()));
        let projected = cast_ts_seconds_to_ms(input, &state).expect("projection should build");
        let out = projected.schema();

        let names: Vec<&str> = out.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, vec!["id", "naive_ts", "utc_ts", "micro_ts"]);
        assert_eq!(out.field(0).data_type(), &DataType::Int64);
        assert_eq!(
            out.field(1).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, None)
        );
        assert_eq!(
            out.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            "timezone must survive the second -> millisecond rewrite"
        );
        assert_eq!(
            out.field(3).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None),
            "non-second timestamps must be left alone"
        );
    }

    /// A schema with no second-granularity timestamps must survive the rewrite
    /// unchanged, so the extra projection is a no-op for the common case.
    #[test]
    fn cast_ts_seconds_to_ms_is_a_noop_without_second_timestamps() {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
        ]));
        let projected =
            cast_ts_seconds_to_ms(Arc::new(EmptyExec::new(schema.clone())), &ctx.state())
                .expect("projection should build");
        assert_eq!(projected.schema().fields(), schema.fields());
    }
}
