//! DataFusion integration for zarr stores.
//!
//! Mirrors the netcdf/tiff/atlas crates: a [`ZarrFormatFactory`] discovers
//! zarr stores, [`ZarrFormat`] infers the merged Arrow schema and plans
//! the scan, and [`zarr_source`] reads each leaf group through the ND scan of
//! `beacon-nd-scan`.

use std::{path::PathBuf, sync::Arc};

use arrow::datatypes::SchemaRef;
use beacon_datafusion_ext::format_ext::{
    DatasetMetadata, FileFormatFactoryExt, SchemaOptions, SchemaUnit, units_over_stores,
};
use beacon_datafusion_ext::format_options::format_option;
use beacon_type_widening::{LabeledSchema, session_widening};
use beacon_nd_scan::encoded_table_schema;
use datafusion::{
    catalog::Session,
    common::{GetExt, Statistics},
    datasource::{
        file_format::{FileFormat, FileFormatFactory, file_compression_type::FileCompressionType},
        listing::PartitionedFile,
        physical_plan::{
            FileGroup, FileScanConfig, FileScanConfigBuilder, FileSinkConfig, FileSource,
        },
        sink::DataSinkExec,
    },
    physical_expr::LexRequirement,
    physical_plan::ExecutionPlan,
};
use object_store::{ObjectMeta, ObjectStore};
use zarrs::group::Group;

use crate::{
    config::ZarrConfig,
    reader::schema_from_group_path,
    util::{
        NOMINAL_GROUP_SIZE, ZarrPath, ZarrStorage, is_zarr_v3_metadata, leaf_group_keys,
        top_level_zarr_meta_v3,
    },
    writer::ZarrWriteOptions,
};

pub mod opener;
pub mod sink;
pub mod statistics;

pub use opener::{ZarrOpener, zarr_source};
pub use sink::ZarrSink;

/// Parse a boolean value supplied through a `CREATE EXTERNAL TABLE` option.
fn parse_bool_option(key: &str, value: &str) -> datafusion::error::Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        other => Err(datafusion::error::DataFusionError::Execution(format!(
            "invalid boolean for Zarr option '{key}': '{other}'"
        ))),
    }
}

/// Extension the zarr format factory is registered under (`STORED AS ZARR`).
pub const ZARR_EXTENSION: &str = "zarr";

// ─── Factory ─────────────────────────────────────────────────────────────────

#[derive(Default, Clone)]
pub struct ZarrFormatFactory {
    pub config: ZarrConfig,
    /// Local directory of the scratch store that a write builds: the tmp store root.
    /// `None` makes the formats of this factory read-only.
    pub output_dir: Option<PathBuf>,
    /// How formats of this factory write a store.
    pub write_options: ZarrWriteOptions,
}

impl std::fmt::Debug for ZarrFormatFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZarrFormatFactory")
            .field("config", &self.config)
            .field("output_dir", &self.output_dir)
            .field("write_options", &self.write_options)
            .finish()
    }
}

impl ZarrFormatFactory {
    pub fn new(config: ZarrConfig) -> Self {
        Self {
            config,
            output_dir: None,
            write_options: ZarrWriteOptions::default(),
        }
    }

    /// The same factory, writing zarr output into `output_dir`.
    pub fn with_output_dir(mut self, output_dir: PathBuf) -> Self {
        self.output_dir = Some(output_dir);
        self
    }

    /// A format with the write side of this factory.
    fn writable(&self, format: ZarrFormat) -> ZarrFormat {
        format.with_output(self.output_dir.clone(), self.write_options.clone())
    }

    /// Whether this table wants file statistics computed at all.
    ///
    /// Only the file analyzer computes them, through
    /// [`FileFormatFactoryExt::create_for_analysis`]. This is the switch that
    /// turns even that off, per table or per runtime.
    fn statistics_wanted(
        &self,
        format_options: &std::collections::HashMap<String, String>,
    ) -> datafusion::error::Result<bool> {
        match format_option(format_options, "enable_statistics") {
            Some(value) => parse_bool_option("enable_statistics", value),
            None => Ok(self.config.enable_statistics),
        }
    }
}

impl GetExt for ZarrFormatFactory {
    fn get_ext(&self) -> String {
        ZARR_EXTENSION.to_string()
    }
}

impl FileFormatFactory for ZarrFormatFactory {
    fn create(
        &self,
        _state: &dyn Session,
        format_options: &std::collections::HashMap<String, String>,
    ) -> datafusion::error::Result<Arc<dyn FileFormat>> {
        // Per-table overrides from `CREATE EXTERNAL TABLE ... OPTIONS (...)`,
        // defaulting to the runtime config.
        let read_dimensions = format_option(format_options, "read_dimensions").map(|value| {
            value
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        });
        let skip_unbroadcastable = match format_option(format_options, "skip_unbroadcastable") {
            Some(value) => parse_bool_option("skip_unbroadcastable", value)?,
            None => false,
        };
        // Parsed here only so a bad value is an error at `CREATE EXTERNAL
        // TABLE` rather than at the first analysis pass. A query computes no
        // statistics whatever it says: see `create_for_analysis`.
        self.statistics_wanted(format_options)?;
        Ok(Arc::new(
            self.writable(
                ZarrFormat::new(read_dimensions)
                    .with_skip_unbroadcastable(skip_unbroadcastable)
                    .with_enable_statistics(false),
            ),
        ))
    }

    fn default(&self) -> Arc<dyn FileFormat> {
        // A query never computes statistics. See `create_for_analysis`.
        Arc::new(self.writable(ZarrFormat::default().with_enable_statistics(false)))
    }

}

impl FileFormatFactoryExt for ZarrFormatFactory {
    /// Zarr opts into the schema cache for a plain listed store, read whole.
    ///
    /// A store with `storage` set is an Icechunk one. Its schema comes from a
    /// repository rather than from the listed objects, so nothing in the listing
    /// says when that schema changed. It stays out of the cache.
    ///
    /// TODO(#367): cache a dimension-projected read as well. `read_dimensions`
    /// decides which arrays appear, so the same store has one schema per
    /// dimension set, and the key would have to carry the set in order. It is
    /// left out of this first pass to keep the key simple: a `read_zarr` that
    /// names dimensions derives its schema, exactly as it did before the cache
    /// existed. The default read is cached.
    fn schema_options_fingerprint(&self, format: &dyn FileFormat) -> Option<u64> {
        let format = format.downcast_ref::<ZarrFormat>()?;
        if format.has_storage() || format.read_dimensions.is_some() {
            return None;
        }
        Some(SchemaOptions::new("zarr").finish())
    }

    /// One schema per store, not per object.
    ///
    /// A Zarr store is a directory. Its schema comes from the group metadata at
    /// the root, and `infer_schema` reads exactly those markers and ignores
    /// every chunk beside them. So the entry is keyed on the marker, and it
    /// depends on the whole store: an array added under it changes the schema
    /// while leaving the marker where it was.
    fn schema_units(&self, objects: &[ObjectMeta]) -> Vec<SchemaUnit> {
        units_over_stores(objects, &crate::util::top_level_zarr_meta_v3(objects))
    }

    /// Every group and array has a `zarr.json`; the store root is the top-level one.
    fn holds(&self, object: &ObjectMeta) -> bool {
        is_zarr_v3_metadata(object)
    }

    /// One dataset per store, named by its top-level `zarr.json`.
    fn discover_datasets(
        &self,
        objects: &[ObjectMeta],
    ) -> datafusion::error::Result<Vec<DatasetMetadata>> {
        let markers: Vec<ObjectMeta> = objects
            .iter()
            .filter(|obj| is_zarr_v3_metadata(obj))
            .cloned()
            .collect();
        Ok(top_level_zarr_meta_v3(&markers)
            .into_iter()
            .map(|obj| DatasetMetadata::new(obj.location.to_string(), self.get_ext()))
            .collect())
    }

    fn file_format_name(&self) -> String {
        self.get_ext()
    }

    /// The same format, with statistics switched on.
    ///
    /// `infer_stats` opens the store and measures its coordinate arrays, so only
    /// the file analyzer asks for this. See
    /// [`FileFormatFactoryExt::create_for_analysis`].
    fn create_for_analysis(
        &self,
        state: &dyn Session,
        format_options: &std::collections::HashMap<String, String>,
        _url: &datafusion::datasource::listing::ListingTableUrl,
        _listing: &beacon_datafusion_ext::listing_factory::ListingFactory,
    ) -> datafusion::error::Result<Arc<dyn FileFormat>> {
        let wanted = self.statistics_wanted(format_options)?;
        let format = self.create(state, format_options)?;
        let zarr = format
            .downcast_ref::<ZarrFormat>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Execution(
                    "the Zarr factory did not produce a ZarrFormat".to_string(),
                )
            })?
            .clone();
        Ok(Arc::new(zarr.with_enable_statistics(wanted)))
    }
}

// ─── Format ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct ZarrFormat {
    /// Explicit dimensions requested via `read_zarr(paths, ['dims'])` or a
    /// `CREATE EXTERNAL TABLE ... OPTIONS (read_dimensions '...')`. When set,
    /// only variables whose dimensions are a subset of these are read; when
    /// `None`, a broadcast-compatible default is auto-selected.
    pub read_dimensions: Option<Vec<String>>,
    /// Skip a group that does not fit `read_dimensions`, with a warning,
    /// instead of failing the table.
    pub skip_unbroadcastable: bool,
    /// Storage to open groups over, replacing the session's object store.
    /// Set by the Icechunk reader; `None` for a listed zarr store.
    storage: Option<ZarrStorage>,
    /// Whether [`FileFormat::infer_stats`] measures the store's columns.
    /// Defaults to [`ZarrConfig::default`]'s value, so a format built without a
    /// runtime config — `read_zarr()` builds one — behaves the same as a table.
    enable_statistics: bool,
    /// Local directory of the scratch store that a write builds. `None` rejects writes.
    output_dir: Option<PathBuf>,
    /// How a write lays out the store.
    write_options: ZarrWriteOptions,
}

impl Default for ZarrFormat {
    fn default() -> Self {
        Self::new(None)
    }
}

impl ZarrFormat {
    /// Build a format that reads only the variables belonging to
    /// `read_dimensions` (or auto-selects a default when `None`).
    pub fn new(read_dimensions: Option<Vec<String>>) -> Self {
        Self {
            read_dimensions,
            skip_unbroadcastable: false,
            storage: None,
            enable_statistics: ZarrConfig::default().enable_statistics,
            output_dir: None,
            write_options: ZarrWriteOptions::default(),
        }
    }

    /// Returns a copy of this format that writes into `output_dir` with
    /// `options`. A `None` directory makes the format read-only.
    pub fn with_output(mut self, output_dir: Option<PathBuf>, options: ZarrWriteOptions) -> Self {
        self.output_dir = output_dir;
        self.write_options = options;
        self
    }

    /// The same format, skipping the groups that cannot broadcast when `skip`.
    pub fn with_skip_unbroadcastable(mut self, skip: bool) -> Self {
        self.skip_unbroadcastable = skip;
        self
    }

    /// Returns a copy of this format that opens groups over `storage` instead of
    /// the session's object store.
    pub fn with_storage(mut self, storage: ZarrStorage) -> Self {
        self.storage = Some(storage);
        self
    }

    /// Whether this format reads through a storage override rather than the
    /// session's object store. True for Icechunk, where the listing does not
    /// describe what the reader opens.
    pub fn has_storage(&self) -> bool {
        self.storage.is_some()
    }

    /// Returns a copy of this format that does or does not measure statistics.
    pub fn with_enable_statistics(mut self, enable_statistics: bool) -> Self {
        self.enable_statistics = enable_statistics;
        self
    }

    /// The storage to open groups over: the override when set, otherwise the
    /// session's object store.
    fn storage(&self, object_store: Arc<dyn ObjectStore>) -> ZarrStorage {
        self.storage
            .clone()
            .unwrap_or_else(|| ZarrStorage::from_object_store(object_store))
    }
}

/// Wrap a zarr file scan in the nd spine: `NdBroadcastExec` → `NdSourceExec` →
/// `DataSourceExec`.
///
/// The scan carries nd data as `beacon.nd`-encoded struct columns, so
/// `NdSourceExec` decodes it and `NdBroadcastExec` broadcasts it back to the
/// logical table schema above the scan.
pub use beacon_nd_execution::exec::nd_scan_plan;

#[async_trait::async_trait]
impl FileFormat for ZarrFormat {
    fn compression_type(&self) -> Option<FileCompressionType> {
        None
    }

    fn get_ext(&self) -> String {
        "zarr.json".to_string()
    }

    fn get_ext_with_compression(
        &self,
        _file_compression_type: &FileCompressionType,
    ) -> datafusion::error::Result<String> {
        Ok("zarr.json".to_string())
    }

    async fn infer_schema(
        &self,
        state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        objects: &[ObjectMeta],
    ) -> datafusion::error::Result<SchemaRef> {
        // The listing may include non-metadata objects — chunk data files such as
        // `<array>/c/0/0/0` — when the table is created without a `zarr.json`
        // extension filter (e.g. via `read_zarr`). Select the top-level group
        // metadata files and ignore the rest rather than erroring on the first
        // chunk we encounter.
        let verified_objects = top_level_zarr_meta_v3(objects);
        if verified_objects.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "No Zarr v3 metadata (zarr.json) found in the provided path(s)".to_string(),
            ));
        }
        let storage = self.storage(store.clone());
        // One rule for both merges. The first merge covers the leaf groups in
        // one store. The second merge covers the stores of this table.
        let widening = session_widening(state);
        let mut schemas = Vec::new();
        for object in verified_objects {
            let zarr_path = ZarrPath::new_from_object_meta(object.clone()).map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "Failed to create ZarrPath from ObjectMeta at {}: {e}",
                    object.location
                ))
            })?;
            let schema = schema_from_group_path(
                storage.inner(),
                &zarr_path.as_zarr_path(),
                self.read_dimensions.clone(),
                self.skip_unbroadcastable,
                &widening,
            )
            .await
            .map_err(|e| datafusion::error::DataFusionError::Execution(e.to_string()))?;
            // The store path names the schema, so a refused column names both
            // stores.
            schemas.push(LabeledSchema::new(schema, object.location.as_ref()));
        }

        if schemas.is_empty() {
            return Err(datafusion::error::DataFusionError::Execution(
                "No valid Zarr v3 groups found to infer schema".to_string(),
            ));
        }

        // The rule of the session decides the result for a column that two
        // stores describe differently.
        widening.merge_schemas(&schemas).map_err(|e| {
            datafusion::error::DataFusionError::Execution(format!(
                "Failed to compute super schema for Zarr groups: {e}"
            ))
        })
    }

    async fn infer_stats(
        &self,
        _state: &dyn Session,
        store: &Arc<dyn ObjectStore>,
        table_schema: SchemaRef,
        object: &ObjectMeta,
    ) -> datafusion::error::Result<Statistics> {
        if !self.enable_statistics {
            return Ok(Statistics::new_unknown(&table_schema));
        }

        // Reporting unknown rather than erroring is deliberate, here and below.
        // Absent statistics are always a legal answer -- DataFusion prunes
        // nothing and scans everything, which is correct, just slower.
        //
        // A listing hands this method every object it matched, which for a zarr
        // table is one `zarr.json` per group *and* per array. Only a group has a
        // dataset to measure; the rest fail cheaply on metadata alone.
        let group_path = match ZarrPath::new_from_object_meta(object.clone()) {
            Ok(path) => path,
            Err(e) => {
                tracing::debug!(object = %object.location, "not a Zarr group: {e}");
                return Ok(Statistics::new_unknown(&table_schema));
            }
        };

        // The same storage the scan reads over, so statistics and scans can
        // never disagree about a store.
        let storage = self.storage(store.clone()).inner();
        Ok(statistics::generate_statistics(
            storage,
            &group_path.as_zarr_path(),
            self.read_dimensions.clone(),
            self.skip_unbroadcastable,
            &table_schema,
        )
        .await
        .unwrap_or_else(|e| {
            tracing::debug!(
                "Failed to generate statistics for object {}: {}",
                object.location,
                e
            );
            Statistics::new_unknown(&table_schema)
        }))
    }

    async fn create_physical_plan(
        &self,
        state: &dyn Session,
        conf: FileScanConfig,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let partition_columns: Vec<&str> = conf
            .table_partition_cols()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        if !partition_columns.is_empty() {
            return Err(datafusion::error::DataFusionError::NotImplemented(format!(
                "Zarr does not support partitioned tables (PARTITIONED BY {}). \
                 A partition column is part of a file's path, and this reader scans a \
                 collection as one unit, so it cannot tell which file a row came from.",
                partition_columns.join(", ")
            )));
        }

        let mut object_metas: Vec<ObjectMeta> = Vec::new();
        for group in &conf.file_groups {
            for file in group.files() {
                object_metas.push(file.object_meta.clone());
            }
        }
        let object_store = state
            .runtime_env()
            .object_store(conf.object_store_url.clone())?;

        let top_level_metas = top_level_zarr_meta_v3(&object_metas);
        let mut file_groups: Vec<FileGroup> = vec![];
        for meta in top_level_metas {
            let file = self
                .partition_zarr_group(&meta, object_store.clone())
                .await?;
            file_groups.push(file);
        }

        // Keep a projection that the scan pushed into the incoming source.
        let projection = conf.file_source().projection().cloned();
        let source = zarr_source(
            encoded_table_schema(conf.file_schema()),
            self.read_dimensions.clone(),
            self.skip_unbroadcastable,
            self.storage.clone(),
        )
        .with_projection(projection)
        .with_type_widening(Arc::clone(&session_widening(state).strategy));
        let conf = FileScanConfigBuilder::from(conf)
            .with_file_groups(file_groups)
            .with_source(Arc::new(source))
            .build();

        nd_scan_plan(conf)
    }

    async fn create_writer_physical_plan(
        &self,
        input: Arc<dyn ExecutionPlan>,
        _state: &dyn Session,
        conf: FileSinkConfig,
        order_requirements: Option<LexRequirement>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        // zarrs writes through the local filesystem, so the sink builds the store in the
        // tmp store root and then uploads it to the target object store, as NetCDF does.
        let output_dir = self.output_dir.clone().ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "this Zarr format is read-only: it has no output directory".to_string(),
            )
        })?;
        let sink = Arc::new(ZarrSink::new(conf, self.write_options.clone(), output_dir));
        Ok(Arc::new(DataSinkExec::new(input, sink, order_requirements)))
    }

    fn file_source(
        &self,
        table_schema: datafusion::datasource::table_schema::TableSchema,
    ) -> Arc<dyn FileSource> {
        Arc::new(zarr_source(
            table_schema,
            self.read_dimensions.clone(),
            self.skip_unbroadcastable,
            self.storage.clone(),
        ))
    }
}

impl ZarrFormat {
    /// Expand a top-level zarr store into one [`PartitionedFile`] per leaf
    /// group, so nested sub-groups are scanned as independent partitions.
    async fn partition_zarr_group(
        &self,
        object: &ObjectMeta,
        object_store: Arc<dyn ObjectStore>,
    ) -> datafusion::error::Result<FileGroup> {
        let group_path = ZarrPath::new_from_object_meta(object.clone()).map_err(|e| {
            datafusion::error::DataFusionError::Execution(format!(
                "Failed to create ZarrPath from ObjectMeta at {}: {e}",
                object.location
            ))
        })?;
        let group = Group::async_open(
            self.storage(object_store).inner(),
            &group_path.as_zarr_path(),
        )
        .await
        .map_err(|e| {
            datafusion::error::DataFusionError::Execution(format!(
                "Failed to open Zarr group at {}: {e}",
                object.location
            ))
        })?;

        let Some(keys) = leaf_group_keys(&group).await else {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "Failed to list the child groups of the Zarr store at {}",
                object.location
            )));
        };
        let mut files = Vec::with_capacity(keys.len());
        for key in keys {
            files.push(PartitionedFile::new(key, NOMINAL_GROUP_SIZE));
        }
        Ok(FileGroup::new(files))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, TimeUnit};
    use datafusion::catalog::TableProvider as _;
    use datafusion::datasource::file_format::{FileFormat, FileFormatFactory as _};
    use datafusion::datasource::listing::{
        ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
    };
    use datafusion::prelude::SessionContext;
    use std::collections::HashMap;

    use super::{ZarrConfig, ZarrFormat, ZarrFormatFactory, parse_bool_option};

    /// Register the bundled `gridded-example.zarr` store as a DataFusion table
    /// backed by [`ZarrFormat`] + [`ListingTable`].
    async fn register_example(ctx: &SessionContext) {
        let store_dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/test_files/gridded-example.zarr/"
        );
        let table_path = ListingTableUrl::parse(format!("file://{store_dir}")).unwrap();

        let format: Arc<dyn FileFormat> = Arc::new(ZarrFormat::default());
        let listing_options = ListingOptions::new(format).with_file_extension("zarr.json");

        let config = ListingTableConfig::new(table_path)
            .with_listing_options(listing_options)
            .infer_schema(&ctx.state())
            .await
            .unwrap();
        let table = ListingTable::try_new(config).unwrap();
        ctx.register_table("gridded", Arc::new(table)).unwrap();
    }

    // ── The predicate reaches the scan ─────────────────────────────────

    /// The predicate reaches the zarr scan through the nd spine, and skips
    /// chunks.
    ///
    /// The scan sits under an `NdSourceExec` and an `NdBroadcastExec`. A node
    /// that does not forward filters leaves the source with nothing to prune on,
    /// and that failure is invisible in a result — every row still comes back,
    /// the scan just reads the whole store. So it is asserted on the scan's own
    /// output: one encoded batch carries one chunk, so the scan's output rows
    /// *are* its chunk count.
    #[tokio::test]
    async fn a_predicate_reaches_the_scan_and_skips_its_chunks() {
        use arrow::array::Float32Array;
        use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanVisitor};

        let ctx = SessionContext::new();
        register_example(&ctx).await;

        struct ScanRows(Option<usize>);
        impl ExecutionPlanVisitor for ScanRows {
            type Error = std::convert::Infallible;
            fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<bool, Self::Error> {
                if plan.name().contains("DataSourceExec") {
                    self.0 = plan.metrics().and_then(|metrics| metrics.output_rows());
                    return Ok(false);
                }
                Ok(true)
            }
        }

        let chunks_read = async |sql: &str| {
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx())
                .await
                .unwrap();
            let mut visitor = ScanRows(None);
            datafusion::physical_plan::accept(plan.as_ref(), &mut visitor).unwrap();
            visitor.0.expect("the scan reports its output rows")
        };

        // Every lat the store holds, with no predicate in the plan and so no
        // pruning: the bounds below are picked from these.
        let batches = ctx
            .sql("SELECT lat FROM gridded")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let lats: Vec<f32> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .expect("lat is f32")
                    .iter()
                    .flatten()
                    .collect::<Vec<f32>>()
            })
            .collect();
        let above = lats.iter().cloned().fold(f32::MIN, f32::max);
        let middle = (lats.iter().cloned().fold(f32::MAX, f32::min) + above) / 2.0;

        // `analysed_sst` puts the scan on the chunked (time, lat, lon) grid.
        let whole = chunks_read("SELECT lat, analysed_sst FROM gridded").await;
        assert!(whole > 1, "the fixture must hold several chunks");

        assert_eq!(
            chunks_read(&format!(
                "SELECT lat, analysed_sst FROM gridded WHERE lat > {}",
                above + 1.0
            ))
            .await,
            0,
            "a predicate no row can meet must leave the scan nothing to read"
        );
        assert_eq!(
            chunks_read("SELECT lat, analysed_sst FROM gridded WHERE lat > -1000").await,
            whole,
            "a predicate every row meets must not skip a chunk"
        );

        let partial = chunks_read(&format!(
            "SELECT lat, analysed_sst FROM gridded WHERE lat > {middle}"
        ))
        .await;
        assert!(
            partial > 0 && partial < whole,
            "lat > {middle} should read some of the {whole} chunks, it read {partial}"
        );

        // And the answer still matches the coordinate itself. A bound that is
        // too tight loses rows and reports a smaller count, with no error.
        let counted = ctx
            .sql(&format!(
                "SELECT count(*) FROM gridded WHERE lat > {middle}"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            counted[0]
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("int64 count")
                .value(0) as usize,
            lats.iter().filter(|lat| **lat > middle).count(),
            "the pruned scan does not match the coordinate"
        );
    }

    // ── Splitting one group across partitions ──────────────────────────

    /// A session that splits one zarr group across `target_partitions`.
    fn splitting_ctx(target_partitions: usize) -> SessionContext {
        use datafusion::prelude::SessionConfig;

        SessionContext::new_with_config(
            SessionConfig::new().with_target_partitions(target_partitions),
        )
    }

    /// One group is planned across every partition, in slices.
    ///
    /// Size decides nothing here: a leaf group's nominal size is a `zarr.json`
    /// of a few KB that can front terabytes of chunks, so the 10 MB minimum
    /// below would decline a store of any size. The caller passes one anyway,
    /// and it must still be ignored.
    #[test]
    fn one_group_is_planned_across_every_partition() {
        use beacon_nd_scan::encoded_table_schema;
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource};
        use datafusion::execution::object_store::ObjectStoreUrl;

        const PARTITIONS: usize = 4;

        let source = super::zarr_source(
            encoded_table_schema(&arrow::datatypes::Schema::empty()),
            None,
            false,
            None,
        );
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source.clone()) as Arc<dyn FileSource>,
        )
        .with_file(PartitionedFile::new(
            "store.zarr/zarr.json",
            super::NOMINAL_GROUP_SIZE,
        ))
        .build();

        // The minimum the caller passes is deliberately larger than the group,
        // so a source that honoured it would decline.
        let planned = source
            .repartitioned(PARTITIONS, 10 * 1024 * 1024, None, &config)
            .unwrap()
            .expect("a zarr group is planned across the partitions");

        assert_eq!(planned.file_groups.len(), PARTITIONS);
        assert!(
            planned.file_groups.iter().all(|group| !group.is_empty()),
            "each partition has a slice"
        );
        let entries: usize = planned.file_groups.iter().map(|group| group.len()).sum();
        assert!(
            entries > PARTITIONS,
            "{entries} slices over {PARTITIONS} partitions"
        );
    }

    // ── Partitioned tables ─────────────────────────────────────────────

    /// A scan with a table partition column is refused, and the error names it.
    #[tokio::test]
    async fn a_partition_column_is_not_implemented() {
        use arrow::datatypes::{DataType, Field};
        use beacon_nd_scan::encoded_table_schema;
        use datafusion::datasource::file_format::FileFormat;
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource};
        use datafusion::error::DataFusionError;
        use datafusion::execution::object_store::ObjectStoreUrl;

        let table_schema = encoded_table_schema(&arrow::datatypes::Schema::empty())
            .with_table_partition_cols(vec![Arc::new(Field::new("year", DataType::Utf8, false))]);
        let source = super::zarr_source(table_schema, None, false, None);
        let config = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(source) as Arc<dyn FileSource>,
        )
        .with_file(PartitionedFile::new(
            "year=2020/store.zarr/zarr.json",
            super::NOMINAL_GROUP_SIZE,
        ))
        .build();

        let ctx = SessionContext::new();
        let result = ZarrFormat::default()
            .create_physical_plan(&ctx.state(), config)
            .await;
        let Err(DataFusionError::NotImplemented(message)) = result else {
            panic!("a partition column must be NotImplemented, got {result:?}");
        };
        assert!(message.contains("Zarr"), "{message}");
        assert!(message.contains("PARTITIONED BY year"), "{message}");
    }

    /// One group scans in several partitions and returns the same rows it
    /// returns in one.
    ///
    /// The partition count is the point. The row check is the guard on it:
    /// `count(*)` catches a share that overlapped another or a gap between two,
    /// and `min`/`max` catch a share that read the wrong region.
    #[tokio::test]
    async fn one_group_splits_and_returns_the_same_rows() {
        use datafusion::physical_plan::ExecutionPlanProperties;

        let query = r#"SELECT count(*), count(analysed_sst),
                              min(analysed_sst), max(analysed_sst)
                       FROM gridded"#;

        let whole = splitting_ctx(1);
        register_example(&whole).await;

        let split = splitting_ctx(4);
        register_example(&split).await;

        let plan = split
            .sql("SELECT analysed_sst FROM gridded")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        // The count comes off the scan, not the plan root: DataFusion adds a
        // round-robin above a single-partition scan, so the root would report
        // four whether or not the group was split.
        let mut scan: Arc<dyn datafusion::physical_plan::ExecutionPlan> = plan.clone();
        while let Some(child) = scan.children().first() {
            scan = Arc::clone(child);
        }
        assert_eq!(
            scan.output_partitioning().partition_count(),
            4,
            "one group should scan in 4 partitions:\n{}",
            datafusion::physical_plan::displayable(plan.as_ref()).indent(false)
        );

        let summary = async |ctx: &SessionContext| {
            let batches = ctx.sql(query).await.unwrap().collect().await.unwrap();
            format!("{:?}", batches[0].columns())
        };

        let split_summary = summary(&split).await;
        assert_eq!(split_summary, summary(&whole).await);
    }

    /// A session with the nd projection-pushdown rule registered — the same
    /// wiring beacon-core installs, so a `SELECT`-with-computed-column plan gets
    /// the projection sunk below the broadcast.
    fn ctx_with_pushdown() -> SessionContext {
        use datafusion::execution::session_state::SessionStateBuilder;
        use datafusion::prelude::SessionConfig;

        // Single partition so row order is deterministic (the differential tests
        // compare results positionally).
        let state = SessionStateBuilder::new()
            .with_config(SessionConfig::new().with_target_partitions(1))
            .with_default_features()
            .with_physical_optimizer_rule(Arc::new(
                beacon_nd_execution::NdProjectionPushdown::new(),
            ))
            .build();
        SessionContext::new_with_state(state)
    }

    /// End-to-end: with the rule registered, `SELECT lat * 2` plans with an
    /// `NdProjectionExec` *below* the `NdBroadcastExec`, and produces the same
    /// values as the unoptimized session.
    #[tokio::test]
    async fn projection_pushdown_fires_end_to_end() {
        use arrow::compute::concat_batches;
        use datafusion::physical_plan::displayable;

        let ctx = ctx_with_pushdown();
        register_example(&ctx).await;

        let df = ctx
            .sql("SELECT lat * 2 AS lat2 FROM gridded")
            .await
            .unwrap();
        let plan = df.clone().create_physical_plan().await.unwrap();
        let rendered = displayable(plan.as_ref()).indent(true).to_string();

        let broadcast = rendered.find("NdBroadcastExec");
        let projection = rendered.find("NdProjectionExec");
        let source = rendered.find("NdSourceExec");
        assert!(
            broadcast < projection && projection < source,
            "projection must be pushed below the broadcast:\n{rendered}"
        );

        // Same result as a session without the rule. This session also needs a
        // single partition: the scan yields one batch per chunk, and a
        // repartition would interleave them and break the positional compare.
        let bare = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_target_partitions(1),
        );
        register_example(&bare).await;
        let expected = bare
            .sql("SELECT lat * 2 AS lat2 FROM gridded")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let actual = df.collect().await.unwrap();

        let schema = actual[0].schema();
        assert_eq!(
            concat_batches(&schema, &actual).unwrap(),
            concat_batches(&schema, &expected).unwrap(),
        );
    }

    /// With the nd optimizer *off* (a plain session, as when
    /// `BEACON_ENABLE_ND_PIPELINE=false`), the base pipeline still works: the
    /// broadcast and source nodes are present, the projection simply stays above
    /// the broadcast, and results are correct.
    #[tokio::test]
    async fn base_pipeline_works_without_nd_optimizer() {
        use datafusion::physical_plan::displayable;

        let ctx = SessionContext::new();
        register_example(&ctx).await;

        let df = ctx
            .sql("SELECT lat * 2 AS lat2 FROM gridded")
            .await
            .unwrap();
        let plan = df.clone().create_physical_plan().await.unwrap();
        let rendered = displayable(plan.as_ref()).indent(true).to_string();

        // The base nd pipeline is always present…
        assert!(rendered.contains("NdBroadcastExec"), "{rendered}");
        assert!(rendered.contains("NdSourceExec"), "{rendered}");
        // …but without the rule the projection is not sunk below the broadcast.
        assert!(
            !rendered.contains("NdProjectionExec"),
            "projection must stay above the broadcast when the optimizer is off:\n{rendered}"
        );

        // It still executes and returns rows.
        let rows: usize = df
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert!(rows > 0, "base pipeline must still produce rows");
    }

    // ── nd projection pushdown: differential integration tests ───────────
    //
    // For each projection, plan it with the optimizer ON and assert the
    // projection sank below the broadcast, then execute it with the optimizer ON
    // and OFF and assert byte-identical results — using DataFusion's own
    // (post-broadcast) evaluation as the correctness oracle.

    /// Assert that `SELECT {select_exprs} FROM gridded` (a) pushes the projection
    /// below the broadcast and (b) yields identical rows with the optimizer on
    /// and off.
    async fn check_pushdown(select_exprs: &str) {
        use arrow::compute::concat_batches;
        use datafusion::physical_plan::displayable;
        use datafusion::prelude::SessionConfig;

        let shape_sql = format!("SELECT {select_exprs} FROM gridded");
        // Bounded so the differential comparison stays cheap; row order is
        // deterministic (single-file scan) and identical on both paths.
        let data_sql = format!("SELECT {select_exprs} FROM gridded LIMIT 200");

        // Optimizer ON: the projection must sink below the broadcast.
        let on = ctx_with_pushdown();
        register_example(&on).await;
        let plan = on
            .sql(&shape_sql)
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(plan.as_ref()).indent(true).to_string();
        let broadcast = rendered.find("NdBroadcastExec");
        let projection = rendered.find("NdProjectionExec");
        let source = rendered.find("NdSourceExec");
        assert!(
            projection.is_some() && broadcast < projection && projection < source,
            "expected NdBroadcastExec → NdProjectionExec → NdSourceExec for `{shape_sql}`:\n{rendered}"
        );
        let actual = on.sql(&data_sql).await.unwrap().collect().await.unwrap();

        // Optimizer OFF: reference result (projection stays above the broadcast).
        // Same single-partition config so row order matches positionally.
        let off = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
        register_example(&off).await;
        let expected = off.sql(&data_sql).await.unwrap().collect().await.unwrap();

        let schema = expected
            .first()
            .map(|b| b.schema())
            .unwrap_or_else(|| actual[0].schema());
        assert_eq!(
            concat_batches(&schema, &actual).unwrap(),
            concat_batches(&schema, &expected).unwrap(),
            "results differ with/without the optimizer for `{data_sql}`"
        );
    }

    #[tokio::test]
    async fn pushdown_arithmetic_and_casts() {
        // Arithmetic with scalars, and two coordinates on different axes.
        check_pushdown("lat * 2 + 1 AS a, lon - 10 AS b, lat + lon AS s").await;
        // Casts to wider/narrower and to integer types.
        check_pushdown(
            "CAST(lat AS DOUBLE) AS a, CAST(analysed_sst AS INTEGER) AS b, \
             CAST(time AS BIGINT) AS t",
        )
        .await;
    }

    #[tokio::test]
    async fn pushdown_scalar_functions() {
        // Single-column functions on a coordinate and on a data variable.
        check_pushdown("abs(lat) AS a, floor(analysed_sst) AS b, round(analysed_sst) AS c").await;
        // Column + scalar function, and a function over two cross-axis columns.
        check_pushdown("power(lat, 2) AS p, abs(lat - lon) AS d").await;
    }

    #[tokio::test]
    async fn pushdown_booleans_and_case() {
        check_pushdown("lat > 40 AS hi, (lat > 40 AND lon > 30) AS both").await;
        check_pushdown("CASE WHEN lat > 40 THEN 1 ELSE 0 END AS c").await;
    }

    #[tokio::test]
    async fn pushdown_attributes_and_mixed() {
        // A string function over a rank-0 attribute, co-selected with a gridded
        // coordinate so the attribute broadcasts across the grid.
        check_pushdown("lat, upper(\"analysed_sst.units\") AS u").await;
        check_pushdown("lat, (\"analysed_sst.units\" = 'kelvin') AS is_k").await;
        // Mixed: passthrough columns + a computed column + an attribute function.
        check_pushdown("lat, lon, lat * 2 AS d, upper(\"analysed_sst.units\") AS u").await;
    }

    #[tokio::test]
    async fn pushdown_nested_expressions() {
        check_pushdown("CAST(round(analysed_sst) AS INTEGER) AS r").await;
        check_pushdown("abs(CAST(lat AS DOUBLE)) * 2 AS x").await;
    }

/// A query never measures a store, whatever the option says.
    ///
    /// `infer_stats` opens the store and reads its coordinate arrays, and
    /// `ListingTable::scan` would do that for every file while planning. Only
    /// the file analyzer asks, through `create_for_analysis`, and a scan prunes
    /// from what it recorded.
    #[test]
    fn a_query_never_measures_a_store() {
        use crate::config::ZarrConfig;
        use datafusion::datasource::file_format::FileFormatFactory;
        use datafusion::prelude::SessionContext;
        use std::collections::HashMap;

        let ctx = SessionContext::new();
        let on = HashMap::from([("enable_statistics".to_string(), "true".to_string())]);

        for options in [HashMap::new(), on] {
            let format = ZarrFormatFactory::new(ZarrConfig::default())
                .create(&ctx.state(), &options)
                .unwrap();
            assert!(
                !format
                    .downcast_ref::<ZarrFormat>()
                    .unwrap()
                    .enable_statistics,
                "a format built for a query measures nothing"
            );
        }
    }

    /// `create_for_analysis()` layers the per-table option over the runtime
    /// default: an absent option keeps the runtime value, a present one
    /// overrides it.
    ///
    /// The option decides whether the *analyzer* measures a store. A query never
    /// measures one whatever it says, which
    /// [`a_query_never_measures_a_store`] holds.
    #[test]
    fn analysis_layers_the_statistics_option_over_the_runtime_config() {
        use beacon_datafusion_ext::format_ext::FileFormatFactoryExt;

        use crate::config::ZarrConfig;
        use datafusion::prelude::SessionContext;
        use std::collections::HashMap;

        let statistics_of = |config: ZarrConfig, options: HashMap<String, String>| {
            let ctx = SessionContext::new();
            let listing = Arc::new(beacon_datafusion_ext::listing_factory::ListingFactory::dynamic());
            let url = datafusion::datasource::listing::ListingTableUrl::parse("file:///tmp/")
                .unwrap();
            let format = ZarrFormatFactory::new(config)
                .create_for_analysis(&ctx.state(), &options, &url, &listing)
                .unwrap();
            format
                .downcast_ref::<ZarrFormat>()
                .unwrap()
                .enable_statistics
        };
        let off = HashMap::from([("enable_statistics".to_string(), "false".to_string())]);

        assert!(statistics_of(ZarrConfig::default(), HashMap::new()));
        assert!(!statistics_of(ZarrConfig::default(), off.clone()));
        // A runtime with statistics off stays off without an option …
        let disabled = ZarrConfig {
            enable_statistics: false,
        };
        assert!(!statistics_of(disabled.clone(), HashMap::new()));
        // … and one table can still turn them back on.
        let on = HashMap::from([("enable_statistics".to_string(), "yes".to_string())]);
        assert!(statistics_of(disabled, on));
    }

    #[test]
    fn an_unparseable_statistics_option_is_an_error() {
        let err = parse_bool_option("enable_statistics", "maybe").unwrap_err();
        let message = err.to_string();
        assert!(message.contains("enable_statistics"), "{message}");
        assert!(message.contains("maybe"), "{message}");
    }

    /// Only the top-level `zarr.json` of a store is a dataset.
    #[tokio::test]
    async fn only_the_top_level_zarr_json_is_a_dataset() {
        use beacon_datafusion_ext::format_ext::FileFormatFactoryExt;
        use object_store::{ObjectMeta, path::Path};

        let meta = |path: &str| ObjectMeta {
            location: Path::from(path),
            last_modified: Default::default(),
            size: 0,
            e_tag: None,
            version: None,
        };
        let factory = <ZarrFormatFactory as Default>::default();
        let objects = vec![
            meta("gridded-example.zarr/zarr.json"),
            meta("gridded-example.zarr/lat/zarr.json"),
            meta("gridded-example.zarr/lat/c/0"),
            meta("plain-dir/zarr.json"),
        ];
        let datasets = factory.discover_datasets(&objects).unwrap();
        let paths: Vec<&str> = datasets.iter().map(|d| d.file_path.as_str()).collect();
        let mut paths = paths;
        paths.sort();
        assert_eq!(
            paths,
            vec!["gridded-example.zarr/zarr.json", "plain-dir/zarr.json"]
        );
        assert!(datasets.iter().all(|d| d.format == "zarr"));
    }

    /// Zarr holds its markers so it can compare them, and nothing else.
    #[test]
    fn zarr_holds_its_markers_only() {
        use beacon_datafusion_ext::format_ext::FileFormatFactoryExt;

        let meta = |path: &str| object_store::ObjectMeta {
            location: object_store::path::Path::from(path),
            last_modified: Default::default(),
            size: 1,
            e_tag: None,
            version: None,
        };
        let factory = <ZarrFormatFactory as Default>::default();
        assert!(factory.holds(&meta("cube.zarr/zarr.json")));
        assert!(factory.holds(&meta("cube.zarr/lat/zarr.json")));
        assert!(!factory.holds(&meta("cube.zarr/lat/c/0")));
    }

    #[tokio::test]
    async fn reads_gridded_example_through_datafusion() {
        let ctx = SessionContext::new();
        register_example(&ctx).await;

        let df = ctx
            .sql("SELECT analysed_sst, lat, lon, time FROM gridded LIMIT 10")
            .await
            .unwrap();

        // CF time must surface as a microsecond timestamp through the plan.
        let time_field = df.schema().field_with_unqualified_name("time").unwrap();
        assert_eq!(
            time_field.data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );

        let batches = df.collect().await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 10, "LIMIT 10 should yield exactly 10 rows");
        assert_eq!(batches[0].num_columns(), 4);
    }

    /// An explicit `read_dimensions` projects the schema down to only the
    /// variables whose dimensions are a subset of those requested.
    /// A table over the example store, on `format`.
    async fn example_table(
        ctx: &SessionContext,
        format: ZarrFormat,
    ) -> datafusion::error::Result<ListingTable> {
        let store_dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/test_files/gridded-example.zarr/"
        );
        let table_path = ListingTableUrl::parse(format!("file://{store_dir}")).unwrap();
        let listing_options =
            ListingOptions::new(Arc::new(format)).with_file_extension("zarr.json");
        let config = ListingTableConfig::new(table_path)
            .with_listing_options(listing_options)
            .infer_schema(&ctx.state())
            .await?;
        ListingTable::try_new(config)
    }

    /// The store has no `depth` axis, so that list does not fit it. Without
    /// `skip_unbroadcastable` the table fails. With it, the store is skipped:
    /// it gives the table no column and the scan no row.
    #[tokio::test]
    async fn the_skip_option_reads_past_a_store_the_dimension_list_does_not_fit() {
        let ctx = SessionContext::new();
        let dims = Some(vec!["depth".to_string()]);

        let error = example_table(&ctx, ZarrFormat::new(dims.clone()))
            .await
            .expect_err("no depth axis")
            .to_string();
        assert!(error.contains("depth"), "{error}");

        let table = example_table(
            &ctx,
            ZarrFormat::new(dims).with_skip_unbroadcastable(true),
        )
        .await
        .unwrap();
        assert!(table.schema().fields().is_empty(), "{:?}", table.schema());
        ctx.register_table("skipped", Arc::new(table)).unwrap();
        let batches = ctx
            .sql("SELECT count(*) FROM skipped")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 0);
    }

    /// `OPTIONS ('skip_unbroadcastable' 'true')` reaches the format.
    #[tokio::test]
    async fn the_factory_reads_the_skip_option() {
        let factory = ZarrFormatFactory::new(ZarrConfig::default());
        let ctx = SessionContext::new();
        let options =
            HashMap::from([("skip_unbroadcastable".to_string(), "true".to_string())]);

        let format = factory.create(&ctx.state(), &options).unwrap();
        let format = format.downcast_ref::<ZarrFormat>().unwrap();
        assert!(format.skip_unbroadcastable);

        let default = factory.create(&ctx.state(), &HashMap::new()).unwrap();
        let default = default.downcast_ref::<ZarrFormat>().unwrap();
        assert!(!default.skip_unbroadcastable);
    }

    #[tokio::test]
    async fn explicit_read_dimensions_limits_schema() {
        let ctx = SessionContext::new();
        let store_dir = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/test_files/gridded-example.zarr/"
        );
        let table_path = ListingTableUrl::parse(format!("file://{store_dir}")).unwrap();

        let format: Arc<dyn FileFormat> = Arc::new(ZarrFormat::new(Some(vec!["time".to_string()])));
        let listing_options = ListingOptions::new(format).with_file_extension("zarr.json");
        let config = ListingTableConfig::new(table_path)
            .with_listing_options(listing_options)
            .infer_schema(&ctx.state())
            .await
            .unwrap();
        let table = ListingTable::try_new(config).unwrap();
        ctx.register_table("gridded_time", Arc::new(table)).unwrap();

        let provider = ctx.table_provider("gridded_time").await.unwrap();
        let names: Vec<String> = provider
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert!(
            names.contains(&"time".to_string()),
            "time present: {names:?}"
        );
        assert!(
            !names.contains(&"analysed_sst".to_string()),
            "analysed_sst depends on lat/lon and must be excluded: {names:?}"
        );
        assert!(
            !names.contains(&"lat".to_string()),
            "lat is on a different dimension and must be excluded: {names:?}"
        );

        // The narrowed scan still executes and returns the time column.
        let rows: usize = ctx
            .sql("SELECT time FROM gridded_time LIMIT 5")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|b| b.num_rows())
            .sum();
        assert!(rows > 0, "should read some time rows");
    }

    #[tokio::test]
    async fn schema_includes_arrays_and_attributes() {
        let ctx = SessionContext::new();
        register_example(&ctx).await;

        let provider = ctx.table_provider("gridded").await.unwrap();
        let schema = provider.schema();
        let dtype = |name: &str| {
            schema
                .field_with_name(name)
                .unwrap_or_else(|_| panic!("missing field '{name}' in schema"))
                .data_type()
                .clone()
        };

        // Coordinate + data variables, with CF decoding reflected in the types.
        assert_eq!(dtype("lat"), DataType::Float32);
        assert_eq!(dtype("lon"), DataType::Float32);
        // `time` is int32 "seconds since 1981-01-01" → CF time.
        assert_eq!(
            dtype("time"),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        // `analysed_sst` is int16 with scale_factor/add_offset → decoded f64.
        assert_eq!(dtype("analysed_sst"), DataType::Float64);

        // Global (group) attributes are surfaced as ".<attr>" columns.
        assert_eq!(dtype(".Conventions"), DataType::Utf8);
        assert_eq!(dtype(".title"), DataType::Utf8);

        // Per-array attributes are surfaced as "<array>.<attr>" columns.
        assert_eq!(dtype("lat.units"), DataType::Utf8);
        assert_eq!(dtype("analysed_sst.units"), DataType::Utf8);
        assert_eq!(dtype("analysed_sst.scale_factor"), DataType::Float64);
        assert_eq!(dtype("analysed_sst.add_offset"), DataType::Float64);
    }

    #[tokio::test]
    async fn filter_pushdown_prunes_through_datafusion() {
        let ctx = SessionContext::new();
        register_example(&ctx).await;

        // An out-of-range latitude predicate prunes every chunk: the scan
        // should return no rows.
        let batches = ctx
            .sql("SELECT analysed_sst, lat FROM gridded WHERE lat > 100000")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 0, "impossible lat predicate should prune all rows");
    }

    #[tokio::test]
    async fn predicate_pushdown_selects_subset_through_datafusion() {
        use arrow::array::{Float32Array, Int64Array};

        let ctx = SessionContext::new();
        register_example(&ctx).await;

        // Discover the latitude range, then filter on its midpoint so the
        // predicate is guaranteed to keep some — but not all — rows.
        let stats = ctx
            .sql("SELECT min(lat) AS mn, max(lat) AS mx, count(*) AS n FROM gridded")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let row = &stats[0];
        let f32_at = |i: usize| {
            row.column(i)
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(0)
        };
        let (mn, mx) = (f32_at(0), f32_at(1));
        let total = row
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert!(mx > mn, "lat must span a range");
        let mid = mn + (mx - mn) / 2.0;

        let batches = ctx
            .sql(&format!("SELECT lat FROM gridded WHERE lat > {mid}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let mut kept = 0i64;
        for b in &batches {
            let col = b.column(0).as_any().downcast_ref::<Float32Array>().unwrap();
            for i in 0..col.len() {
                assert!(
                    col.value(i) > mid,
                    "every returned lat must satisfy the predicate"
                );
            }
            kept += b.num_rows() as i64;
        }
        assert!(kept > 0, "midpoint predicate should keep some rows");
        assert!(kept < total, "midpoint predicate should drop some rows");
    }

    // ── nd pipeline: plan shape + variables & attributes end-to-end ──────

    /// The physical plan is the nd spine over the standard file scan:
    /// `NdBroadcastExec` → `NdSourceExec` → `DataSourceExec`, in that nesting
    /// order (parent above child in the indented render).
    #[tokio::test]
    async fn physical_plan_is_nd_spine_over_scan() {
        use datafusion::physical_plan::displayable;

        let ctx = SessionContext::new();
        register_example(&ctx).await;

        let plan = ctx
            .sql("SELECT analysed_sst FROM gridded")
            .await
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();
        let rendered = displayable(plan.as_ref()).indent(true).to_string();

        let broadcast = rendered.find("NdBroadcastExec");
        let source = rendered.find("NdSourceExec");
        let scan = rendered.find("DataSourceExec");
        assert!(
            broadcast.is_some() && source.is_some() && scan.is_some(),
            "plan must contain the nd spine over a DataSourceExec:\n{rendered}"
        );
        assert!(
            broadcast < source && source < scan,
            "expected NdBroadcastExec → NdSourceExec → DataSourceExec nesting:\n{rendered}"
        );
    }

    /// End-to-end through DataFusion: a gridded data variable comes back decoded
    /// (scale/offset applied → Float64), and its rank-0 attributes — a variable
    /// attribute (`analysed_sst.units`) and a global attribute (`.Conventions`) —
    /// ride the `beacon.nd` encoding as constant columns on every row.
    #[tokio::test]
    async fn end_to_end_reads_variable_with_attributes() {
        use arrow::array::StringArray;

        let ctx = SessionContext::new();
        register_example(&ctx).await;

        let batches = ctx
            .sql(
                r#"SELECT analysed_sst,
                          "analysed_sst.units" AS units,
                          ".Conventions"       AS conventions
                   FROM gridded LIMIT 4"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 4, "LIMIT 4 should yield exactly 4 rows");

        let batch = &batches[0];
        assert_eq!(
            batch.column_by_name("analysed_sst").unwrap().data_type(),
            &DataType::Float64
        );

        let units = batch
            .column_by_name("units")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let conventions = batch
            .column_by_name("conventions")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..batch.num_rows() {
            assert_eq!(
                units.value(i),
                "kelvin",
                "variable attribute must be constant"
            );
            assert_eq!(
                conventions.value(i),
                "CF-1.4",
                "global attribute must be constant"
            );
        }
    }

    /// Co-selected with a gridded variable (`lat`, which establishes the
    /// broadcast target), a rank-0 attribute is present on every grid row and
    /// has exactly one distinct value across all of them. Projecting to only the
    /// scalar attribute would collapse the grid to a single row.
    #[tokio::test]
    async fn attribute_is_single_distinct_value_across_grid() {
        use arrow::array::Int64Array;

        let ctx = SessionContext::new();
        register_example(&ctx).await;

        let batches = ctx
            .sql(
                r#"SELECT COUNT(DISTINCT "analysed_sst.units") AS distinct_units,
                          COUNT("analysed_sst.units")          AS attr_rows,
                          COUNT(lat)                           AS grid_rows
                   FROM gridded"#,
            )
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        let int = |name: &str| {
            batches[0]
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0)
        };
        assert_eq!(
            int("distinct_units"),
            1,
            "attribute must be a single constant"
        );
        assert!(
            int("grid_rows") > 1,
            "gridded variable must define a multi-row grid"
        );
        assert_eq!(
            int("attr_rows"),
            int("grid_rows"),
            "attribute must be broadcast (non-null) onto every grid row"
        );
    }

    /// `COUNT(*)` reads no column and still counts each row of the grid of
    /// `SELECT *`. `analysed_sst` spans that whole (time, lat, lon) grid.
    #[tokio::test]
    async fn count_star_counts_the_grid_rows() {
        let ctx = SessionContext::new();
        register_example(&ctx).await;

        let counted = ctx
            .sql("SELECT COUNT(*) FROM gridded")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let count = counted[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .unwrap()
            .value(0) as usize;

        let rows: usize = ctx
            .sql("SELECT analysed_sst FROM gridded")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .iter()
            .map(|batch| batch.num_rows())
            .sum();
        assert_eq!(count, rows);
    }

    /// A microsecond time and a nanosecond time merge into one nanosecond column,
    /// and each store keeps its exact instants.
    #[tokio::test]
    async fn two_stores_with_micro_and_nano_time_merge() {
        use arrow::array::TimestampNanosecondArray;
        use arrow::compute::concat_batches;
        use datafusion::execution::object_store::ObjectStoreUrl;
        use serde_json::json;

        use crate::testing::{TestStore, write_array, write_group};

        let store = TestStore::new();
        write_group(&store, "/data/micro.zarr", json!({})).await;
        write_array(
            &store,
            "/data/micro.zarr/time",
            &[1],
            &[1],
            &[Some("time")],
            json!({"units": "days since 1970-01-01"}),
            vec![1.0f64],
        )
        .await;
        write_group(&store, "/data/nano.zarr", json!({})).await;
        write_array(
            &store,
            "/data/nano.zarr/time",
            &[1],
            &[1],
            &[Some("time")],
            json!({"units": "nanoseconds since 1970-01-02"}),
            vec![5i64],
        )
        .await;

        // The stores are folders under the table path.
        let ctx =
            SessionContext::new_with_config(datafusion::prelude::SessionConfig::new().set_bool(
                "datafusion.execution.listing_table_ignore_subdirectory",
                false,
            ));
        let url = ObjectStoreUrl::parse("memory://").unwrap();
        ctx.register_object_store(url.as_ref(), store.object_store());
        let listing_options =
            ListingOptions::new(Arc::new(ZarrFormat::default())).with_file_extension("zarr.json");
        let config = ListingTableConfig::new(ListingTableUrl::parse("memory:///data/").unwrap())
            .with_listing_options(listing_options)
            .infer_schema(&ctx.state())
            .await
            .unwrap();
        let table = ListingTable::try_new(config).unwrap();
        assert_eq!(
            table.schema().field_with_name("time").unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Nanosecond, None)
        );
        ctx.register_table("times", Arc::new(table)).unwrap();

        let batches = ctx
            .sql("SELECT time FROM times ORDER BY time")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
        let times = batch
            .column(0)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .unwrap();
        const DAY: i64 = 86_400_000_000_000;
        assert_eq!(times.iter().collect::<Vec<_>>(), [Some(DAY), Some(DAY + 5)]);
    }
}

pub mod table_function;
pub use table_function::ReadZarrFunc;
