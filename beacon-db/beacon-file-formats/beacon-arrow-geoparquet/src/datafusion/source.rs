//! [`FileSource`] implementation for reading GeoParquet datasets.

use std::sync::Arc;

use datafusion::{
    config::ConfigOptions,
    datasource::{
        physical_plan::{FileOpener, FileScanConfig, FileSource},
        table_schema::TableSchema,
    },
    physical_expr::{conjunction, projection::ProjectionExprs},
    physical_plan::{
        PhysicalExpr,
        filter_pushdown::{FilterPushdownPropagation, PushedDown},
        metrics::ExecutionPlanMetricsSet,
    },
};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use object_store::ObjectStore;

use beacon_datafusion_ext::prefetch::PrefetchOptions;
use beacon_type_widening::expr_adapter::scan_adapter_factory;
use beacon_type_widening::{ArrowTypeWideningStrategy, DefaultArrowTypeWidening};

use crate::datafusion::{
    bbox::{self, QueryBox},
    filters::ScanFilters,
    opener::GeoParquetOpener,
    reader::{GeoParquetFileCache, ViewTypes},
};
use arrow::datatypes::{Field, Schema};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::apply_expression_roots;

/// A [`FileSource`] that produces [`GeoParquetOpener`]s for the scanned files.
#[derive(Debug, Clone)]
pub struct GeoParquetSource {
    /// The table schema (file schema + partition columns).
    table_schema: TableSchema,
    execution_plan_metrics: ExecutionPlanMetricsSet,
    batch_size: usize,
    /// The projection the scan pushed down, split into the file columns the
    /// Parquet reader selects and a remainder applied on top of them.
    ///
    /// A `FileSource` that accepts a projection must apply it in full, so this
    /// source only reads plain columns and leaves everything else — aliases,
    /// computed expressions, partition columns — to [`ProjectionOpener`].
    projection: SplitProjection,
    /// The box a pushed-down spatial predicate states, when it states one.
    ///
    /// The reader drops a row group whose own box misses it. The box test is
    /// necessary and never sufficient, so the filter itself stays above the scan
    /// and decides every surviving row.
    query_box: Option<QueryBox>,
    /// The pushed-down filters over the table schema.
    ///
    /// The reader prunes row groups with all of them. It applies the exact
    /// filters to every row. The plan applies the inexact filters again above
    /// the scan.
    filters: ScanFilters,
    /// True when the reader loads the page index of each file.
    page_index: bool,
    /// The read-ahead of each file, or `None` for no read-ahead.
    read_ahead: Option<PrefetchOptions>,
    /// The rule that merged the table schema. It decides which casts read
    /// null when the scan config holds no adapter. The format sets it from the
    /// session when it plans.
    type_widening: Arc<dyn ArrowTypeWideningStrategy>,
    /// The decoded footers of the engine. The format sets it from the session
    /// when it plans.
    file_cache: Arc<GeoParquetFileCache>,
    /// The string and binary columns that read as view types.
    view_types: ViewTypes,
}

impl GeoParquetSource {
    pub fn new(table_schema: TableSchema) -> Self {
        Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            execution_plan_metrics: ExecutionPlanMetricsSet::new(),
            batch_size: 128 * 1024,
            query_box: None,
            filters: ScanFilters::new(true),
            page_index: false,
            read_ahead: None,
            type_widening: Arc::new(DefaultArrowTypeWidening::new()),
            file_cache: Arc::new(GeoParquetFileCache::new()),
            view_types: ViewTypes::default(),
        }
    }

    /// The same source, with the view mode of the table.
    pub fn with_view_types(mut self, view_types: ViewTypes) -> Self {
        self.view_types = view_types;
        self
    }

    /// The same source, with the row filter on or off.
    ///
    /// When on, the reader filters rows while it decodes, and the source
    /// reports each filter on plain file columns as exact.
    pub fn with_pushdown_filters(mut self, pushdown_filters: bool) -> Self {
        self.filters.row_filter = pushdown_filters;
        self
    }

    /// The same source, with the page index on or off.
    ///
    /// When on, parquet-rs reads only the pages that hold the rows the row
    /// filter keeps.
    pub fn with_page_index(mut self, page_index: bool) -> Self {
        self.page_index = page_index;
        self
    }

    /// The same source, with the read-ahead of the table.
    ///
    /// With `Some`, the reader fetches the next row groups that the scan reads
    /// while the current one decodes.
    pub fn with_read_ahead(mut self, read_ahead: Option<PrefetchOptions>) -> Self {
        self.read_ahead = read_ahead;
        self
    }

    /// The read-ahead of each file, or `None` for no read-ahead.
    pub fn read_ahead(&self) -> Option<PrefetchOptions> {
        self.read_ahead
    }

    /// The same source, with the footer cache of the engine.
    pub fn with_file_cache(mut self, file_cache: Arc<GeoParquetFileCache>) -> Self {
        self.file_cache = file_cache;
        self
    }

    /// The same source, with the merge rule of the session.
    pub fn with_type_widening(mut self, strategy: Arc<dyn ArrowTypeWideningStrategy>) -> Self {
        self.type_widening = strategy;
        self
    }

    /// Returns a copy of this source carrying the given projection. Used to
    /// preserve a pushed-down projection when the format rebuilds the source
    /// in `create_physical_plan`.
    pub fn with_projection(mut self, projection: Option<ProjectionExprs>) -> Self {
        self.projection = match projection {
            Some(projection) => SplitProjection::new(self.table_schema.file_schema(), &projection),
            None => SplitProjection::unprojected(&self.table_schema),
        };
        self
    }
}

impl FileSource for GeoParquetSource {
    // The bounding box filter is not a physical expression. The projection and the filters are.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>,
    ) -> datafusion::error::Result<TreeNodeRecursion> {
        let recursion = apply_expression_roots(self.projection.source.iter(), f)?;
        if recursion == TreeNodeRecursion::Stop {
            return Ok(recursion);
        }
        let recursion = apply_expression_roots(self.filters.exact.iter(), f)?;
        if recursion == TreeNodeRecursion::Stop {
            return Ok(recursion);
        }
        apply_expression_roots(self.filters.inexact.iter(), f)
    }

    /// The filters the scan applies to every row, so DataFusion marks the
    /// file statistics as inexact.
    fn filter(&self) -> Option<Arc<dyn PhysicalExpr>> {
        if self.filters.exact.is_empty() {
            None
        } else {
            Some(conjunction(self.filters.exact.clone()))
        }
    }

    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        _partition: usize,
    ) -> datafusion::error::Result<Arc<dyn FileOpener>> {
        let file_schema = self.table_schema.file_schema();
        // The columns the reader selects, in file order. `ProjectionOpener`
        // derives its input schema the same way, so the two always agree.
        let read_schema = Arc::new(file_schema.project(&self.projection.file_indices)?);

        let opener = GeoParquetOpener::new(
            object_store,
            read_schema,
            self.batch_size,
            self.query_box.clone(),
            self.filters.clone(),
            Arc::clone(file_schema),
            &self.execution_plan_metrics,
            scan_adapter_factory(base_config, self.type_widening.as_ref()),
            Arc::clone(&self.file_cache),
            self.view_types,
        )
        .with_page_index(self.page_index)
        .with_read_ahead(self.read_ahead);
        let opener = Arc::new(opener) as Arc<dyn FileOpener>;

        ProjectionOpener::try_new(self.projection.clone(), opener, file_schema)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(Self {
            batch_size,
            ..self.clone()
        })
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.execution_plan_metrics
    }

    fn file_type(&self) -> &str {
        "geoparquet"
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> datafusion::error::Result<Option<Arc<dyn FileSource>>> {
        let merged = self.projection.source.try_merge(projection)?;
        let source = Self {
            projection: SplitProjection::new(self.table_schema.file_schema(), &merged),
            ..self.clone()
        };
        Ok(Some(Arc::new(source)))
    }

    /// Keep a spatial predicate's bounding box and every filter, so the reader
    /// can drop a row group that lies outside the box or whose statistics
    /// cannot match.
    ///
    /// With `pushdown_filters` on, a filter that reads only plain file columns
    /// is reported as `PushedDown::Yes`: the reader applies it to every row.
    /// Every other filter is `PushedDown::No`. A row group box only says that a
    /// row *may* match, so a spatial predicate still runs above the scan.
    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> datafusion::error::Result<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        let predicate = conjunction(filters.clone());
        let query_box = bbox::query_box(&predicate, self.table_schema.table_schema());

        // A second pushdown adds to the first, as the box does.
        let mut scan_filters = self.filters.clone();
        let mut results = Vec::with_capacity(filters.len());
        for filter in filters {
            if scan_filters.row_filter && is_exact_filter(&filter, self.table_schema.file_schema())
            {
                scan_filters.exact.push(filter);
                results.push(PushedDown::Yes);
            } else {
                scan_filters.inexact.push(filter);
                results.push(PushedDown::No);
            }
        }

        let source = Self {
            // A second pushdown only narrows: the filters compose as a
            // conjunction, so their boxes intersect. Keeping the wider of the
            // two would still be correct, just slower.
            query_box: match (self.query_box.clone(), query_box) {
                (Some(held), Some(next)) => Some(held.narrowed_by(next)),
                (held, next) => held.or(next),
            },
            filters: scan_filters,
            ..self.clone()
        };

        Ok(
            FilterPushdownPropagation::with_parent_pushdown_result(results)
                .with_updated_node(Arc::new(source)),
        )
    }
}

/// True when the reader can apply `filter` to every row of every file.
///
/// The filter must read at least one column, and only plain columns of the
/// file schema: not a geometry column and not a partition column. A dynamic
/// filter changes while the query runs, so it never counts as exact.
fn is_exact_filter(filter: &Arc<dyn PhysicalExpr>, file_schema: &Schema) -> bool {
    let columns = collect_columns(filter);
    if columns.is_empty() || holds_dynamic_filter(filter) {
        return false;
    }
    for column in &columns {
        // The filter indexes the table schema, whose file columns come first.
        let Some(field) = file_schema.fields().get(column.index()) else {
            return false;
        };
        if field.name() != column.name() || is_geometry_field(field) {
            return false;
        }
    }
    true
}

/// The field metadata key that names an Arrow extension type.
const EXTENSION_TYPE_NAME_KEY: &str = "ARROW:extension:name";

/// True when `field` carries a GeoArrow extension type, such as a point or WKB column.
fn is_geometry_field(field: &Field) -> bool {
    match field.metadata().get(EXTENSION_TYPE_NAME_KEY) {
        Some(name) => name.starts_with("geoarrow."),
        None => false,
    }
}

/// True when `expr` or a child of it is a dynamic filter.
fn holds_dynamic_filter(expr: &Arc<dyn PhysicalExpr>) -> bool {
    if expr.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
        return true;
    }
    for child in expr.children() {
        if holds_dynamic_filter(child) {
            return true;
        }
    }
    false
}
