//! [`FileOpener`] that streams a single GeoParquet file as Arrow
//! [`RecordBatch`]es with geometry columns decoded to native GeoArrow.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray, UInt64Array};
use arrow::buffer::NullBuffer;
use arrow::compute::{cast, prep_null_mask_filter};
use arrow::datatypes::{DataType, Float64Type, Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use beacon_type_widening::expr_adapter::BatchAdapter;
use datafusion::common::{Column, ScalarValue};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column as ColumnExpr, Literal};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns, split_conjunction};
use datafusion::physical_expr::{PhysicalExpr, conjunction};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_optimizer::pruning::{PruningPredicateBuilder, PruningStatistics};
use datafusion::{
    datasource::{
        listing::{FileRange, PartitionedFile},
        physical_plan::{FileOpenFuture, FileOpener},
    },
    error::{DataFusionError, Result},
    physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder},
};
use datafusion_datasource_parquet::BloomFilterStatistics;
use futures::{FutureExt, StreamExt, TryStreamExt, stream::BoxStream};
use geoparquet::metadata::GeoParquetMetadata;
use geoparquet::reader::{GeoParquetReaderBuilder, GeoParquetRecordBatchStream};
use object_store::{ObjectMeta, ObjectStore};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{ArrowPredicate, RowFilter};
use parquet::arrow::parquet_column;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::types::SchemaDescriptor;

use crate::datafusion::reader::GeoStreamBuilder;
use crate::datafusion::{bbox::QueryBox, reader};

/// What the bounding box pruning did, for `EXPLAIN ANALYZE`.
#[derive(Debug, Clone)]
pub(crate) struct BboxMetrics {
    /// Row groups the pruning looked at.
    considered: Count,
    /// Row groups it dropped, because their box missed the query box.
    pruned: Count,
    /// Files it dropped whole, every row group of them having been dropped.
    files_pruned: Count,
    /// Row groups the min/max statistics dropped, before the box test.
    pruned_statistics: Count,
    /// Row groups the bloom filters dropped, after the statistics.
    pruned_bloom_filter: Count,
    /// Rows the row filter dropped inside the row groups it read.
    rows_pruned_filter: Count,
}

impl BboxMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet) -> Self {
        Self {
            considered: MetricBuilder::new(metrics)
                .global_counter("geoparquet_row_groups_considered"),
            pruned: MetricBuilder::new(metrics).global_counter("geoparquet_row_groups_pruned"),
            files_pruned: MetricBuilder::new(metrics).global_counter("geoparquet_files_pruned"),
            pruned_statistics: MetricBuilder::new(metrics)
                .global_counter("geoparquet_row_groups_pruned_statistics"),
            pruned_bloom_filter: MetricBuilder::new(metrics)
                .global_counter("geoparquet_row_groups_pruned_bloom_filter"),
            rows_pruned_filter: MetricBuilder::new(metrics)
                .global_counter("geoparquet_rows_pruned_filter"),
        }
    }

    fn record(&self, considered: usize, kept: usize) {
        self.considered.add(considered);
        self.pruned.add(considered - kept);
        if considered > 0 && kept == 0 {
            self.files_pruned.add(1);
        }
    }
}

/// Opens GeoParquet files and yields batches matching the read schema.
pub struct GeoParquetOpener {
    object_store: Arc<dyn ObjectStore>,
    /// The file columns the scan reads, in file order.
    read_schema: SchemaRef,
    batch_size: usize,
    /// The box a pushed-down spatial predicate. If present, the opener drops row groups whose own box misses it.
    query_box: Option<QueryBox>,
    /// The pushed-down filters over the table schema. The opener tests the
    /// row group statistics against it.
    predicate: Option<Arc<dyn PhysicalExpr>>,
    /// The table's file columns, without partition columns.
    logical_file_schema: SchemaRef,
    bbox_metrics: BboxMetrics,
    /// The expression adapter of the scan config. It maps each file.
    adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
}

impl GeoParquetOpener {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        object_store: Arc<dyn ObjectStore>,
        read_schema: SchemaRef,
        batch_size: usize,
        query_box: Option<QueryBox>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        logical_file_schema: SchemaRef,
        metrics: &ExecutionPlanMetricsSet,
        adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    ) -> Self {
        Self {
            object_store,
            read_schema,
            batch_size,
            query_box,
            predicate,
            logical_file_schema,
            bbox_metrics: BboxMetrics::new(metrics),
            adapter_factory,
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_task(
        object: ObjectMeta,
        object_store: Arc<dyn ObjectStore>,
        range: Option<FileRange>,
        read_schema: SchemaRef,
        batch_size: usize,
        query_box: Option<QueryBox>,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        logical_file_schema: SchemaRef,
        bbox_metrics: BboxMetrics,
        adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut builder = reader::stream_builder(object_store, &object).await?;
        // Full GeoArrow schema of this file (geometry decoded to native types),
        // and the `geo` metadata it came from. A plain Parquet file has none.
        let (file_schema, geo_meta) = reader::geo_schema(&builder)?;

        // Select only the columns the scan asked for, so the reader never
        // decodes a column nobody reads. A column this file lacks is skipped
        // here and null-filled by the adapter below.
        let mut indices: Vec<usize> = read_schema
            .fields()
            .iter()
            .filter_map(|field| file_schema.index_of(field.name()).ok())
            .collect();
        indices.sort_unstable();
        let mask = ProjectionMask::roots(builder.parquet_schema(), indices.iter().copied());
        // The schema the reader emits: the file's own fields, narrowed the same
        // way. `GeoParquetRecordBatchStream` requires exactly this.
        let read_file_schema: SchemaRef = Arc::new(file_schema.project(&indices)?);

        // Which row groups this opener reads. Starts as all of them; the
        // steps below only ever remove.
        let total = builder.metadata().num_row_groups();
        let mut keep: Vec<usize> = (0..total).collect();

        // DataFusion splits a large file into byte ranges, one per partition. A
        // range takes the row groups whose first page starts inside it, which is
        // the rule the plain Parquet reader uses too. Without this each
        // partition would read the whole file and the scan would return every
        // row once per partition.
        if let Some(range) = &range {
            keep.retain(|&index| {
                let column = builder.metadata().row_group(index).column(0);
                let offset = column
                    .dictionary_page_offset()
                    .unwrap_or_else(|| column.data_page_offset());
                range.contains(offset)
            });
        }

        // Drop the row groups whose min/max statistics cannot match the plain
        // column filters, as the plain Parquet reader does.
        let file_predicate = match &predicate {
            Some(predicate) => statistics_predicate(
                predicate,
                &logical_file_schema,
                builder.schema(),
                geo_meta.as_ref(),
                adapter_factory.as_ref(),
            ),
            None => None,
        };
        if let Some(file_predicate) = &file_predicate {
            let before = keep.len();
            keep = prune_by_statistics(
                Arc::clone(file_predicate),
                builder.schema(),
                builder.parquet_schema(),
                builder.metadata().row_groups(),
                keep,
            );
            bbox_metrics.pruned_statistics.add(before - keep.len());

            // An equality filter can drop more row groups by their bloom filters.
            let before = keep.len();
            keep = prune_by_bloom_filters(Arc::clone(file_predicate), &mut builder, keep).await;
            bbox_metrics.pruned_bloom_filter.add(before - keep.len());
        }

        // Drop the row groups whose own box misses the query box, before a byte
        // of data is read. Their boxes come from the file's `covering` metadata,
        // or are inferred from the coordinate columns of a native encoding.
        if let (Some(query_box), Some(geo_meta)) = (&query_box, &geo_meta) {
            match builder.intersecting_row_groups(query_box.rect, geo_meta, Some(&query_box.column))
            {
                Ok(hit) => {
                    let considered = keep.len();
                    keep.retain(|index| hit.contains(index));
                    bbox_metrics.record(considered, keep.len());
                }
                // A file that states no box for this column, or row groups with
                // no statistics. Reading it whole is slower and never wrong.
                Err(e) => tracing::debug!(
                    object = %object.location,
                    "GeoParquet bounding box pruning skipped: {e}"
                ),
            }
        }

        // The row groups the scan reads, for the row filter's estimates.
        let mut read_groups = Vec::with_capacity(keep.len());
        for index in &keep {
            read_groups.push(builder.metadata().row_group(*index).clone());
        }
        if keep.len() != total {
            builder = builder.with_row_groups(keep);
        }

        // Drop the rows that fail the box or a plain column filter, before the
        // other columns of those rows are decoded.
        let mut row_predicates: Vec<Box<dyn ArrowPredicate>> = Vec::new();
        if let Some(query_box) = &query_box
            && let Some(predicate) = BoxPredicate::try_new(
                query_box,
                geo_meta.as_ref(),
                builder.schema(),
                builder.parquet_schema(),
                bbox_metrics.rows_pruned_filter.clone(),
            )
        {
            row_predicates.push(Box::new(predicate));
        }
        if let Some(file_predicate) = file_predicate {
            for step in column_filter_steps(
                &file_predicate,
                builder.schema(),
                builder.parquet_schema(),
                &read_groups,
                &bbox_metrics.rows_pruned_filter,
            ) {
                row_predicates.push(Box::new(step));
            }
        }
        if !row_predicates.is_empty() {
            builder = builder.with_row_filter(RowFilter::new(row_predicates));
        }

        let parquet_stream = builder
            .with_projection(mask)
            .with_batch_size(batch_size)
            .build()
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        // `count(*)` selects no column. The GeoArrow wrapper cannot carry that:
        // it rebuilds every batch from its columns, and a batch with no column
        // states no row count. The plain Parquet stream keeps the count, and
        // with no column selected there is no geometry to decode anyway.
        let batches: BoxStream<'static, Result<RecordBatch>> = if indices.is_empty() {
            parquet_stream
                .map_err(|e| DataFusionError::External(Box::new(e)))
                .boxed()
        } else {
            // Wraps the raw Parquet stream to apply GeoArrow metadata and parse
            // geometry columns onto every emitted batch.
            GeoParquetRecordBatchStream::try_new(parquet_stream, read_file_schema.clone())
                .map_err(|e| DataFusionError::External(Box::new(e)))?
                .map_err(|e| DataFusionError::External(Box::new(e)))
                .boxed()
        };

        // Adapt the file's own fields onto the table's: cast a column whose type
        // this file states differently, and null-fill one it does not hold. The
        // column *selection* is already done, above and in the reader.
        let adapter =
            BatchAdapter::try_new(read_schema, &read_file_schema, adapter_factory.as_ref())?;

        let stream = batches
            .map(move |batch| {
                adapter.adapt_batch(&batch?).map_err(|e| {
                    DataFusionError::Execution(format!("Failed to adapt GeoParquet batch: {e}"))
                })
            })
            .boxed();

        Ok(stream)
    }
}

impl FileOpener for GeoParquetOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        let fut = Self::read_task(
            file.object_meta,
            self.object_store.clone(),
            file.range,
            self.read_schema.clone(),
            self.batch_size,
            self.query_box.clone(),
            self.predicate.clone(),
            Arc::clone(&self.logical_file_schema),
            self.bbox_metrics.clone(),
            Arc::clone(&self.adapter_factory),
        )
        .boxed();

        Ok(fut)
    }
}

/// The conjuncts of `predicate` that row group statistics can test in this file,
/// rewritten onto the file's own Parquet schema.
///
/// A conjunct is left out when it reads a geometry column, whose Parquet values
/// are encoded geometry and not coordinates, or a column the file schema lacks,
/// such as a partition column. A conjunct left out only keeps more row groups.
fn statistics_predicate(
    predicate: &Arc<dyn PhysicalExpr>,
    logical_file_schema: &SchemaRef,
    physical_file_schema: &SchemaRef,
    geo_meta: Option<&GeoParquetMetadata>,
    adapter_factory: &dyn PhysicalExprAdapterFactory,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut testable = Vec::new();
    for conjunct in split_conjunction(predicate) {
        if reads_only_plain_columns(conjunct, logical_file_schema, geo_meta) {
            testable.push(Arc::clone(conjunct));
        }
    }
    if testable.is_empty() {
        return None;
    }

    let rewriter = match adapter_factory.create(
        Arc::clone(logical_file_schema),
        Arc::clone(physical_file_schema),
    ) {
        Ok(rewriter) => rewriter,
        Err(e) => {
            tracing::debug!("GeoParquet statistics pruning skipped: {e}");
            return None;
        }
    };
    let mut rewritten = Vec::with_capacity(testable.len());
    for conjunct in testable {
        match rewriter.rewrite(conjunct) {
            Ok(expr) => rewritten.push(expr),
            Err(e) => tracing::debug!("GeoParquet statistics pruning skips a filter: {e}"),
        }
    }
    if rewritten.is_empty() {
        None
    } else {
        Some(conjunction(rewritten))
    }
}

/// True when every column `expr` reads is a non-geometry column of the file schema.
fn reads_only_plain_columns(
    expr: &Arc<dyn PhysicalExpr>,
    logical_file_schema: &Schema,
    geo_meta: Option<&GeoParquetMetadata>,
) -> bool {
    let columns = collect_columns(expr);
    if columns.is_empty() {
        return false;
    }
    for column in &columns {
        // The predicate indexes the table schema, whose file columns come first.
        let Some(field) = logical_file_schema.fields().get(column.index()) else {
            return false;
        };
        if field.name() != column.name() {
            return false;
        }
        if let Some(geo_meta) = geo_meta
            && geo_meta.columns.contains_key(column.name())
        {
            return false;
        }
    }
    true
}

/// The row groups of `keep` whose statistics may match `predicate`.
///
/// A row group without statistics for a column is kept. So is every row group
/// when the predicate cannot be built or evaluated.
fn prune_by_statistics(
    predicate: Arc<dyn PhysicalExpr>,
    arrow_schema: &SchemaRef,
    parquet_schema: &SchemaDescriptor,
    row_groups: &[RowGroupMetaData],
    keep: Vec<usize>,
) -> Vec<usize> {
    let Some(pruning) = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(arrow_schema))
        .build(predicate)
    else {
        return keep;
    };

    let mut kept_groups = Vec::with_capacity(keep.len());
    for &index in &keep {
        kept_groups.push(&row_groups[index]);
    }
    let statistics = RowGroupStatistics {
        arrow_schema,
        parquet_schema,
        row_groups: kept_groups,
    };

    match pruning.prune(&statistics) {
        Ok(may_match) => {
            let mut matched = Vec::with_capacity(keep.len());
            for (index, verdict) in keep.into_iter().zip(may_match) {
                if verdict {
                    matched.push(index);
                }
            }
            matched
        }
        Err(e) => {
            tracing::debug!("GeoParquet statistics pruning skipped: {e}");
            keep
        }
    }
}

/// Keep the row groups whose bloom filters can hold the values of the equality
/// and `IN` filters. A row group with no bloom filter, or one that fails to read, is kept.
async fn prune_by_bloom_filters(
    predicate: Arc<dyn PhysicalExpr>,
    builder: &mut GeoStreamBuilder,
    keep: Vec<usize>,
) -> Vec<usize> {
    let Some(pruning) = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(builder.schema()))
        .build(predicate)
    else {
        return keep;
    };
    let mut columns = Vec::new();
    for name in pruning.literal_columns() {
        if let Some((index, _)) = parquet_column(builder.parquet_schema(), pruning.schema(), &name)
        {
            let descriptor = builder.parquet_schema().column(index);
            columns.push((
                name,
                index,
                descriptor.physical_type(),
                descriptor.type_length(),
            ));
        }
    }
    if columns.is_empty() {
        return keep;
    }

    let mut matched = Vec::with_capacity(keep.len());
    for row_group in keep {
        let mut filters = BloomFilterStatistics::with_capacity(columns.len());
        for (name, index, physical_type, type_length) in &columns {
            match builder
                .get_row_group_column_bloom_filter(row_group, *index)
                .await
            {
                Ok(Some(filter)) => {
                    filters.insert(name.clone(), filter, *physical_type, *type_length)
                }
                Ok(None) => {}
                Err(e) => tracing::debug!("GeoParquet bloom filter skipped: {e}"),
            }
        }
        let may_match = match pruning.prune(&filters) {
            Ok(verdicts) => verdicts.first().copied().unwrap_or(true),
            Err(e) => {
                tracing::debug!("GeoParquet bloom filter pruning skipped: {e}");
                true
            }
        };
        if may_match {
            matched.push(row_group);
        }
    }
    matched
}

/// The min/max statistics of some row groups of one file, for a pruning predicate.
struct RowGroupStatistics<'a> {
    arrow_schema: &'a Schema,
    parquet_schema: &'a SchemaDescriptor,
    row_groups: Vec<&'a RowGroupMetaData>,
}

impl<'a> RowGroupStatistics<'a> {
    fn converter(&self, column: &Column) -> Option<StatisticsConverter<'a>> {
        let converter =
            StatisticsConverter::try_new(&column.name, self.arrow_schema, self.parquet_schema)
                .ok()?;
        Some(converter.with_missing_null_counts_as_zero(true))
    }
}

impl PruningStatistics for RowGroupStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?
            .row_group_mins(self.row_groups.iter().copied())
            .ok()
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?
            .row_group_maxes(self.row_groups.iter().copied())
            .ok()
    }

    fn num_containers(&self) -> usize {
        self.row_groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let counts = self
            .converter(column)?
            .row_group_null_counts(self.row_groups.iter().copied())
            .ok()?;
        Some(Arc::new(counts))
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let mut counts = Vec::with_capacity(self.row_groups.len());
        for row_group in &self.row_groups {
            counts.push(row_group.num_rows() as u64);
        }
        Some(Arc::new(UInt64Array::from(counts)))
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

/// The paths of the four box bounds of each row, in the Parquet schema.
struct BoxBounds {
    xmin: Vec<String>,
    ymin: Vec<String>,
    xmax: Vec<String>,
    ymax: Vec<String>,
}

impl BoxBounds {
    /// The bounds of a geometry column: its bbox covering columns, or the
    /// `x` and `y` leaves of a native point column. `None` for any other column.
    fn of(
        column: &str,
        arrow_schema: &Schema,
        geo_meta: Option<&GeoParquetMetadata>,
    ) -> Option<Self> {
        let covering = match geo_meta {
            Some(geo_meta) => match geo_meta.columns.get(column) {
                Some(column_meta) => column_meta.covering.as_ref(),
                None => None,
            },
            None => None,
        };
        if let Some(covering) = covering {
            let bbox = &covering.bbox;
            return Some(Self {
                xmin: bbox.xmin.clone(),
                ymin: bbox.ymin.clone(),
                xmax: bbox.xmax.clone(),
                ymax: bbox.ymax.clone(),
            });
        }
        let x = vec![column.to_string(), "x".to_string()];
        let y = vec![column.to_string(), "y".to_string()];
        if is_float_leaf(arrow_schema, &x) && is_float_leaf(arrow_schema, &y) {
            return Some(Self {
                xmin: x.clone(),
                ymin: y.clone(),
                xmax: x,
                ymax: y,
            });
        }
        None
    }

    fn paths(&self) -> [&Vec<String>; 4] {
        [&self.xmin, &self.ymin, &self.xmax, &self.ymax]
    }
}

/// True when `path` names a Float32 or Float64 field, through nested structs.
fn is_float_leaf(arrow_schema: &Schema, path: &[String]) -> bool {
    let Some((first, rest)) = path.split_first() else {
        return false;
    };
    let Ok(mut field) = arrow_schema.field_with_name(first) else {
        return false;
    };
    for part in rest {
        let DataType::Struct(children) = field.data_type() else {
            return false;
        };
        let Some((_, child)) = children.find(part) else {
            return false;
        };
        field = child.as_ref();
    }
    matches!(field.data_type(), DataType::Float32 | DataType::Float64)
}

/// The values at `path` in a decoded batch, as Float64, with the nulls of
/// every struct on the way folded in.
fn bound_values(batch: &RecordBatch, path: &[String]) -> std::result::Result<ArrayRef, ArrowError> {
    let Some((first, rest)) = path.split_first() else {
        return Err(missing_bound(path));
    };
    let mut array = match batch.column_by_name(first) {
        Some(array) => Arc::clone(array),
        None => return Err(missing_bound(path)),
    };
    let mut nulls = array.logical_nulls();
    for part in rest {
        let child = match array.as_struct_opt() {
            Some(parent) => parent.column_by_name(part).cloned(),
            None => None,
        };
        let Some(child) = child else {
            return Err(missing_bound(path));
        };
        nulls = NullBuffer::union(nulls.as_ref(), child.logical_nulls().as_ref());
        array = child;
    }
    let values = cast(&array, &DataType::Float64)?;
    let data = values.to_data().into_builder().nulls(nulls).build()?;
    Ok(arrow::array::make_array(data))
}

fn missing_bound(path: &[String]) -> ArrowError {
    ArrowError::ComputeError(format!("no box bound at {}", path.join(".")))
}

/// A row filter that keeps the rows whose own box overlaps the query box.
///
/// It reads only the box bounds: the `x` and `y` leaves of a native point
/// column, or the bbox covering columns of any other encoding, such as WKB.
/// A row whose box misses the query box cannot meet the predicate that states
/// the box, so dropping it is safe. The exact predicate still runs above the scan.
struct BoxPredicate {
    projection: ProjectionMask,
    bounds: BoxBounds,
    minx: f64,
    miny: f64,
    maxx: f64,
    maxy: f64,
    pruned: Count,
}

impl BoxPredicate {
    /// `None` when the box column has no bounds this filter can read.
    fn try_new(
        query_box: &QueryBox,
        geo_meta: Option<&GeoParquetMetadata>,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        pruned: Count,
    ) -> Option<Self> {
        let bounds = BoxBounds::of(&query_box.column, arrow_schema, geo_meta)?;
        let mut leaves = Vec::with_capacity(4);
        for path in bounds.paths() {
            if !is_float_leaf(arrow_schema, path) {
                return None;
            }
            let mut found = None;
            for (index, column) in parquet_schema.columns().iter().enumerate() {
                if column.path().parts() == path.as_slice() {
                    found = Some(index);
                }
            }
            leaves.push(found?);
        }
        leaves.sort_unstable();
        leaves.dedup();

        Some(Self {
            projection: ProjectionMask::leaves(parquet_schema, leaves),
            bounds,
            minx: query_box.rect.min().x,
            miny: query_box.rect.min().y,
            maxx: query_box.rect.max().x,
            maxy: query_box.rect.max().y,
            pruned,
        })
    }
}

impl ArrowPredicate for BoxPredicate {
    fn projection(&self) -> &ProjectionMask {
        &self.projection
    }

    fn evaluate(&mut self, batch: RecordBatch) -> std::result::Result<BooleanArray, ArrowError> {
        let xmin = bound_values(&batch, &self.bounds.xmin)?;
        let ymin = bound_values(&batch, &self.bounds.ymin)?;
        let xmax = bound_values(&batch, &self.bounds.xmax)?;
        let ymax = bound_values(&batch, &self.bounds.ymax)?;
        let xmin = xmin.as_primitive::<Float64Type>();
        let ymin = ymin.as_primitive::<Float64Type>();
        let xmax = xmax.as_primitive::<Float64Type>();
        let ymax = ymax.as_primitive::<Float64Type>();

        let mut keep = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let present = xmin.is_valid(row)
                && ymin.is_valid(row)
                && xmax.is_valid(row)
                && ymax.is_valid(row);
            let overlaps = present
                && xmax.value(row) >= self.minx
                && xmin.value(row) <= self.maxx
                && ymax.value(row) >= self.miny
                && ymin.value(row) <= self.maxy;
            keep.push(overlaps);
        }
        let keep = BooleanArray::from(keep);
        self.pruned.add(keep.len() - keep.true_count());
        Ok(keep)
    }
}

/// The row filter steps for the plain column filters.
///
/// parquet-rs decodes the columns of a later step only for the rows that the
/// earlier steps kept. The filter that drops the most rows for each byte it
/// decodes gets its own first step, when it keeps at most
/// [`MAX_FIRST_STEP_KEEP`] of the rows. All other filters run together in one
/// step after it.
fn column_filter_steps(
    file_predicate: &Arc<dyn PhysicalExpr>,
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
    row_groups: &[RowGroupMetaData],
    pruned: &Count,
) -> Vec<ExprPredicate> {
    let conjuncts = split_conjunction(file_predicate);
    let mut rows = 0u64;
    for row_group in row_groups {
        rows += u64::try_from(row_group.num_rows()).unwrap_or(0);
    }

    // The filter that drops the most rows for each byte it decodes.
    let mut best: Option<(usize, f64)> = None;
    if conjuncts.len() > 1 && rows > 0 {
        for (index, conjunct) in conjuncts.iter().enumerate() {
            let Ok(step) = ExprPredicate::try_new(
                Arc::clone(conjunct),
                arrow_schema,
                parquet_schema,
                pruned.clone(),
            ) else {
                continue;
            };
            let keep = estimate_keep_ratio(conjunct, arrow_schema, parquet_schema, row_groups);
            if keep > MAX_FIRST_STEP_KEEP {
                continue;
            }
            let bytes_per_row = projection_bytes(&step.projection, row_groups) as f64 / rows as f64;
            let gain = (1.0 - keep) / bytes_per_row.max(f64::MIN_POSITIVE);
            let better = match best {
                Some((_, best_gain)) => gain > best_gain,
                None => true,
            };
            if better {
                best = Some((index, gain));
            }
        }
    }

    let mut first = None;
    let mut rest = Vec::new();
    for (index, conjunct) in conjuncts.iter().enumerate() {
        let chosen = match best {
            Some((chosen, _)) => chosen == index,
            None => false,
        };
        if chosen {
            first = Some(Arc::clone(conjunct));
        } else {
            rest.push(Arc::clone(conjunct));
        }
    }

    let mut steps = Vec::with_capacity(2);
    let mut exprs = Vec::with_capacity(2);
    if let Some(first) = first {
        exprs.push(first);
    }
    if !rest.is_empty() {
        exprs.push(conjunction(rest));
    }
    for expr in exprs {
        match ExprPredicate::try_new(expr, arrow_schema, parquet_schema, pruned.clone()) {
            Ok(step) => steps.push(step),
            Err(e) => tracing::debug!("GeoParquet row filter skips column filters: {e}"),
        }
    }
    steps
}

/// A filter gets its own first step only when it keeps at most this share of
/// the rows. Otherwise its extra step costs more than it saves.
const MAX_FIRST_STEP_KEEP: f64 = 0.5;

/// The share of the rows of `row_groups` that `expr` keeps, estimated from
/// their min/max statistics with values spread evenly between the two.
///
/// Only `column <op> literal` with a range operator is estimated. Any other
/// filter, and `=`, answers 1.0: a flag such as `qc = 1` often keeps most
/// rows, and the statistics cannot tell.
fn estimate_keep_ratio(
    expr: &Arc<dyn PhysicalExpr>,
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
    row_groups: &[RowGroupMetaData],
) -> f64 {
    let Some((column, op, value)) = column_comparison(expr) else {
        return 1.0;
    };
    let Ok(converter) = StatisticsConverter::try_new(&column, arrow_schema, parquet_schema) else {
        return 1.0;
    };
    let (Ok(mins), Ok(maxs)) = (
        converter.row_group_mins(row_groups.iter()),
        converter.row_group_maxes(row_groups.iter()),
    ) else {
        return 1.0;
    };
    let (Some(mins), Some(maxs)) = (as_f64(&mins), as_f64(&maxs)) else {
        return 1.0;
    };

    let mut kept = 0.0;
    let mut total = 0.0;
    for (index, row_group) in row_groups.iter().enumerate() {
        let rows = row_group.num_rows() as f64;
        total += rows;
        if mins.is_null(index) || maxs.is_null(index) {
            kept += rows;
            continue;
        }
        let (min, max) = (mins.value(index), maxs.value(index));
        // The share of [min, max] below `value`.
        let below = if value <= min {
            0.0
        } else if value >= max {
            1.0
        } else {
            (value - min) / (max - min)
        };
        let share = match op {
            Operator::Lt | Operator::LtEq => below,
            Operator::Gt | Operator::GtEq => 1.0 - below,
            _ => 1.0,
        };
        kept += rows * share;
    }
    if total > 0.0 { kept / total } else { 1.0 }
}

/// `column <op> literal` as (column name, op with the column on the left,
/// literal as f64), through casts on the column. `None` for any other shape.
fn column_comparison(expr: &Arc<dyn PhysicalExpr>) -> Option<(String, Operator, f64)> {
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    let left = column_name(binary.left());
    let right = literal_f64(binary.right());
    if let (Some(column), Some(value)) = (left, right) {
        return Some((column, *binary.op(), value));
    }
    let left = literal_f64(binary.left())?;
    let right = column_name(binary.right())?;
    let swapped = binary.op().swap()?;
    Some((right, swapped, left))
}

fn column_name(expr: &Arc<dyn PhysicalExpr>) -> Option<String> {
    if let Some(column) = expr.downcast_ref::<ColumnExpr>() {
        return Some(column.name().to_string());
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        return column_name(cast.expr());
    }
    None
}

fn literal_f64(expr: &Arc<dyn PhysicalExpr>) -> Option<f64> {
    let literal = expr.downcast_ref::<Literal>()?;
    let value = literal.value();
    if value.is_null() {
        return None;
    }
    let array = value.to_array().ok()?;
    let values = as_f64(&array)?;
    if values.is_null(0) {
        return None;
    }
    Some(values.value(0))
}

/// Numbers, timestamps and dates as Float64, so min, max and literal compare.
fn as_f64(array: &ArrayRef) -> Option<arrow::array::Float64Array> {
    let numeric = match array.data_type() {
        DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64 => {
            cast(array, &DataType::Int64).ok()?
        }
        _ => Arc::clone(array),
    };
    let values = cast(&numeric, &DataType::Float64).ok()?;
    Some(values.as_primitive::<Float64Type>().clone())
}

/// The compressed bytes of the leaves in `projection`, over all row groups.
fn projection_bytes(projection: &ProjectionMask, row_groups: &[RowGroupMetaData]) -> u64 {
    let mut bytes = 0u64;
    for row_group in row_groups {
        for (leaf, column) in row_group.columns().iter().enumerate() {
            if projection.leaf_included(leaf) {
                bytes += u64::try_from(column.compressed_size()).unwrap_or(0);
            }
        }
    }
    bytes
}

/// A row filter that evaluates the plain column filters on their own columns.
struct ExprPredicate {
    projection: ProjectionMask,
    /// The filters, with their columns renumbered onto the projected batch.
    expr: Arc<dyn PhysicalExpr>,
    pruned: Count,
}

impl ExprPredicate {
    /// `expr` reads the file's own Arrow schema, as [`statistics_predicate`] returns it.
    fn try_new(
        expr: Arc<dyn PhysicalExpr>,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        pruned: Count,
    ) -> Result<Self> {
        let mut roots = Vec::new();
        for column in collect_columns(&expr) {
            roots.push(arrow_schema.index_of(column.name())?);
        }
        roots.sort_unstable();
        roots.dedup();
        // The decoded batch holds these columns in file order.
        let projected = arrow_schema.project(&roots)?;
        let expr = reassign_expr_columns(expr, &projected)?;
        Ok(Self {
            projection: ProjectionMask::roots(parquet_schema, roots),
            expr,
            pruned,
        })
    }
}

impl ArrowPredicate for ExprPredicate {
    fn projection(&self) -> &ProjectionMask {
        &self.projection
    }

    fn evaluate(&mut self, batch: RecordBatch) -> std::result::Result<BooleanArray, ArrowError> {
        let rows = batch.num_rows();
        let array = match self.expr.evaluate(&batch) {
            Ok(value) => value.into_array(rows),
            Err(e) => Err(e),
        };
        let array = match array {
            Ok(array) => array,
            Err(e) => return Err(ArrowError::ExternalError(Box::new(e))),
        };
        let Some(mask) = array.as_boolean_opt() else {
            return Err(ArrowError::ComputeError(
                "a row filter did not return booleans".to_string(),
            ));
        };
        // A null verdict drops the row, as a WHERE clause does.
        let keep = if mask.null_count() > 0 {
            prep_null_mask_filter(mask)
        } else {
            mask.clone()
        };
        self.pruned.add(rows - keep.true_count());
        Ok(keep)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::Field;
    use datafusion::physical_expr::expressions::lit;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};

    /// One row group: `time` runs 0 to 99, `flag` is 1 on every row.
    fn file() -> ArrowReaderMetadata {
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Int64, false),
            Field::new("flag", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..100)),
                Arc::new(Int64Array::from_iter_values(std::iter::repeat_n(1, 100))),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        ArrowReaderMetadata::load(&bytes::Bytes::from(bytes), ArrowReaderOptions::new()).unwrap()
    }

    fn compare(column: &str, index: usize, op: Operator, value: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(ColumnExpr::new(column, index)),
            op,
            lit(value),
        ))
    }

    fn keep_ratio(meta: &ArrowReaderMetadata, expr: &Arc<dyn PhysicalExpr>) -> f64 {
        estimate_keep_ratio(
            expr,
            meta.schema(),
            meta.parquet_schema(),
            meta.metadata().row_groups(),
        )
    }

    #[test]
    fn a_range_filter_keeps_its_share_of_the_min_max_span() {
        let meta = file();
        let below = keep_ratio(&meta, &compare("time", 0, Operator::Lt, 25));
        assert!((below - 25.0 / 99.0).abs() < 1e-9, "{below}");
        let above = keep_ratio(&meta, &compare("time", 0, Operator::GtEq, 25));
        assert!((above - 74.0 / 99.0).abs() < 1e-9, "{above}");
        assert_eq!(
            keep_ratio(&meta, &compare("time", 0, Operator::Lt, 500)),
            1.0
        );
    }

    #[test]
    fn a_literal_on_the_left_reads_as_the_mirrored_filter() {
        let meta = file();
        let mirrored: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            lit(25i64),
            Operator::Gt,
            Arc::new(ColumnExpr::new("time", 0)),
        ));
        let direct = keep_ratio(&meta, &compare("time", 0, Operator::Lt, 25));
        assert_eq!(keep_ratio(&meta, &mirrored), direct);
    }

    #[test]
    fn an_equality_filter_is_not_estimated() {
        let meta = file();
        assert_eq!(keep_ratio(&meta, &compare("flag", 1, Operator::Eq, 1)), 1.0);
    }

    fn steps(meta: &ArrowReaderMetadata, expr: Arc<dyn PhysicalExpr>) -> Vec<ExprPredicate> {
        column_filter_steps(
            &expr,
            meta.schema(),
            meta.parquet_schema(),
            meta.metadata().row_groups(),
            &Count::new(),
        )
    }

    #[test]
    fn a_selective_range_filter_gets_its_own_first_step() {
        let meta = file();
        let expr = conjunction(vec![
            compare("flag", 1, Operator::Eq, 1),
            compare("time", 0, Operator::Lt, 25),
        ]);
        let steps = steps(&meta, expr);
        assert_eq!(steps.len(), 2);
        assert!(steps[0].projection.leaf_included(0), "time runs first");
        assert!(!steps[0].projection.leaf_included(1));
        assert!(steps[1].projection.leaf_included(1), "flag follows");
    }

    #[test]
    fn filters_that_keep_most_rows_stay_one_step() {
        let meta = file();
        let expr = conjunction(vec![
            compare("time", 0, Operator::Lt, 90),
            compare("flag", 1, Operator::Eq, 1),
        ]);
        assert_eq!(steps(&meta, expr).len(), 1);
    }
}
