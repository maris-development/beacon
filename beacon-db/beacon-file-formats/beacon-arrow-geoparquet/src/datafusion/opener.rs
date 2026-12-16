//! [`FileOpener`] that streams a single GeoParquet file as Arrow
//! [`RecordBatch`]es with geometry columns decoded to native GeoArrow.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, UInt64Array};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use beacon_type_widening::expr_adapter::BatchAdapter;
use datafusion::common::{Column, ScalarValue};
use datafusion::physical_expr::utils::{collect_columns, split_conjunction};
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

        if keep.len() != total {
            builder = builder.with_row_groups(keep);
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
