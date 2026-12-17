//! [`FileOpener`] that streams a single GeoParquet file as Arrow
//! [`RecordBatch`]es with geometry columns decoded to native GeoArrow.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use beacon_type_widening::expr_adapter::BatchAdapter;
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::{
    datasource::{
        listing::{FileRange, PartitionedFile},
        physical_plan::{FileOpenFuture, FileOpener},
    },
    error::{DataFusionError, Result},
    physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder},
};
use futures::{FutureExt, StreamExt, TryStreamExt, stream::BoxStream};
use geoparquet::reader::GeoParquetReaderBuilder;
use object_store::{ObjectMeta, ObjectStore};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{ArrowPredicate, RowFilter};

use crate::datafusion::bbox::QueryBox;
use crate::datafusion::decode::GeoArrowBatches;
use crate::datafusion::filters::{ScanFilters, file_filters};
use crate::datafusion::pruning::{prune_by_bloom_filters, prune_by_statistics};
use crate::datafusion::reader::{GeoParquetFileCache, ReadAhead, ViewTypes};
use crate::datafusion::row_filter::{BoxPredicate, column_filter_steps};
use beacon_datafusion_ext::prefetch::{PrefetchOptions, PrefetchPlan, byte_range};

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
    /// The pushed-down filters. The opener prunes row groups with all of
    /// them, and filters rows with them when the row filter is on.
    filters: ScanFilters,
    /// True when the opener loads the page index of each file.
    page_index: bool,
    /// The read-ahead of each file, or `None` for no read-ahead.
    read_ahead: Option<PrefetchOptions>,
    /// The table's file columns, without partition columns.
    logical_file_schema: SchemaRef,
    bbox_metrics: BboxMetrics,
    /// The expression adapter of the scan config. It maps each file.
    adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    /// The decoded footers of the engine that runs the scan.
    file_cache: Arc<GeoParquetFileCache>,
    /// The string and binary columns that read as view types.
    view_types: ViewTypes,
}

impl GeoParquetOpener {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        object_store: Arc<dyn ObjectStore>,
        read_schema: SchemaRef,
        batch_size: usize,
        query_box: Option<QueryBox>,
        filters: ScanFilters,
        logical_file_schema: SchemaRef,
        metrics: &ExecutionPlanMetricsSet,
        adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
        file_cache: Arc<GeoParquetFileCache>,
        view_types: ViewTypes,
    ) -> Self {
        Self {
            object_store,
            read_schema,
            batch_size,
            query_box,
            filters,
            page_index: false,
            read_ahead: None,
            logical_file_schema,
            bbox_metrics: BboxMetrics::new(metrics),
            adapter_factory,
            file_cache,
            view_types,
        }
    }

    /// The same opener, with the page index on or off.
    pub(crate) fn with_page_index(mut self, page_index: bool) -> Self {
        self.page_index = page_index;
        self
    }

    /// The same opener, with the read-ahead of the table.
    pub(crate) fn with_read_ahead(mut self, read_ahead: Option<PrefetchOptions>) -> Self {
        self.read_ahead = read_ahead;
        self
    }

    #[allow(clippy::too_many_arguments)]
    async fn read_task(
        object: ObjectMeta,
        object_store: Arc<dyn ObjectStore>,
        range: Option<FileRange>,
        read_schema: SchemaRef,
        batch_size: usize,
        query_box: Option<QueryBox>,
        filters: ScanFilters,
        page_index: bool,
        read_ahead: Option<PrefetchOptions>,
        logical_file_schema: SchemaRef,
        bbox_metrics: BboxMetrics,
        adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
        file_cache: Arc<GeoParquetFileCache>,
        view_types: ViewTypes,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        // The file's footer, decoded once and shared by every partition of the
        // scan. With the page index, parquet-rs reads only the pages that hold
        // the rows the row filter keeps.
        let file = if page_index {
            file_cache
                .open_file_with_page_index(Arc::clone(&object_store), object.clone(), view_types)
                .await?
        } else {
            file_cache
                .open_file(Arc::clone(&object_store), object.clone(), view_types)
                .await?
        };
        // The opener sets the row groups of the plan once it pruned them.
        let plan = PrefetchPlan::new();
        let mut file_read_ahead = None;
        if let Some(options) = read_ahead {
            file_read_ahead = Some(ReadAhead {
                range: byte_range(range.as_ref()),
                plan: plan.clone(),
                options,
            });
        }
        let mut builder = file.stream_builder(object_store, &object, file_read_ahead);
        // Full GeoArrow schema of this file (geometry decoded to native types),
        // and the `geo` metadata it came from. A plain Parquet file has none.
        let file_schema = Arc::clone(file.schema());
        let geo_meta = file.geo().cloned();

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
        // way. `GeoArrowBatches` requires exactly this.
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

        // The plain column filters, rewritten onto this file. An exact filter
        // that cannot apply to this file fails the scan.
        let file_filters = file_filters(
            &filters,
            &logical_file_schema,
            builder.schema(),
            geo_meta.as_ref(),
            adapter_factory.as_ref(),
        )?;
        if file_filters.matches_nothing {
            keep.clear();
        }
        let file_predicate = file_filters.predicate;

        // Drop the row groups whose min/max statistics cannot match the plain
        // column filters, as the plain Parquet reader does.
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

        // The row groups the scan reads, for the read-ahead and the row filter's estimates.
        plan.set(keep.clone());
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
        if filters.row_filter
            && let Some(query_box) = &query_box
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
        if filters.row_filter
            && let Some(file_predicate) = file_predicate
        {
            for step in column_filter_steps(
                &file_predicate,
                builder.schema(),
                builder.parquet_schema(),
                &read_groups,
                &bbox_metrics.rows_pruned_filter,
                file_filters.strict,
            )? {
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

        // `count(*)` selects no column. The plain Parquet stream keeps the row
        // count, and with no column selected there is no geometry to decode.
        let batches: BoxStream<'static, Result<RecordBatch>> = if indices.is_empty() {
            parquet_stream
                .map_err(|e| DataFusionError::External(Box::new(e)))
                .boxed()
        } else {
            // Decodes the geometry columns of every batch to native GeoArrow.
            GeoArrowBatches::new(parquet_stream, read_file_schema.clone()).boxed()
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
            self.filters.clone(),
            self.page_index,
            self.read_ahead,
            Arc::clone(&self.logical_file_schema),
            self.bbox_metrics.clone(),
            Arc::clone(&self.adapter_factory),
            Arc::clone(&self.file_cache),
            self.view_types,
        )
        .boxed();

        Ok(fut)
    }
}
