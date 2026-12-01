//! The DataFusion [`FileSource`] and [`FileOpener`] for Atlas collections.
//!
//! Every partition walks the plan's collections in one order and shares the
//! datasets of the collection at hand through [`CollectionQueues`], instead
//! of splitting a collection by byte range.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use datafusion::{
    common::plan_err,
    config::ConfigOptions,
    datasource::{
        listing::PartitionedFile,
        physical_plan::{FileOpenFuture, FileOpener, FileScanConfig, FileSource},
        table_schema::TableSchema,
    },
    error::Result,
    physical_expr::{PhysicalExpr, conjunction, projection::ProjectionExprs},
    physical_plan::{
        filter_pushdown::{FilterPushdownPropagation, PushedDown},
        metrics::ExecutionPlanMetricsSet,
    },
};
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use futures::{FutureExt, StreamExt, TryStreamExt};
use object_store::{ObjectMeta, ObjectStore};
use tokio_util::sync::CancellationToken;

use beacon_datafusion_ext::expr_adapter::{ExprAdapterOpener, scan_adapter_factory};
use beacon_datafusion_ext::type_widening::{ArrowTypeWideningStrategy, DefaultArrowTypeWidening};

use crate::{
    error::external,
    metrics::AtlasScanMetrics,
    scan::{CollectionQueues, ScanSpec},
};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_plan::apply_expression_roots;

/// DataFusion [`FileSource`] for Atlas collections.
#[derive(Debug, Clone)]
pub struct AtlasSource {
    table_schema: TableSchema,
    execution_plan_metrics: ExecutionPlanMetricsSet,
    predicate: Option<Arc<dyn PhysicalExpr>>,
    read_dimensions: Option<Vec<String>>,
    /// Skip a dataset whose columns fit no one grid, instead of failing.
    skip_unbroadcastable: bool,
    /// The user declared the table's columns, so a scan may read all of them.
    declared_columns: bool,
    /// The projection the scan pushed down, split into the columns to read
    /// and the rest, which `ProjectionOpener` applies above the adapter.
    projection: SplitProjection,
    /// The scan's walk over its collections, shared by every partition.
    queues: Arc<CollectionQueues>,
    /// The rule that merged the table schema. It decides which casts read
    /// null when the scan config holds no adapter. The format sets it from the
    /// session when it plans.
    type_widening: Arc<dyn ArrowTypeWideningStrategy>,
    /// The query's token. The format sets it from the session when it plans;
    /// until then it is one that never fires.
    cancel: CancellationToken,
}

impl AtlasSource {
    pub fn new(read_dimensions: Option<Vec<String>>, table_schema: TableSchema) -> Self {
        Self {
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            execution_plan_metrics: ExecutionPlanMetricsSet::new(),
            predicate: None,
            read_dimensions,
            skip_unbroadcastable: false,
            declared_columns: false,
            queues: Arc::new(CollectionQueues::new()),
            type_widening: Arc::new(DefaultArrowTypeWidening::new()),
            cancel: CancellationToken::new(),
        }
    }

    /// The same source, skipping the datasets that cannot broadcast when `skip`.
    pub fn with_skip_unbroadcastable(mut self, skip: bool) -> Self {
        self.skip_unbroadcastable = skip;
        self
    }

    /// The same source, allowed to read every column when `declared`.
    ///
    /// A declared column list is a subset the user chose, so it names a grid.
    pub fn with_declared_columns(mut self, declared: bool) -> Self {
        self.declared_columns = declared;
        self
    }

    /// The same source, with the merge rule of the session.
    pub fn with_type_widening(mut self, strategy: Arc<dyn ArrowTypeWideningStrategy>) -> Self {
        self.type_widening = strategy;
        self
    }

    /// The same source, stopped by `cancel`.
    ///
    /// Every stage reads through the token and stops with an error when it fires.
    pub fn with_cancellation(mut self, cancel: CancellationToken) -> Self {
        self.cancel = cancel;
        self
    }

    /// Carry a projection the scan pushed down.
    ///
    /// Needed because the format rebuilds the source in `create_physical_plan`.
    pub fn with_projection(mut self, projection: Option<ProjectionExprs>) -> Self {
        self.projection = match projection {
            Some(projection) => SplitProjection::new(self.table_schema.file_schema(), &projection),
            None => SplitProjection::unprojected(&self.table_schema),
        };
        self
    }

    /// Refuse a scan that does not select a subset of the table's columns, as
    /// BBF does. A dataset flattens on the dimensions of the columns read, so
    /// every column and no column both name no grid. A table with declared
    /// columns may read all of them.
    pub fn require_projection(&self) -> Result<()> {
        let selected = self.projection.file_indices.len();
        let every_column = selected >= self.table_schema.file_schema().fields().len();
        if selected == 0 || (every_column && !self.declared_columns) {
            return plan_err!("{PROJECTION_REQUIRED}");
        }
        Ok(())
    }
}

const PROJECTION_REQUIRED: &str = "Atlas scan needs a column list. SELECT * and count(*) are not \
    allowed. The reader flattens n-dimensional columns on the dimensions of the selected columns. \
    SELECT * is allowed on an external table with declared columns.";

impl FileSource for AtlasSource {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>,
    ) -> datafusion::error::Result<TreeNodeRecursion> {
        apply_expression_roots(self.predicate.iter().chain(self.projection.source.iter().map(|p| &p.expr)), f)
    }

    /// The opener of one partition: the atlas opener, wrapped so every batch
    /// is mapped onto the scan's schema, then projected. It checks the column
    /// list again, for a projection pushed down after planning.
    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        partition: usize,
    ) -> Result<Arc<dyn FileOpener>> {
        self.require_projection()?;
        let file_schema = self.table_schema.file_schema();
        // The columns the scan reads, in table order. `ProjectionOpener`
        // derives its input schema the same way, so the two agree.
        let read_schema = Arc::new(file_schema.project(&self.projection.file_indices)?);
        let spec = ScanSpec::new(
            Arc::clone(&read_schema),
            self.read_dimensions.clone(),
            self.predicate.clone(),
            self.cancel.clone(),
        )?
        .with_skip_unbroadcastable(self.skip_unbroadcastable);
        let raw: Arc<dyn FileOpener> = Arc::new(AtlasOpener {
            object_store,
            collections: walk_order(base_config),
            spec: Arc::new(spec),
            scan_metrics: AtlasScanMetrics::new(&self.execution_plan_metrics, partition),
            queues: Arc::clone(&self.queues),
            joined: Arc::new(AtomicBool::new(false)),
        });
        let factory = scan_adapter_factory(base_config, self.type_widening.as_ref());
        let adapting = ExprAdapterOpener::wrap(raw, read_schema, factory);
        ProjectionOpener::try_new(self.projection.clone(), adapting, file_schema)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    /// A batch is one stored chunk, sized by the writer. The scan has no say.
    fn with_batch_size(&self, _batch_size: usize) -> Arc<dyn FileSource> {
        Arc::new(self.clone())
    }

    /// A container is one unit; a byte range of it names nothing a reader can
    /// open. The format deals collections to partitions itself, and the plan's
    /// groups stand as dealt.
    fn supports_repartitioning(&self) -> bool {
        false
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.execution_plan_metrics
    }

    fn file_type(&self) -> &str {
        "atlas"
    }

    fn projection(&self) -> Option<&ProjectionExprs> {
        Some(&self.projection.source)
    }

    fn try_pushdown_projection(
        &self,
        projection: &ProjectionExprs,
    ) -> Result<Option<Arc<dyn FileSource>>> {
        let merged = self.projection.source.try_merge(projection)?;
        Ok(Some(Arc::new(Self {
            projection: SplitProjection::new(self.table_schema.file_schema(), &merged),
            ..self.clone()
        })))
    }

    /// Take the filters as a hint, and leave them above the scan. The scan
    /// only skips whole datasets with them, so `PushedDown::No` says the
    /// filter above still decides each row.
    fn try_pushdown_filters(
        &self,
        filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn FileSource>>> {
        let predicate = match self.predicate.clone() {
            Some(existing) => conjunction(std::iter::once(existing).chain(filters.clone())),
            None => conjunction(filters.clone()),
        };

        let source = Self {
            predicate: Some(predicate),
            ..self.clone()
        };

        Ok(FilterPushdownPropagation::with_parent_pushdown_result(vec![
            PushedDown::No;
            filters.len()
        ])
        .with_updated_node(Arc::new(source)))
    }
}

/// Every collection in the plan's groups, once each, in path order.
fn walk_order(config: &FileScanConfig) -> Arc<[ObjectMeta]> {
    let mut collections: Vec<ObjectMeta> = config
        .file_groups
        .iter()
        .flat_map(|group| group.files())
        .map(|file| file.object_meta.clone())
        .collect();
    collections.sort_by(|a, b| a.location.cmp(&b.location));
    collections.dedup_by(|a, b| a.location == b.location);
    collections.into()
}

/// One partition's opener: it joins the scan's walk over every collection,
/// and streams batches each under its dataset's own columns. Every field is
/// a handle, cheap to clone into the stream it returns.
#[derive(Clone)]
pub struct AtlasOpener {
    pub object_store: Arc<dyn ObjectStore>,
    /// Every collection of the scan, in the order the walk reads them.
    pub collections: Arc<[ObjectMeta]>,
    /// What the scan reads.
    pub spec: Arc<ScanSpec>,
    pub scan_metrics: AtlasScanMetrics,
    /// The scan's walk over its collections, shared by every partition.
    pub queues: Arc<CollectionQueues>,
    /// Set once this partition has joined the walk.
    pub joined: Arc<AtomicBool>,
}

impl FileOpener for AtlasOpener {
    /// The partition's first file joins the walk, which reads every
    /// collection in turn. Its later files stream nothing.
    ///
    /// DataFusion may hand a file to any partition, so the file does not
    /// choose the collection: every partition reads the collection at hand.
    fn open(&self, _file: PartitionedFile) -> Result<FileOpenFuture> {
        if self.joined.swap(true, Ordering::AcqRel) {
            return Ok(futures::future::ready(Ok(futures::stream::empty().boxed())).boxed());
        }
        let stream = self.queues.open(
            Arc::clone(&self.object_store),
            Arc::clone(&self.collections),
            Arc::clone(&self.spec),
            self.scan_metrics.clone(),
        );
        Ok(futures::future::ready(Ok(stream.map_err(external).boxed())).boxed())
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{Array, ArrayRef, RecordBatch};
    use arrow::datatypes::SchemaRef;
    use beacon_datafusion_ext::nd::{decode_nd_record_batch, encoded_schema};
    use beacon_datafusion_ext::type_widening::{ArrowTypeWidening, DefaultArrowTypeWidening};
    use beacon_nd_execution::NdRecordBatchExt;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Column as ColumnExpr, Literal};
    use datafusion::physical_plan::PhysicalExpr;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::scalar::ScalarValue;
    use futures::TryStreamExt;
    use std::path::Path;

    use super::*;
    use crate::{schema, test_support};

    fn column<'a>(batch: &'a RecordBatch, name: &str) -> &'a ArrayRef {
        batch
            .column_by_name(name)
            .unwrap_or_else(|| panic!("no column {name}"))
    }

    /// A wrapped opener over a fixture, with the schema its batches carry
    /// and the metrics its reads count on.
    struct Fixture {
        opener: Arc<dyn FileOpener>,
        file: PartitionedFile,
        schema: SchemaRef,
        metrics: AtlasScanMetrics,
    }

    /// An opener over a fixture, built the way `AtlasSource` builds one: the
    /// atlas opener under the adapting opener.
    async fn opener(dir: &Path, predicate: Option<Arc<dyn PhysicalExpr>>) -> Fixture {
        let atlas = test_support::open(dir).await;
        let logical_schema = schema::collection_arrow_schema(
            &atlas.footer().collection_schema(),
            &ArrowTypeWidening::default_extension(),
        )
        .unwrap();
        let schema = Arc::new(encoded_schema(&logical_schema));
        let spec = ScanSpec::new(
            Arc::clone(&schema),
            None,
            predicate,
            CancellationToken::new(),
        )
        .unwrap();
        let (store, marker) = test_support::store_and_marker(dir);
        let metrics = AtlasScanMetrics::new(&ExecutionPlanMetricsSet::new(), 0);
        let raw: Arc<dyn FileOpener> = Arc::new(AtlasOpener {
            object_store: store,
            collections: Arc::from(vec![marker.clone()]),
            spec: Arc::new(spec),
            scan_metrics: metrics.clone(),
            queues: Arc::new(CollectionQueues::new()),
            joined: Arc::new(AtomicBool::new(false)),
        });
        let opener = ExprAdapterOpener::wrap(
            raw,
            Arc::clone(&schema),
            DefaultArrowTypeWidening::new().physical_expr_adapter_factory(),
        );
        Fixture {
            opener,
            file: PartitionedFile::from(marker),
            schema,
            metrics,
        }
    }

    async fn stream(fixture: &Fixture) -> Vec<RecordBatch> {
        fixture
            .opener
            .open(fixture.file.clone())
            .unwrap()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap()
    }

    /// One encoded batch per dataset, in write order, each on the scan's own
    /// schema.
    #[tokio::test]
    async fn the_opener_streams_one_encoded_batch_per_dataset() {
        let tmp = tempfile::tempdir().unwrap();
        test_support::two_datasets(tmp.path()).await;
        let fixture = opener(tmp.path(), None).await;

        let batches = stream(&fixture).await;

        assert_eq!(batches.len(), 2);
        for batch in &batches {
            assert_eq!(batch.schema(), fixture.schema, "the scan's schema");
        }
        let rows: Vec<usize> = batches
            .iter()
            .map(|batch| decode_nd_record_batch(batch).unwrap().num_rows())
            .collect();
        assert_eq!(rows, vec![4, 3], "winter, then summer");
        assert_eq!(fixture.metrics.datasets_scanned.value(), 2);
    }

    /// A partition joins the walk on its first file. Its later files stream
    /// nothing, so no dataset is read twice.
    #[tokio::test]
    async fn a_second_file_of_a_partition_streams_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        test_support::two_datasets(tmp.path()).await;
        let fixture = opener(tmp.path(), None).await;

        let first = stream(&fixture).await;
        let second = stream(&fixture).await;

        assert_eq!(first.len(), 2);
        assert!(second.is_empty());
        assert_eq!(fixture.metrics.datasets_scanned.value(), 2);
    }

    /// The deletion mask hides a dataset from the scan, though not from the
    /// schema.
    #[tokio::test]
    async fn a_deleted_dataset_is_not_streamed() {
        let tmp = tempfile::tempdir().unwrap();
        test_support::two_datasets(tmp.path()).await;
        test_support::open(tmp.path())
            .await
            .delete_dataset("winter")
            .await
            .unwrap();
        let fixture = opener(tmp.path(), None).await;

        let batches = stream(&fixture).await;

        assert_eq!(batches.len(), 1);
        let summer = decode_nd_record_batch(&batches[0])
            .unwrap()
            .materialize()
            .unwrap();
        assert_eq!(summer.num_rows(), 3);
        assert_eq!(
            column(&summer, "cycle").null_count(),
            3,
            "winter's column, summer's nulls"
        );
    }

    /// A predicate the statistics can judge skips the datasets it rules out
    /// before any of them is read.
    #[tokio::test]
    async fn a_predicate_prunes_datasets_before_the_read() {
        let tmp = tempfile::tempdir().unwrap();
        test_support::ranged(tmp.path(), 10).await;
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(ColumnExpr::new("temperature", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Float32(Some(45.0)))),
        ));
        let fixture = opener(tmp.path(), Some(predicate)).await;

        let batches = stream(&fixture).await;

        assert_eq!(batches.len(), 5, "d5 to d9 reach past 45");
        assert_eq!(fixture.metrics.datasets_pruned.value(), 5);
        assert_eq!(fixture.metrics.datasets_scanned.value(), 5);
    }
}
