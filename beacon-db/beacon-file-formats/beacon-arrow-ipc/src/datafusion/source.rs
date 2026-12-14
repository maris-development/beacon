//! [`FileSource`] for Arrow IPC, adapting each file to the merged schema.
//!
//! DataFusion's own `ArrowSource` reads a file with the file's own schema and
//! passes the batches on unchanged. That holds for a collection whose files
//! agree. It fails for one whose files do not: the scan reports the merged
//! schema and then produces a batch that does not carry it.
//!
//! This source keeps every other decision of `ArrowSource` and adds one step.
//! It wraps the reader in [`ExprAdapterOpener`], which maps a file's columns
//! onto the schema the scan reports with the expression adapter of the scan
//! config.

use std::sync::Arc;

use arrow::array::RecordBatch;
use beacon_type_widening::expr_adapter::{ExprAdapterOpener, scan_adapter_factory};
use beacon_type_widening::{ArrowTypeWideningStrategy, DefaultArrowTypeWidening};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::FileOpenFuture;
use datafusion::datasource::physical_plan::{
    ArrowOpener, FileGroupPartitioner, FileOpener, FileScanConfig, FileSource,
};
use datafusion::datasource::table_schema::TableSchema;
use datafusion::error::Result;
use datafusion::physical_expr::LexOrdering;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::physical_plan::apply_expression_roots;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_datasource::projection::{ProjectionOpener, SplitProjection};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::ObjectStore;
use object_store::path::Path;
use object_store::{GetOptions, GetRange};

/// Which Arrow IPC container a collection holds.
///
/// The file container carries a footer, so a reader can address its record
/// batches and a scan can split one file across partitions. The stream
/// container carries none, so it reads from the front, once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpcContainer {
    /// The IPC *file* container: magic, then blocks, then a footer.
    File,
    /// The IPC *stream* container: a schema message, then messages.
    Stream,
}

/// The first six bytes of an IPC *file* container.
const ARROW_FILE_MAGIC: &[u8; 6] = b"ARROW1";

/// Which container `location` holds.
///
/// The file container opens with a magic string. Everything else is read as the
/// stream container, which opens with a schema message.
pub(crate) async fn read_container(
    store: &Arc<dyn ObjectStore>,
    location: &Path,
) -> Result<IpcContainer> {
    let options = GetOptions {
        range: Some(GetRange::Bounded(0..ARROW_FILE_MAGIC.len() as u64)),
        ..Default::default()
    };
    let bytes = store.get_opts(location, options).await?.bytes().await?;
    if bytes.len() >= ARROW_FILE_MAGIC.len() && &bytes[..ARROW_FILE_MAGIC.len()] == ARROW_FILE_MAGIC
    {
        Ok(IpcContainer::File)
    } else {
        Ok(IpcContainer::Stream)
    }
}

/// Opens each file with the reader of the container that file holds.
///
/// The cost is one read of six bytes for each file part.
struct ContainerOpener {
    object_store: Arc<dyn ObjectStore>,
}

impl FileOpener for ContainerOpener {
    fn open(&self, file: PartitionedFile) -> Result<FileOpenFuture> {
        Ok(Box::pin(open_by_container(
            Arc::clone(&self.object_store),
            file,
        )))
    }
}

/// The batches of `file`, read with the reader of its container.
async fn open_by_container(
    store: Arc<dyn ObjectStore>,
    mut file: PartitionedFile,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    match read_container(&store, &file.object_meta.location).await? {
        IpcContainer::File => ArrowOpener::new_file_opener(store, None).open(file)?.await,
        IpcContainer::Stream => {
            // A scan splits a stream file only when it planned for the file
            // container. The part at offset 0 reads the whole file, and each
            // other part reads nothing.
            if let Some(range) = &file.range {
                if range.start != 0 {
                    return Ok(futures::stream::empty().boxed());
                }
                file.range = None;
            }
            ArrowOpener::new_stream_file_opener(store, None)
                .open(file)?
                .await
        }
    }
}

/// A [`FileSource`] that reads Arrow IPC and produces the merged schema.
#[derive(Debug, Clone)]
pub struct BeaconArrowSource {
    container: IpcContainer,
    /// The table schema: the file schema, plus the partition columns.
    table_schema: TableSchema,
    /// The projection the scan pushed down, split into the file columns to read
    /// and a remainder applied on top of them.
    ///
    /// A `FileSource` that accepts a projection must apply it in full, so this
    /// source selects plain columns and leaves everything else — aliases,
    /// computed expressions, partition columns — to [`ProjectionOpener`].
    projection: SplitProjection,
    metrics: ExecutionPlanMetricsSet,
    /// The rule that merged the table schema. It decides which casts read
    /// null when the scan config holds no adapter. The format sets it from the
    /// session when it plans.
    type_widening: Arc<dyn ArrowTypeWideningStrategy>,
}

impl BeaconArrowSource {
    /// A source over `table_schema` for `container`, with the strict default
    /// merge rule.
    pub fn new(container: IpcContainer, table_schema: TableSchema) -> Self {
        Self {
            container,
            projection: SplitProjection::unprojected(&table_schema),
            table_schema,
            metrics: ExecutionPlanMetricsSet::new(),
            type_widening: Arc::new(DefaultArrowTypeWidening::new()),
        }
    }

    /// The same source, with the merge rule of the session.
    pub fn with_type_widening(mut self, strategy: Arc<dyn ArrowTypeWideningStrategy>) -> Self {
        self.type_widening = strategy;
        self
    }

    /// The container this source reads.
    pub fn container(&self) -> IpcContainer {
        self.container
    }

    /// A copy of this source that carries `projection`.
    ///
    /// The format rebuilds the source in `create_physical_plan`, once it knows
    /// which container the collection holds. A projection the optimizer already
    /// pushed down has to survive that rebuild.
    pub fn with_projection(mut self, projection: Option<&ProjectionExprs>) -> Self {
        self.projection = match projection {
            Some(projection) => SplitProjection::new(self.table_schema.file_schema(), projection),
            None => SplitProjection::unprojected(&self.table_schema),
        };
        self
    }
}

impl FileSource for BeaconArrowSource {
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>,
    ) -> datafusion::error::Result<TreeNodeRecursion> {
        apply_expression_roots(self.projection.source.iter(), f)
    }

    fn create_file_opener(
        &self,
        object_store: Arc<dyn ObjectStore>,
        base_config: &FileScanConfig,
        _partition: usize,
    ) -> datafusion::error::Result<Arc<dyn FileOpener>> {
        let file_schema = self.table_schema.file_schema();
        // The columns the scan reads, in table order. `ProjectionOpener` derives
        // its input schema the same way, so the two always agree.
        let read_schema = Arc::new(file_schema.project(&self.projection.file_indices)?);

        // The reader selects no column of its own. An index here addresses the
        // physical schema of the file, and `file_indices` addresses the merged
        // schema of the table; the two agree only where the files do. The
        // adapter selects by name instead, which holds for every file.
        //
        // The cost of that is small. An IPC reader reads a record batch block
        // whole, whichever columns it then builds, so a column it skips saves no
        // read. It saves one array, and an IPC array is a view on bytes the
        // reader already holds.
        // A collection may mix the two containers, so each file names its own.
        let inner: Arc<dyn FileOpener> = Arc::new(ContainerOpener { object_store });

        let factory = scan_adapter_factory(base_config, self.type_widening.as_ref());
        let adapting = ExprAdapterOpener::wrap(inner, read_schema, factory);
        ProjectionOpener::try_new(self.projection.clone(), adapting, file_schema)
    }

    fn table_schema(&self) -> &TableSchema {
        &self.table_schema
    }

    fn with_batch_size(&self, _batch_size: usize) -> Arc<dyn FileSource> {
        // An IPC file states its own batches. A reader hands them on as they
        // are, so a batch size has no effect here.
        Arc::new(self.clone())
    }

    fn metrics(&self) -> &ExecutionPlanMetricsSet {
        &self.metrics
    }

    fn file_type(&self) -> &str {
        match self.container {
            IpcContainer::File => "arrow",
            IpcContainer::Stream => "arrow_stream",
        }
    }

    /// Split the files across partitions, where the container allows it.
    ///
    /// The stream container carries no footer. A reader therefore cannot address
    /// a record batch without reading every byte before it, so a split buys
    /// nothing and this source keeps one partition.
    fn repartitioned(
        &self,
        target_partitions: usize,
        repartition_file_min_size: usize,
        output_ordering: Option<LexOrdering>,
        config: &FileScanConfig,
    ) -> datafusion::error::Result<Option<FileScanConfig>> {
        if self.container == IpcContainer::Stream || config.file_compression_type.is_compressed() {
            return Ok(None);
        }

        let repartitioned = FileGroupPartitioner::new()
            .with_target_partitions(target_partitions)
            .with_repartition_file_min_size(repartition_file_min_size)
            .with_preserve_order_within_groups(output_ordering.is_some())
            .repartition_file_groups(&config.file_groups);

        Ok(repartitioned.map(|file_groups| {
            let mut config = config.clone();
            config.file_groups = file_groups;
            config
        }))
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
}
