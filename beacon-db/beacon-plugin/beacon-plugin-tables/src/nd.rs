//! Nd plugin tables: tables whose columns are `beacon.nd` structs.

use std::collections::HashMap;
use std::sync::Arc;

use beacon_datafusion_ext::nd::encoding::{is_nd_encoded, logical_schema, nd_batch_count};
use beacon_datafusion_ext::nd::{GridMode, decode_row_on_grid};
use beacon_nd_execution::exec::{NdBroadcastExec, NdSourceExec};
use datafusion::arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};

use crate::grid::grid_mode;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{exec_err, plan_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt};

/// What the scan of a plugin table returns.
#[derive(Debug, Clone)]
pub(crate) enum TableKind {
    /// Normal Arrow columns.
    Flat,
    /// `beacon.nd` columns: `encoded` is the plugin schema at `CREATE`, and `logical`
    /// has its element types. `grid` is the grid mode of the table options, or the
    /// error text of those options.
    Nd {
        encoded: SchemaRef,
        logical: SchemaRef,
        grid: std::result::Result<GridMode, String>,
    },
}

/// Reads the kind of table `table` from the schema of the plugin.
///
/// A table is nd when each column is a `beacon.nd` field. A schema with `beacon.nd`
/// columns and other columns is an error. Only an nd table reads the grid options of
/// `options`, and an error in them stays in the kind.
pub(crate) fn detect_kind(
    table: &str,
    schema: &Schema,
    options: &HashMap<String, String>,
) -> Result<TableKind> {
    let flat = schema.fields().iter().find(|field| !is_nd_encoded(field));
    let nd = schema.fields().iter().any(|field| is_nd_encoded(field));
    match (nd, flat) {
        (true, None) => Ok(TableKind::Nd {
            encoded: Arc::new(schema.clone()),
            logical: logical_schema(schema)?,
            grid: grid_mode(options),
        }),
        (true, Some(field)) => plan_err!(
            "table '{table}': column '{}' is not a `beacon.nd` column, and other columns are. \
             Make each column a `beacon.nd` column, or none.",
            field.name()
        ),
        (false, _) => Ok(TableKind::Flat),
    }
}

/// The names and types of the columns of `schema`, for an error text.
fn columns(schema: &Schema) -> String {
    let columns: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| format!("{}: {}", field.name(), field.data_type()))
        .collect();
    columns.join(", ")
}

/// Fails when the plugin plan does not return the columns `want`, in that order.
fn check_plan_schema(table: &str, want: &Schema, got: &Schema) -> Result<()> {
    let equal =
        want.fields().len() == got.fields().len()
            && want.fields().iter().zip(got.fields()).all(|(want, got)| {
                want.name() == got.name() && want.data_type() == got.data_type()
            });
    if equal {
        return Ok(());
    }
    exec_err!(
        "table '{table}': the plugin scan returns the columns [{}], and Beacon asked for [{}]",
        columns(got),
        columns(want)
    )
}

/// Checks that `plan`, a plugin scan, returns the columns `want`, also in each batch.
pub(crate) fn checked_plan(
    table: &str,
    want: &Schema,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    check_plan_schema(table, want, &plan.schema())?;
    Ok(Arc::new(NdBatchCheckExec {
        table: table.to_string(),
        input: plan,
    }))
}

/// Puts the nd nodes on `plan`, the plugin scan of the columns `projection` of `encoded`.
///
/// The output has the element types, broadcast to rows. `grid` gives the grid of each
/// nd record batch.
pub(crate) fn nd_plan(
    table: &str,
    encoded: &Schema,
    projection: Option<&Vec<usize>>,
    plan: Arc<dyn ExecutionPlan>,
    grid: &GridMode,
) -> Result<Arc<dyn ExecutionPlan>> {
    let want = match projection {
        Some(indices) => encoded.project(indices)?,
        None => encoded.clone(),
    };
    let plan = checked_plan(table, &want, plan)?;
    let source = Arc::new(NdSourceExec::try_new_with_grid(plan, grid.clone(), table)?);
    Ok(Arc::new(NdBroadcastExec::try_new(source)?))
}

/// Passes the batches of a plugin scan, and fails on a batch with other columns than
/// the plan reports. The nd decode trusts the columns of each batch.
///
/// The node reports no statistics. A small exact row count makes DataFusion repartition
/// above `NdSourceExec`, and `NdBroadcastExec` refuses that input.
#[derive(Debug, Clone)]
struct NdBatchCheckExec {
    table: String,
    input: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for NdBatchCheckExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NdBatchCheckExec")
    }
}

impl ExecutionPlan for NdBatchCheckExec {
    // The node owns no physical expression.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "NdBatchCheckExec"
    }

    // A repartition below this node reads the batches before the check.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = <[_; 1]>::try_from(children).map_err(|_| {
            DataFusionError::Internal("NdBatchCheckExec expects exactly one child".to_string())
        })?;
        Ok(Arc::new(Self {
            table: self.table.clone(),
            input,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let want = Arc::clone(&schema);
        let table = self.table.clone();
        let stream = self.input.execute(partition, context)?.map(move |batch| {
            let batch = batch?;
            check_plan_schema(&table, &want, &batch.schema())?;
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }
}

/// The scan of an nd table that reads no column, such as `COUNT(*)`.
///
/// The input is the plugin scan of all columns. Each nd batch becomes a batch of no
/// column, with the grid size as its row count. `grid` gives the grid of each nd batch.
#[derive(Debug, Clone)]
pub(crate) struct NdGridCountExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    grid: GridMode,
    table: Arc<str>,
    metrics: ExecutionPlanMetricsSet,
}

impl NdGridCountExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>, grid: GridMode, table: &str) -> Self {
        let schema = Arc::new(Schema::empty());
        let partitions = input.output_partitioning().partition_count();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(partitions),
            input.pipeline_behavior(),
            input.boundedness(),
        ));
        Self {
            input,
            properties,
            grid,
            table: table.into(),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

/// One batch of no column for each nd batch in `batch`, with the grid size as its row
/// count. A batch that `grid` skips adds one to `skipped`.
fn count_on_grid(
    batch: &RecordBatch,
    schema: &SchemaRef,
    grid: &GridMode,
    table: &str,
    skipped: &Count,
) -> Result<Vec<RecordBatch>> {
    let mut out = Vec::new();
    if batch.num_rows() == 0 {
        return Ok(out);
    }
    for row in 0..nd_batch_count(batch) {
        let Some(nd) = decode_row_on_grid(batch, row, grid, table)? else {
            skipped.add(1);
            tracing::warn!(table = %table, "skip an nd record batch with no common grid");
            continue;
        };
        let options = RecordBatchOptions::new().with_row_count(Some(nd.num_rows()));
        out.push(RecordBatch::try_new_with_options(
            Arc::clone(schema),
            Vec::new(),
            &options,
        )?);
    }
    Ok(out)
}

impl DisplayAs for NdGridCountExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NdGridCountExec")
    }
}

impl ExecutionPlan for NdGridCountExec {
    // The node owns no physical expression.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "NdGridCountExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = <[_; 1]>::try_from(children).map_err(|_| {
            DataFusionError::Internal("NdGridCountExec expects exactly one child".to_string())
        })?;
        Ok(Arc::new(Self::new(input, self.grid.clone(), &self.table)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = self.schema();
        let counted = Arc::clone(&schema);
        let grid = self.grid.clone();
        let table = Arc::clone(&self.table);
        let skipped = MetricBuilder::new(&self.metrics).counter("nd_batches_skipped", partition);
        let stream = self
            .input
            .execute(partition, context)?
            .map(move |batch| {
                batch.and_then(|batch| count_on_grid(&batch, &counted, &grid, &table, &skipped))
            })
            .map_ok(|batches| futures::stream::iter(batches.into_iter().map(Ok)))
            .try_flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
