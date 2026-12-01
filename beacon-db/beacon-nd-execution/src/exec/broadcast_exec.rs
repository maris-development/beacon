//! Terminal materializer of the nd pipeline.

use std::fmt;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::plan_err;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterDescription, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};

use super::{as_nd_plan, materialize_nd_stream};
use datafusion::common::tree_node::TreeNodeRecursion;

/// Boundary between the nd pipeline and the rest of the plan: pulls nd
/// batches from its child and emits flat, fully-broadcast `RecordBatch`es.
/// Broadcast and any accumulated selection compose into a single gather per
/// column, so the unfiltered cross-product never exists in memory.
#[derive(Debug, Clone)]
pub struct NdBroadcastExec {
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl NdBroadcastExec {
    pub fn try_new(input: Arc<dyn ExecutionPlan>) -> Result<Self> {
        if as_nd_plan(&input).is_none() {
            return plan_err!(
                "NdBroadcastExec requires an nd-aware input, got {}",
                input.name()
            );
        }
        let properties = input.properties().clone();
        Ok(Self {
            input,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// The nd-aware child whose batches this node materializes.
    pub fn input(&self) -> &Arc<dyn ExecutionPlan> {
        &self.input
    }
}

impl DisplayAs for NdBroadcastExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "NdBroadcastExec")
    }
}

impl ExecutionPlan for NdBroadcastExec {
    // The node owns no physical expression.
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> datafusion::error::Result<TreeNodeRecursion>,
    ) -> datafusion::error::Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "NdBroadcastExec"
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
            DataFusionError::Internal("NdBroadcastExec expects exactly one child".to_string())
        })?;
        Ok(Arc::new(Self::try_new(input)?))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = as_nd_plan(&self.input)
            .expect("validated in try_new")
            .execute_nd(partition, context)?;
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        // Per-column materialization outcome: a real broadcast gather, or a
        // zero-copy pass-through of an already-full-rank column.
        let broadcasts =
            MetricBuilder::new(&self.metrics).counter("implicit_broadcasts", partition);
        let passthroughs =
            MetricBuilder::new(&self.metrics).counter("passthrough_columns", partition);
        Ok(materialize_nd_stream(
            self.input.schema(),
            stream,
            baseline,
            broadcasts,
            passthroughs,
        ))
    }

    /// Pass the filters down the nd pipeline, towards the file source that can
    /// prune on them.
    ///
    /// The broadcast is where the flat schema begins, so this is the node a
    /// `FilterExec` offers its predicate to. Below it the columns are the
    /// encoded form of the same columns, named and ordered the same, so the
    /// predicate travels unchanged.
    fn gather_filters_for_pushdown(
        &self,
        _phase: FilterPushdownPhase,
        parent_filters: Vec<Arc<dyn PhysicalExpr>>,
        _config: &ConfigOptions,
    ) -> Result<FilterDescription> {
        super::offer_filters_to_child(parent_filters, &self.input)
    }

    /// The broadcast applies no predicate, so the `FilterExec` above stays.
    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(super::filters_stay_above(child_pushdown_result))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}
