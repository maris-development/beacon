//! Runs a lowered plan: the single `create_physical_plan` -> `execute_stream`
//! pipeline for everything beacon runs, except the statements that only call a catalog.
//!
//! The planner makes the plan. This module puts the row limit and the CPU
//! meter around the physical plan, gives each scan the cancel token of the
//! query, and returns the result stream.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::{
    execution::SendableRecordBatchStream, logical_expr::LogicalPlan,
    physical_plan::EmptyRecordBatchStream, prelude::SessionContext,
};

use crate::stream_coalescer::CoalesceSqlStream;

/// Plan and execute a beacon statement logical plan through the single
/// `create_physical_plan` -> `execute_stream` pipeline, coalescing the result the
/// same way the legacy statement executor does.
///
/// Side-effecting statements (DDL, `DELETE`/`UPDATE`, materialized-view ops)
/// produce no rows, i.e. an empty output schema. Those are driven to completion
/// here so the side effect is performed and any error surfaces eagerly from
/// `run_sql` — as the legacy handlers did — rather than only when the caller
/// drains the stream. Row-producing statements (`SELECT`, `INSERT`, `COPY`) keep
/// streaming lazily.
pub(crate) async fn execute_statement_plan(
    session_ctx: &Arc<SessionContext>,
    plan: LogicalPlan,
) -> anyhow::Result<SendableRecordBatchStream> {
    let (stream, _physical_plan) =
        execute_statement_plan_tracked(session_ctx, plan, None, None, None).await?;
    Ok(stream)
}

/// [`execute_statement_plan`], additionally returning the physical plan it built.
///
/// The plan is handed back so a caller can register it with a `MetricsTracker`:
/// per-node metrics are populated as the returned stream drains, so the same
/// `Arc` read after the stream ends carries the runtime metrics. `None` for
/// `Statement` plans and for the statements that call a catalog, which never get a physical plan.
///
/// With a `cpu_meter`, every node of the physical plan counts its CPU time
/// against that meter, and the returned plan is the metered one. With an
/// `output_row_limit`, the query fails when it outputs more rows. With a
/// `cancellation` token, each scan of the plan gets that token from its session.
pub(crate) async fn execute_statement_plan_tracked(
    session_ctx: &Arc<SessionContext>,
    plan: LogicalPlan,
    cpu_meter: Option<&Arc<crate::query_cpu::QueryCpuMeter>>,
    output_row_limit: Option<u64>,
    cancellation: Option<&tokio_util::sync::CancellationToken>,
) -> anyhow::Result<(
    SendableRecordBatchStream,
    Option<Arc<dyn datafusion::physical_plan::ExecutionPlan>>,
)> {
    use futures::TryStreamExt;

    // Statements (e.g. `SET datafusion.execution.batch_size = …`) cannot be
    // physical-planned; DataFusion applies them to the session via
    // `execute_logical_plan`. Route them there so the session config actually
    // changes, then drain the (empty) result.
    if matches!(plan, LogicalPlan::Statement(_)) {
        session_ctx
            .execute_logical_plan(plan)
            .await?
            .collect()
            .await?;
        return Ok((empty_stream(), None));
    }
    if crate::statement_plan::run_catalog_statement(session_ctx, &plan).await? {
        return Ok((empty_stream(), None));
    }

    // The state is a copy of the session state, so the token stays with this query.
    let mut state = session_ctx.state();
    if let Some(token) = cancellation {
        state.config_mut().set_extension(Arc::new(
            beacon_datafusion_ext::cancel::QueryCancellation::new(token.clone()),
        ));
    }
    // `VERBOSE` asks for the full plans.
    let shows_short_plans = match &plan {
        LogicalPlan::Explain(explain) => !explain.verbose,
        LogicalPlan::Analyze(analyze) => !analyze.verbose,
        _ => false,
    };
    let mut physical_plan = state.create_physical_plan(&plan).await?;
    if let Some(limit) = output_row_limit {
        physical_plan = crate::query_row_limit::limit_output(physical_plan, limit)?;
    }
    if let Some(meter) = cpu_meter {
        physical_plan = crate::query_cpu::meter_plan(physical_plan, meter);
    }
    // Batches arrive in completion order, so a multi-partition plan returns its
    // rows in an arrangement that can differ run to run. Beacon used to merge
    // them in partition-index order to avoid that, which cost far more than it
    // bought: a partition could not emit until every partition before it had
    // finished, so a scan streamed nothing until it was nearly done and held
    // what it had produced in the meantime. `LIMIT 1000` over a year of netCDF
    // read the whole year first. Ordering is worth restoring, but not that way.
    let stream = datafusion::physical_plan::execute_stream(
        physical_plan.clone(),
        Arc::new(datafusion::execution::TaskContext::from(&state)),
    )?;
    let stream = CoalesceSqlStream::from_session(session_ctx).coalesce(stream);
    let stream = if shows_short_plans {
        crate::short_lists::shorten_plan_stream(stream)
    } else {
        stream
    };

    if stream.schema().fields().is_empty() {
        let schema = stream.schema();
        stream.try_collect::<Vec<_>>().await?;
        Ok((
            Box::pin(
                datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                    schema,
                    futures::stream::empty(),
                ),
            ),
            Some(physical_plan),
        ))
    } else {
        Ok((stream, Some(physical_plan)))
    }
}

/// The schema of the rows that `plan` gives. It does not run the plan.
///
/// The physical plan gives the schema, so it is equal to the schema of the result stream.
pub(crate) async fn result_schema(
    session_ctx: &SessionContext,
    plan: &LogicalPlan,
) -> anyhow::Result<SchemaRef> {
    let has_no_rows = matches!(plan, LogicalPlan::Statement(_) | LogicalPlan::Ddl(_));
    if has_no_rows || crate::statement_plan::is_catalog_statement(plan) {
        return Ok(Arc::new(arrow::datatypes::Schema::empty()));
    }
    let physical_plan = session_ctx.state().create_physical_plan(plan).await?;
    Ok(physical_plan.schema())
}

/// The result of a statement that gives no rows.
fn empty_stream() -> SendableRecordBatchStream {
    Box::pin(EmptyRecordBatchStream::new(Arc::new(
        arrow::datatypes::Schema::empty(),
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A table whose scan stores the cancel token that the session gives it.
    #[derive(Debug)]
    struct TokenProbe {
        seen: Arc<parking_lot::Mutex<Option<tokio_util::sync::CancellationToken>>>,
    }

    #[async_trait::async_trait]
    impl datafusion::catalog::TableProvider for TokenProbe {
        fn schema(&self) -> arrow::datatypes::SchemaRef {
            Arc::new(arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("v", arrow::datatypes::DataType::Int32, true),
            ]))
        }

        fn table_type(&self) -> datafusion::logical_expr::TableType {
            datafusion::logical_expr::TableType::Base
        }

        async fn scan(
            &self,
            state: &dyn datafusion::catalog::Session,
            _projection: Option<&Vec<usize>>,
            _filters: &[datafusion::logical_expr::Expr],
            _limit: Option<usize>,
        ) -> datafusion::error::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
            *self.seen.lock() = Some(beacon_datafusion_ext::cancel::query_cancellation(state));
            Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(
                self.schema(),
            )))
        }
    }

    /// A scan gets the token of its query through the session config.
    #[tokio::test]
    async fn the_scan_sees_the_token_of_the_query() {
        let ctx = Arc::new(SessionContext::new());
        let seen = Arc::new(parking_lot::Mutex::new(None));
        ctx.register_table("probe", Arc::new(TokenProbe { seen: seen.clone() }))
            .unwrap();
        let plan = ctx
            .state()
            .create_logical_plan("SELECT * FROM probe")
            .await
            .unwrap();
        let token = tokio_util::sync::CancellationToken::new();

        execute_statement_plan_tracked(&ctx, plan, None, None, Some(&token))
            .await
            .unwrap();

        let seen = seen.lock().clone().expect("the scan ran");
        assert!(!seen.is_cancelled());
        token.cancel();
        assert!(seen.is_cancelled(), "the scan holds the token of the query");
    }
}
