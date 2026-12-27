//! `EXPLAIN` of the statements that write rows, such as `EXPLAIN ANALYZE DELETE FROM t`.
//!
//! As in PostgreSQL, a statement that only calls a catalog has no plan to explain.

use std::sync::Arc;

use datafusion::common::format::ExplainStatementOptions;
use datafusion::logical_expr::{Analyze, Explain, LogicalPlan, PlanType, ToStringifiedPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::{ExplainStatement, Statement as DFStatement};
use datafusion::sql::sqlparser::ast::Statement as SqlAstStatement;

use super::catalog_statement::is_catalog_statement;

/// Whether Beacon must plan `statement` below an `EXPLAIN`. DataFusion plans the other statements.
pub(crate) fn needs_beacon_plan(statement: &DFStatement) -> bool {
    match statement {
        DFStatement::CopyTo(_) | DFStatement::CreateExternalTable(_) => true,
        DFStatement::Statement(statement) => matches!(
            statement.as_ref(),
            SqlAstStatement::Update(_)
                | SqlAstStatement::Delete(_)
                | SqlAstStatement::CreateTable(_)
                | SqlAstStatement::CreateView(_)
                | SqlAstStatement::AlterTable(_)
                | SqlAstStatement::Drop { .. }
        ),
        _ => false,
    }
}

/// The plan of `EXPLAIN` with `options` for the plan `inner`.
///
/// # Errors
///
/// Returns an error for a statement that calls a catalog, and for a set of options that DataFusion
/// refuses.
pub(crate) async fn explain_plan(
    session: &SessionContext,
    options: ExplainStatementOptions,
    inner: LogicalPlan,
) -> anyhow::Result<LogicalPlan> {
    anyhow::ensure!(
        !is_catalog_statement(&inner),
        "EXPLAIN supports a query, INSERT, UPDATE, DELETE, COPY and CREATE TABLE AS"
    );
    let state = session.state();
    // DataFusion checks the options. The query is a placeholder for `inner`.
    let query = state.sql_to_statement("SELECT 1", &state.config_options().sql_parser.dialect)?;
    let explain = DFStatement::Explain(ExplainStatement {
        options,
        statement: Box::new(query),
    });
    let inner = Arc::new(inner);
    match state.statement_to_plan(explain).await? {
        LogicalPlan::Analyze(analyze) => Ok(LogicalPlan::Analyze(Analyze {
            input: inner,
            ..analyze
        })),
        LogicalPlan::Explain(explain) => Ok(LogicalPlan::Explain(Explain {
            stringified_plans: vec![inner.to_stringified(PlanType::InitialLogicalPlan)],
            plan: inner,
            ..explain
        })),
        other => anyhow::bail!("EXPLAIN gave an unexpected plan: {}", other.display()),
    }
}

/// Whether to run `plan` changes something, also below `EXPLAIN ANALYZE`.
pub fn plan_writes(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Analyze(analyze) => plan_writes(&analyze.input),
        other => !super::plan_produces_result_set(other),
    }
}
