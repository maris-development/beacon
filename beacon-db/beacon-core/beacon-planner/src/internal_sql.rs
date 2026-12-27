//! SQL statements that Beacon runs on its own tables.

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use datafusion::common::{ResolvedTableReference, TableReference};
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;

use crate::attached_catalogs::default_catalog;
use crate::statement_plan::{plan_sql, run_catalog_statement, PlanSqlOptions};

/// Fixed, because `SET datafusion.catalog.default_schema` must not hide the tables.
const INTERNAL_SCHEMA: &str = "public";

/// Run one internal statement. It is not a user query, so it has no metrics and no access check.
///
/// The future is boxed because `COMMENT ON` runs inside a plan that this function can make.
pub(crate) fn run(
    session: &Arc<SessionContext>,
    sql: String,
) -> BoxFuture<'_, anyhow::Result<Vec<RecordBatch>>> {
    Box::pin(async move {
        let plan = plan_sql(session, &sql, &PlanSqlOptions::default()).await?;
        if run_catalog_statement(session, &plan).await? {
            return Ok(Vec::new());
        }
        let plan = session.state().create_physical_plan(&plan).await?;
        Ok(collect(plan, session.task_ctx()).await?)
    })
}

/// The full name of `table`. A missing part gets the default catalog or schema.
pub(crate) fn full_name(
    session: &SessionContext,
    table: &TableReference,
) -> ResolvedTableReference {
    let config = session.copied_config();
    let options = &config.options().catalog;
    table
        .clone()
        .resolve(&options.default_catalog, &options.default_schema)
}

/// The full SQL name of the internal table `name`.
pub(crate) fn internal_table(session: &SessionContext, name: &str) -> String {
    let catalog = default_catalog(session);
    format!("\"{catalog}\".\"{INTERNAL_SCHEMA}\".\"{name}\"")
}

/// `text` as a SQL string literal.
pub(crate) fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}
