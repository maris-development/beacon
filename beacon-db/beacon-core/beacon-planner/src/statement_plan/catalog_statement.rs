//! The statements that call a catalog. They get no physical plan, like a PostgreSQL utility statement.

use std::any::Any;
use std::sync::Arc;

use beacon_catalog::attached_catalogs::beacon_catalog;
use beacon_catalog::operations::{CreateTable, SchemaChange};
use datafusion::common::TableReference;
use datafusion::logical_expr::{CreateExternalTable, CreateView, DdlStatement, LogicalPlan};
use datafusion::prelude::SessionContext;

use super::comments::{self, Change};
use super::logical;
use crate::table_name::table_reference;

/// Runs `plan` when it is a statement that calls a catalog. Returns `false` for another plan.
///
/// # Errors
///
/// Returns an error when the catalog refuses the statement or does not complete it.
pub async fn run_catalog_statement(
    session: &Arc<SessionContext>,
    plan: &LogicalPlan,
) -> anyhow::Result<bool> {
    if !is_catalog_statement(plan) {
        return Ok(false);
    }
    // A view stores its optimized query.
    let plan = session.state().optimize(plan)?;
    let Some(statement) = CatalogStatement::from_plan(&plan) else {
        return Ok(false);
    };
    statement.run(session.clone()).await?;
    Ok(true)
}

/// Whether `plan` calls a catalog, so it has no physical plan and no `EXPLAIN`.
pub fn is_catalog_statement(plan: &LogicalPlan) -> bool {
    CatalogStatement::from_plan(plan).is_some()
}

/// A statement that changes one table name of a catalog.
#[derive(Debug, Clone)]
enum CatalogStatement {
    CreateTable {
        table: TableReference,
        request: CreateTable,
        if_not_exists: bool,
    },
    CreateExternalTable(Box<CreateExternalTable>),
    CreateView(CreateView),
    CreateMaterializedView {
        table: TableReference,
        query: String,
    },
    DropTable {
        table: TableReference,
        if_exists: bool,
    },
    DropView {
        table: TableReference,
        if_exists: bool,
    },
    AlterTable {
        table: TableReference,
        changes: Vec<SchemaChange>,
    },
    Refresh {
        table: TableReference,
    },
}

impl CatalogStatement {
    /// The statement of `plan`, or `None` when it does not call a catalog.
    fn from_plan(plan: &LogicalPlan) -> Option<Self> {
        match plan {
            LogicalPlan::Ddl(ddl) => Self::from_ddl(ddl),
            LogicalPlan::Extension(extension) => Self::from_node(extension.node.as_any()),
            _ => None,
        }
    }

    fn from_ddl(ddl: &DdlStatement) -> Option<Self> {
        match ddl {
            DdlStatement::CreateExternalTable(command) => Some(Self::CreateExternalTable(
                Box::new(command.as_ref().clone()),
            )),
            DdlStatement::CreateView(command) => Some(Self::CreateView(command.clone())),
            DdlStatement::DropTable(drop) => Some(Self::DropTable {
                table: drop.name.clone(),
                if_exists: drop.if_exists,
            }),
            DdlStatement::DropView(drop) => Some(Self::DropView {
                table: drop.name.clone(),
                if_exists: drop.if_exists,
            }),
            _ => None,
        }
    }

    fn from_node(node: &dyn Any) -> Option<Self> {
        if let Some(create) = node.downcast_ref::<logical::CreateManagedTableNode>() {
            // `AS SELECT` has a physical plan, which reads the rows.
            if create.is_ctas {
                return None;
            }
            return Some(Self::CreateTable {
                table: create.name.clone(),
                request: CreateTable {
                    schema: create.input.schema().inner().clone(),
                    definition: create.definition.clone(),
                },
                if_not_exists: create.if_not_exists,
            });
        }
        if let Some(create) = node.downcast_ref::<logical::CreateMaterializedViewNode>() {
            return Some(Self::CreateMaterializedView {
                table: table_reference(&create.view_name),
                query: create.query_sql.clone(),
            });
        }
        if let Some(refresh) = node.downcast_ref::<logical::RefreshNode>() {
            return Some(Self::Refresh {
                table: table_reference(&refresh.name),
            });
        }
        let alter = node.downcast_ref::<logical::AlterTableNode>()?;
        Some(Self::AlterTable {
            table: alter.spec.payload.table.clone(),
            changes: alter.spec.payload.changes.clone(),
        })
    }

    fn table(&self) -> &TableReference {
        match self {
            Self::CreateExternalTable(command) => &command.name,
            Self::CreateView(command) => &command.name,
            Self::CreateTable { table, .. }
            | Self::CreateMaterializedView { table, .. }
            | Self::DropTable { table, .. }
            | Self::DropView { table, .. }
            | Self::AlterTable { table, .. }
            | Self::Refresh { table } => table,
        }
    }

    /// Runs the statement in the catalog of its table.
    async fn run(self, session: Arc<SessionContext>) -> anyhow::Result<()> {
        if let (Self::DropTable { if_exists, .. } | Self::DropView { if_exists, .. }, Some(name)) =
            (&self, self.table().catalog())
        {
            // A detached catalog has nothing to drop.
            if *if_exists && session.catalog(name).is_none() {
                return Ok(());
            }
        }
        let catalog = beacon_catalog(&session, self.table()).await?;
        match self {
            Self::CreateTable {
                table,
                request,
                if_not_exists,
            } => {
                catalog.create_table(&table, request, if_not_exists).await?;
                Ok(())
            }
            Self::CreateExternalTable(command) => catalog.create_external_table(&command).await,
            Self::CreateView(command) => catalog.create_view(&command).await,
            Self::CreateMaterializedView { table, query } => {
                catalog.create_materialized_view(&table, &query).await
            }
            Self::DropTable { table, if_exists } => {
                let then = remove_comments(session, table.clone());
                catalog.drop_table(&table, if_exists, then).await
            }
            Self::DropView { table, if_exists } => {
                let then = remove_comments(session, table.clone());
                catalog.drop_view(&table, if_exists, then).await
            }
            Self::AlterTable { table, changes } => {
                let then = change_comments(session, table.clone(), changes.clone());
                catalog.alter_table(&table, changes, then).await
            }
            Self::Refresh { table } => catalog.refresh_table(&table).await,
        }
    }
}

async fn remove_comments(session: Arc<SessionContext>, table: TableReference) {
    comments::remove_dropped(&session, &table).await;
}

/// Gives the comments of the columns their new names, and removes those of dropped columns.
async fn change_comments(
    session: Arc<SessionContext>,
    table: TableReference,
    changes: Vec<SchemaChange>,
) -> anyhow::Result<()> {
    let mut comment_changes = Vec::new();
    for change in changes {
        match change {
            SchemaChange::RenameColumn { from, to } => {
                comment_changes.push(Change::Rename { from, to });
            }
            SchemaChange::DropColumn { name } => {
                comment_changes.push(Change::Set(Some(name), None));
            }
            _ => {}
        }
    }
    if let Err(error) = comments::change(&session, &table, &comment_changes).await {
        anyhow::bail!("the schema change is applied, but the comment update failed: {error}");
    }
    Ok(())
}
