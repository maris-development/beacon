//! The custom [`QueryPlanner`] and [`ExtensionPlanner`] that lower beacon's
//! statement logical nodes to physical execution plans.

use std::{fmt, sync::Arc};

use arrow::array::{RecordBatch, StringArray};
use async_trait::async_trait;
use datafusion::{
    catalog::Session,
    datasource::memory::MemorySourceConfig,
    error::Result,
    execution::context::QueryPlanner,
    logical_expr::physical_planning_context::PhysicalPlanningContext,
    logical_expr::{dml::InsertOp, DdlStatement, LogicalPlan, UserDefinedLogicalNode, WriteOp},
    physical_plan::ExecutionPlan,
    physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner},
};

use super::{logical, physical, SessionCell};

/// Beacon's [`QueryPlanner`].
///
/// DataFusion's parser produces standard [`LogicalPlan::Ddl`]/[`LogicalPlan::Dml`]
/// nodes for most statements, but its default physical planner would execute
/// them against in-memory tables rather than beacon's Iceberg/catalog backends.
/// This planner therefore intercepts those standard nodes and builds beacon's own
/// execution plans (planning their inputs with the default planner), and wires in
/// [`BeaconExtensionPlanner`] for the few operations DataFusion has no logical
/// plan for (materialized views, `REFRESH`, `ALTER TABLE`, copy-on-write
/// replacement). Everything else — `SELECT`, `COPY`, the planned inputs — is left
/// to the default planner.
pub(crate) struct BeaconQueryPlanner {
    session: SessionCell,
}

impl BeaconQueryPlanner {
    pub(crate) fn new(session: SessionCell) -> Self {
        Self { session }
    }

    fn default_planner(&self) -> DefaultPhysicalPlanner {
        DefaultPhysicalPlanner::with_extension_planners(vec![
            Arc::new(BeaconExtensionPlanner::new(self.session.clone())),
            // Lowers `datafusion-federation`'s `Federated` extension node (the
            // pushed-down remote sub-plan) into its virtual Flight SQL scan.
            Arc::new(datafusion_federation::FederatedPlanner::new()),
        ])
    }
}

impl fmt::Debug for BeaconQueryPlanner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BeaconQueryPlanner").finish()
    }
}

#[async_trait]
impl QueryPlanner for BeaconQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let default = self.default_planner();
        let session = self.session.clone();

        match logical_plan {
            LogicalPlan::Ddl(DdlStatement::DropTable(drop)) => Ok(Arc::new(
                physical::DropTableExec::new(drop.name.clone(), drop.if_exists, session),
            )),

            LogicalPlan::Ddl(DdlStatement::DropView(drop)) => Ok(Arc::new(
                physical::DropViewExec::new(drop.name.clone(), drop.if_exists, session),
            )),

            LogicalPlan::Ddl(DdlStatement::CreateExternalTable(cmd)) => Ok(Arc::new(
                physical::CreateExternalTableExec::new(cmd.as_ref().clone(), session),
            )),

            LogicalPlan::Ddl(DdlStatement::CreateView(view)) => {
                Ok(Arc::new(physical::CreateViewExec::new(
                    view.name.clone(),
                    view.input.as_ref().clone(),
                    view.definition.clone(),
                    view.or_replace,
                    session,
                )))
            }

            LogicalPlan::Ddl(DdlStatement::DropFunction(drop)) => Ok(Arc::new(
                physical::DropFunctionExec::new(drop.name.clone(), drop.if_exists, session),
            )),

            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(table)) => {
                // The optimizer has already optimized the (CTAS) input; plan it as
                // the child whose rows populate the table.
                let child = default
                    .create_physical_plan(table.input.as_ref(), session_state)
                    .await?;
                let is_ctas = !matches!(table.input.as_ref(), LogicalPlan::EmptyRelation(_));
                Ok(Arc::new(physical::CreateTableExec::new(
                    table.name.clone(),
                    is_ctas,
                    table.if_not_exists,
                    None,
                    child,
                    session,
                )))
            }

            LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::Insert(_)) => {
                let WriteOp::Insert(op) = &dml.op else {
                    unreachable!("guarded by matches! above")
                };
                let op: InsertOp = *op;
                let child = default
                    .create_physical_plan(dml.input.as_ref(), session_state)
                    .await?;
                Ok(Arc::new(physical::InsertExec::new(
                    dml.table_name.clone(),
                    op,
                    child,
                    session,
                )))
            }

            // The default planner plans the input first, which lists the files of the read.
            LogicalPlan::Extension(extension)
                if extension.node.as_any().is::<logical::DescribeNode>() =>
            {
                let describe = extension
                    .node
                    .as_any()
                    .downcast_ref::<logical::DescribeNode>()
                    .expect("guarded by the match arm");
                describe_exec(describe)
            }

            // SELECT, COPY, beacon extension nodes (MV/REFRESH/ALTER/replace), and
            // the planned inputs above are all handled by the default planner.
            other => default.create_physical_plan(other, session_state).await,
        }
    }
}

/// The result of `DESCRIBE`: one row for each column, with the values that
/// DataFusion gives. The described read does not run.
fn describe_exec(describe: &logical::DescribeNode) -> Result<Arc<dyn ExecutionPlan>> {
    let columns = &describe.columns;
    let names: StringArray = columns.iter().map(|c| Some(c.name.as_str())).collect();
    let types: StringArray = columns.iter().map(|c| Some(c.data_type.as_str())).collect();
    let nullable: StringArray = columns
        .iter()
        .map(|c| Some(if c.nullable { "YES" } else { "NO" }))
        .collect();
    let schema = logical::describe_arrow_schema();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(names), Arc::new(types), Arc::new(nullable)],
    )?;
    Ok(MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None)?)
}

/// Lowers beacon's custom statement logical nodes to physical execution plans.
///
/// Returns `Ok(None)` for any node it does not recognize so the default planner
/// (and any other extension planners) handle the rest.
pub(crate) struct BeaconExtensionPlanner {
    // Injected into each lowered exec node so it can recover the SessionContext
    // (for `register_table`, catalog access) at execution time.
    session: SessionCell,
}

impl BeaconExtensionPlanner {
    pub(crate) fn new(session: SessionCell) -> Self {
        Self { session }
    }
}

#[async_trait]
impl ExtensionPlanner for BeaconExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &dyn Session,
        _planning_ctx: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let any = node.as_any();
        let session = self.session.clone();

        if let Some(create) = any.downcast_ref::<logical::CreateMaterializedViewNode>() {
            return Ok(Some(Arc::new(physical::CreateMaterializedViewExec::new(
                create.view_name.clone(),
                create.query_sql.clone(),
                session,
            ))));
        }

        if let Some(refresh) = any.downcast_ref::<logical::RefreshNode>() {
            return Ok(Some(Arc::new(physical::RefreshExec::new(
                refresh.name.clone(),
                session,
            ))));
        }

        if let Some(alter) = any.downcast_ref::<logical::AlterTableNode>() {
            return Ok(Some(Arc::new(physical::AlterTableExec::new(
                alter.spec.payload.clone(),
                session,
            ))));
        }

        if let Some(replace) = any.downcast_ref::<logical::ReplaceTableContentsNode>() {
            return Ok(Some(Arc::new(physical::ReplaceTableContentsExec::new(
                replace.table.clone(),
                physical_inputs[0].clone(),
                replace.mutation.clone(),
                session,
            ))));
        }

        if let Some(create) = any.downcast_ref::<logical::CreateCrawlerNode>() {
            return Ok(Some(Arc::new(physical::CreateCrawlerExec::new(
                create.name.clone(),
                create.target_prefix.clone(),
                create.options.clone(),
                create.or_replace,
                session,
            ))));
        }

        if let Some(run) = any.downcast_ref::<logical::RunCrawlerNode>() {
            return Ok(Some(Arc::new(physical::RunCrawlerExec::new(
                run.name.clone(),
                session,
            ))));
        }

        if let Some(analyze) = any.downcast_ref::<logical::AnalyzeFilesNode>() {
            return Ok(Some(Arc::new(physical::AnalyzeFilesExec::new(
                analyze.table.clone(),
                session,
            ))));
        }

        if let Some(drop) = any.downcast_ref::<logical::DropCrawlerNode>() {
            return Ok(Some(Arc::new(physical::DropCrawlerExec::new(
                drop.name.clone(),
                session,
            ))));
        }

        if let Some(attach) = any.downcast_ref::<logical::AttachNode>() {
            return Ok(Some(Arc::new(physical::AttachExec::new(
                attach.name.clone(),
                attach.url.clone(),
                attach.credential.clone(),
                attach.secret.clone(),
                attach.tls,
                session,
            ))));
        }

        if let Some(detach) = any.downcast_ref::<logical::DetachNode>() {
            return Ok(Some(Arc::new(physical::DetachExec::new(
                detach.name.clone(),
                session,
            ))));
        }

        if let Some(install) = any.downcast_ref::<logical::InstallPluginNode>() {
            return Ok(Some(Arc::new(physical::InstallPluginExec::new(
                install.name.clone(),
                install.source.clone(),
                install.plugins_dir.clone(),
                session,
            ))));
        }

        if let Some(uninstall) = any.downcast_ref::<logical::UninstallPluginNode>() {
            return Ok(Some(Arc::new(physical::UninstallPluginExec::new(
                uninstall.name.clone(),
                uninstall.plugins_dir.clone(),
                session,
            ))));
        }

        if let Some(create) = any.downcast_ref::<logical::CreateSecretNode>() {
            return Ok(Some(Arc::new(physical::CreateSecretExec::new(
                create.name.clone(),
                create.secret_type,
                create.scope.clone(),
                create.options.clone(),
                create.persistent,
                session,
            ))));
        }

        if let Some(drop) = any.downcast_ref::<logical::DropSecretNode>() {
            return Ok(Some(Arc::new(physical::DropSecretExec::new(
                drop.name.clone(),
                drop.if_exists,
                session,
            ))));
        }

        if any.downcast_ref::<logical::ShowSecretsNode>().is_some() {
            return Ok(Some(Arc::new(physical::ShowSecretsExec::new(session))));
        }

        if any.downcast_ref::<logical::ShowCrawlersNode>().is_some() {
            return Ok(Some(Arc::new(physical::ShowCrawlersExec::new(session))));
        }

        if let Some(create) = any.downcast_ref::<logical::CreateIndexNode>() {
            return Ok(Some(Arc::new(physical::CreateIndexExec::new(
                create.table.clone(),
                create.column.clone(),
                create.name.clone(),
                create.using.clone(),
                session,
            ))));
        }

        if let Some(drop) = any.downcast_ref::<logical::DropIndexNode>() {
            return Ok(Some(Arc::new(physical::DropIndexExec::new(
                drop.table.clone(),
                drop.name.clone(),
                session,
            ))));
        }

        if let Some(create) = any.downcast_ref::<logical::CreateManagedTableNode>() {
            let child = physical_inputs.first().cloned().ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "CREATE TABLE is missing its planned input".to_string(),
                )
            })?;
            return Ok(Some(Arc::new(physical::CreateTableExec::new(
                create.name.clone(),
                create.is_ctas,
                create.if_not_exists,
                create.definition.clone(),
                child,
                session,
            ))));
        }

        if let Some(show) = any.downcast_ref::<logical::ShowCreateTableNode>() {
            return Ok(Some(Arc::new(physical::ShowCreateTableExec::new(
                show.table.clone(),
                session,
            ))));
        }

        // Reached below a `COPY TO`; the planned input is not used.
        if let Some(describe) = any.downcast_ref::<logical::DescribeNode>() {
            return describe_exec(describe).map(Some);
        }

        if let Some(create) = any.downcast_ref::<logical::CreateFunctionNode>() {
            return Ok(Some(Arc::new(physical::CreateFunctionExec::new(
                create.definition.clone(),
                session,
            ))));
        }

        if let Some(show) = any.downcast_ref::<logical::ShowCreateFunctionNode>() {
            return Ok(Some(Arc::new(physical::ShowCreateFunctionExec::new(
                show.name.clone(),
                session,
            ))));
        }

        if let Some(show) = any.downcast_ref::<logical::ShowIndexesNode>() {
            return Ok(Some(Arc::new(physical::ShowIndexesExec::new(
                show.table.clone(),
                session,
            ))));
        }

        if let Some(compact) = any.downcast_ref::<logical::CompactTableNode>() {
            return Ok(Some(Arc::new(physical::CompactTableExec::new(
                compact.table.clone(),
                compact.options.clone(),
                session,
            ))));
        }

        if let Some(comment) = any.downcast_ref::<logical::CommentOnNode>() {
            return Ok(Some(Arc::new(physical::CommentOnExec::new(
                comment.target.clone(),
                comment.comment.clone(),
                comment.if_exists,
                session,
            ))));
        }

        // Unrecognized node: let the default planner handle it.
        Ok(None)
    }
}
