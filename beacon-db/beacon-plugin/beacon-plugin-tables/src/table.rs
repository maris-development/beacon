//! The table of a plugin table type.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use beacon_datafusion_ext::nd::GridMode;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{Statistics, plan_err};
use datafusion::datasource::TableType;
use datafusion::error::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{CreateExternalTable, Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

use crate::definition::PluginTableDefinition;
use crate::filters::{null_strict, pushable};
use crate::install::InstalledTableTypes;
use crate::nd::{NdGridCountExec, TableKind, checked_plan, detect_kind, nd_plan};

/// A table that a plugin factory made. It keeps its definition, so Beacon can persist it.
#[derive(Debug)]
pub struct PluginTable {
    definition: PluginTableDefinition,
    plugin: String,
    installed: Arc<AtomicBool>,
    inner: Arc<dyn TableProvider>,
    kind: TableKind,
}

impl PluginTable {
    /// The persisted definition.
    pub fn definition(&self) -> &PluginTableDefinition {
        &self.definition
    }

    /// The name of the plugin that owns the table type.
    pub fn plugin(&self) -> &str {
        &self.plugin
    }

    fn check_installed(&self) -> Result<()> {
        if self.installed.load(Ordering::Acquire) {
            return Ok(());
        }
        plan_err!(
            "table '{}' needs plugin '{}', and the plugin is uninstalled",
            self.definition.name,
            self.plugin
        )
    }

    /// True when `filter` can go to the plugin.
    ///
    /// A grid mode that gives nulls for a column changes values after the plugin scan,
    /// so only a filter that a null cannot make true goes to the plugin then.
    fn sends(&self, filter: &Expr) -> bool {
        let gives_nulls = matches!(
            &self.kind,
            TableKind::Nd {
                grid: Ok(GridMode::Inferred | GridMode::Given { .. }),
                ..
            }
        );
        pushable(filter) && (!gives_nulls || null_strict(filter))
    }

    /// The grid mode of an nd table, and `None` for a flat table.
    ///
    /// # Errors
    ///
    /// Returns an error when the grid options of the table do not go together.
    fn grid(&self) -> Result<Option<&GridMode>> {
        match &self.kind {
            TableKind::Flat => Ok(None),
            TableKind::Nd { grid: Ok(grid), .. } => Ok(Some(grid)),
            TableKind::Nd {
                grid: Err(message), ..
            } => plan_err!("table '{}': {message}", self.definition.name),
        }
    }
}

/// Creates the table of `cmd` with a plugin table type. Returns `None` when no plugin
/// type has the name `cmd.file_type`.
///
/// # Errors
///
/// Returns an error when the plugin refuses `cmd`, and when an nd table has grid
/// options that do not go together.
pub async fn create_plugin_table(
    state: &SessionState,
    installed: &InstalledTableTypes,
    cmd: &CreateExternalTable,
) -> anyhow::Result<Option<Arc<dyn TableProvider>>> {
    let Some(table) = build_plugin_table(state, installed, cmd).await? else {
        return Ok(None);
    };
    table.grid()?;
    Ok(Some(Arc::new(table)))
}

/// As [`create_plugin_table`], for a persisted table. An error in the grid options
/// waits for the first scan, so the table still loads.
pub(crate) async fn restore_plugin_table(
    state: &SessionState,
    installed: &InstalledTableTypes,
    cmd: &CreateExternalTable,
) -> anyhow::Result<Option<Arc<dyn TableProvider>>> {
    let table = build_plugin_table(state, installed, cmd).await?;
    Ok(table.map(|table| Arc::new(table) as Arc<dyn TableProvider>))
}

async fn build_plugin_table(
    state: &SessionState,
    installed: &InstalledTableTypes,
    cmd: &CreateExternalTable,
) -> anyhow::Result<Option<PluginTable>> {
    let Some((plugin, table_type)) = installed.find(&cmd.file_type) else {
        return Ok(None);
    };
    let definition = PluginTableDefinition::from_command(cmd, table_type.name())?;
    let inner = table_type.factory().create(state, cmd).await?;
    let kind = detect_kind(&definition.name, &inner.schema(), &definition.options)?;
    Ok(Some(PluginTable {
        definition,
        plugin,
        installed: table_type.installed_flag(),
        inner,
        kind,
    }))
}

#[async_trait]
impl TableProvider for PluginTable {
    fn schema(&self) -> SchemaRef {
        match &self.kind {
            TableKind::Flat => self.inner.schema(),
            TableKind::Nd { logical, .. } => Arc::clone(logical),
        }
    }

    fn table_type(&self) -> TableType {
        self.inner.table_type()
    }

    fn statistics(&self) -> Option<Statistics> {
        match self.kind {
            TableKind::Flat => self.inner.statistics(),
            // The plugin counts nd batches, not rows.
            TableKind::Nd { .. } => None,
        }
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let sent: Vec<&Expr> = filters.iter().copied().filter(|f| self.sends(f)).collect();
        let answers = match self.inner.supports_filters_pushdown(&sent) {
            Ok(answers) => answers,
            Err(error) => {
                // A filter that cannot cross the boundary stays with DataFusion.
                tracing::debug!(
                    "plugin table '{}' takes no filters: {error}",
                    self.definition.name
                );
                vec![TableProviderFilterPushDown::Unsupported; sent.len()]
            }
        };
        let nd = matches!(self.kind, TableKind::Nd { .. });
        // A filter on nd batches cannot select rows, so Beacon applies it again.
        let mut answers = answers.into_iter().map(|answer| match answer {
            TableProviderFilterPushDown::Exact if nd => TableProviderFilterPushDown::Inexact,
            answer => answer,
        });
        // Put the plugin answers back in the input order.
        Ok(filters
            .iter()
            .map(|filter| match self.sends(filter) {
                true => answers
                    .next()
                    .unwrap_or(TableProviderFilterPushDown::Unsupported),
                false => TableProviderFilterPushDown::Unsupported,
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.check_installed()?;
        // DataFusion sends only filters that `supports_filters_pushdown` accepted.
        let sent: Vec<Expr> = filters.iter().filter(|f| self.sends(f)).cloned().collect();
        let TableKind::Nd { encoded, .. } = &self.kind else {
            return self.inner.scan(state, projection, &sent, limit).await;
        };
        let Some(grid) = self.grid()? else {
            return plan_err!("an nd table has a grid mode");
        };
        let table = &self.definition.name;
        if projection.is_some_and(|indices| indices.is_empty()) {
            // A scan of no column needs all columns for the grid size.
            let plan = self.inner.scan(state, None, &sent, None).await?;
            let plan = checked_plan(table, encoded, plan)?;
            return Ok(Arc::new(NdGridCountExec::new(plan, grid.clone(), table)));
        }
        // A limit in the plugin counts nd batches, so it does not go there.
        let plan = self.inner.scan(state, projection, &sent, None).await?;

        nd_plan(table, encoded, projection, plan, grid)
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.check_installed()?;
        // A plugin sink can read only partition 0, and Beacon runs no optimizer that merges them.
        let input = if input.output_partitioning().partition_count() > 1 {
            Arc::new(CoalescePartitionsExec::new(input)) as Arc<dyn ExecutionPlan>
        } else {
            input
        };
        self.inner.insert_into(state, input, insert_op).await
    }
}
