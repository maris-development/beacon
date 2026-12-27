//! The managed tables of the local catalog, which are Lance datasets in the tables store.

use std::sync::Arc;

use anyhow::Context;
use beacon_catalog::operations::{
    Change, CompactionReport, CreateIndex, CreateTable, IndexInfo, SchemaChange,
};
use beacon_datafusion_ext::table_ext::{TableDefinition, MATERIALIZED_VIEW_PREFIX};
use beacon_external_table::ExternalTable;
use beacon_lance::{
    CompactOptions, LanceTable, LanceTableDefinition, LanceWarehouse, ScalarIndexKind,
};
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::prelude::SessionContext;
use tokio::sync::OwnedMutexGuard;

use super::views::delete_tables_prefix;

/// The Lance warehouse of `session`.
///
/// # Errors
///
/// Returns an error when the session has no warehouse.
pub fn lance_warehouse(session: &SessionContext) -> anyhow::Result<Arc<LanceWarehouse>> {
    session
        .state()
        .config()
        .get_extension::<LanceWarehouse>()
        .ok_or_else(|| anyhow::anyhow!("Lance warehouse is unavailable"))
}

/// The definition of the Lance dataset of `table`. `feature` is the subject of the error text.
async fn lance_definition(
    session: &SessionContext,
    table: &TableReference,
    feature: &str,
) -> anyhow::Result<LanceTableDefinition> {
    let provider = session.table_provider(table.clone()).await?;
    match provider.downcast_ref::<LanceTable>() {
        Some(lance) => Ok(lance.definition().clone()),
        None => anyhow::bail!(
            "{feature} is only supported on Lance-backed tables, but '{table}' is not one"
        ),
    }
}

/// Creates an empty dataset and registers its table.
pub(super) async fn create_table(
    session: &SessionContext,
    table: &TableReference,
    request: CreateTable,
) -> anyhow::Result<Arc<dyn TableProvider>> {
    let created = beacon_lance::create_lance_table(
        lance_warehouse(session)?,
        &beacon_lance::beacon_namespace(),
        table.table(),
        &request.schema,
    )
    .await?;
    let provider = Arc::new(created.with_sql_definition(request.definition));
    session.register_table(table.clone(), provider.clone())?;
    Ok(provider)
}

/// Removes the table or the view, and then its data.
///
/// `provider` is the table, when it is loaded. `stored` is its definition, which also names the data
/// of a table that is not loaded.
pub(super) async fn drop_table(
    session: &SessionContext,
    table: &TableReference,
    provider: Option<Arc<dyn TableProvider>>,
    stored: &serde_json::Value,
) -> anyhow::Result<()> {
    session.deregister_table(table.clone())?;

    if let Some(provider) = provider {
        if let Some(external) = provider.downcast_ref::<ExternalTable>() {
            if let Err(error) = external.drop_statistics().await {
                tracing::warn!(
                    %table,
                    "the table is dropped, but its file statistics stay: {error:#}"
                );
            }
        }
    }
    if stored["definition_type"] == "materialized_view" {
        let name = stored["name"].as_str();
        let name = name.context("the definition of the materialized view has no name")?;
        delete_tables_prefix(session, &format!("{MATERIALIZED_VIEW_PREFIX}/{name}")).await;
    }
    if stored["definition_type"] == "lance" {
        let location = stored["location"].as_str();
        let location = location.context("the definition of the table has no location")?;
        beacon_lance::drop_lance_table(&*lance_warehouse(session)?, location).await?;
    }
    Ok(())
}

/// Waits for the other writes of `table`, and returns the work that applies `changes`.
///
/// An `INSERT` can hold the write lock for a long time, so this wait is not in the work.
pub(super) async fn alter_table(
    session: Arc<SessionContext>,
    table: &TableReference,
    changes: Vec<SchemaChange>,
) -> anyhow::Result<Change> {
    let definition = lance_definition(&session, table, "ALTER TABLE").await?;
    let lock = lance_warehouse(&session)?.lock(&definition.location);
    let write = lock.lock_owned().await;
    let table = table.clone();
    Ok(Box::pin(change_columns(
        session, table, definition, changes, write,
    )))
}

/// Applies `changes`, and registers the table again with its new columns.
async fn change_columns(
    session: Arc<SessionContext>,
    table: TableReference,
    definition: LanceTableDefinition,
    changes: Vec<SchemaChange>,
    write: OwnedMutexGuard<()>,
) -> anyhow::Result<()> {
    let warehouse = lance_warehouse(&session)?;
    beacon_lance::alter_table(&warehouse, &definition.location, &changes, write).await?;
    let provider = definition.build_provider(session.clone()).await?;
    session.register_table(table, provider)?;
    Ok(())
}

/// Builds a scalar index on one column. The default type is `btree`.
pub(super) async fn create_index(
    session: &SessionContext,
    table: &TableReference,
    index: &CreateIndex,
) -> anyhow::Result<()> {
    let table = lance_definition(session, table, "Index management").await?;
    let kind = match &index.using {
        Some(using) => using
            .parse::<ScalarIndexKind>()
            .map_err(|e| anyhow::anyhow!(e))?,
        None => ScalarIndexKind::BTree,
    };
    let warehouse = lance_warehouse(session)?;
    beacon_lance::create_index(
        &warehouse,
        &table.location,
        &index.column,
        &index.name,
        kind,
    )
    .await
}

/// Drops the index with the name `index`.
pub(super) async fn drop_index(
    session: &SessionContext,
    table: &TableReference,
    index: &str,
) -> anyhow::Result<()> {
    let table = lance_definition(session, table, "Index management").await?;
    let warehouse = lance_warehouse(session)?;
    beacon_lance::drop_index(&warehouse, &table.location, index).await
}

/// The indexes of `table`.
pub(super) async fn list_indexes(
    session: &SessionContext,
    table: &TableReference,
) -> anyhow::Result<Vec<IndexInfo>> {
    let table = lance_definition(session, table, "Index management").await?;
    let warehouse = lance_warehouse(session)?;
    beacon_lance::list_indices(&warehouse, &table.location).await
}

/// Merges small fragments, applies the deletions and removes the versions that `options` allow.
pub(super) async fn compact_table(
    session: &SessionContext,
    table: &TableReference,
    options: &[(String, String)],
) -> anyhow::Result<CompactionReport> {
    let table = lance_definition(session, table, "Compaction").await?;
    let options = CompactOptions::from_pairs(options)
        .map_err(|e| anyhow::anyhow!("Invalid COMPACT TABLE option: {e}"))?;
    let warehouse = lance_warehouse(session)?;
    beacon_lance::compact_table(&warehouse, &table.location, &options).await
}
