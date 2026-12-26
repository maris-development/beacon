//! The index and compaction operations on the Lance tables of the local catalog.

use std::sync::Arc;

use beacon_datafusion_ext::catalog::{CompactionReport, CreateIndex, IndexInfo};
use beacon_lance::{CompactOptions, LanceTable, LanceWarehouse, ScalarIndexKind};
use datafusion::common::TableReference;
use datafusion::prelude::SessionContext;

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

/// The location of the Lance dataset of `table`. `feature` is the subject of the error text.
async fn lance_table_location(
    session: &SessionContext,
    table: &TableReference,
    feature: &str,
) -> anyhow::Result<String> {
    let provider = session.table_provider(table.clone()).await?;
    match provider.downcast_ref::<LanceTable>() {
        Some(lance) => Ok(lance.definition().location.clone()),
        None => anyhow::bail!(
            "{feature} is only supported on Lance-backed tables, but '{table}' is not one"
        ),
    }
}

/// Builds a scalar index on one column. The default type is `btree`.
pub(super) async fn create_index(
    session: &SessionContext,
    table: &TableReference,
    index: &CreateIndex,
) -> anyhow::Result<()> {
    let location = lance_table_location(session, table, "Index management").await?;
    let kind = match &index.using {
        Some(using) => using
            .parse::<ScalarIndexKind>()
            .map_err(|e| anyhow::anyhow!(e))?,
        None => ScalarIndexKind::BTree,
    };
    let warehouse = lance_warehouse(session)?;
    beacon_lance::create_index(&warehouse, &location, &index.column, &index.name, kind).await
}

/// Drops the index with the name `index`.
pub(super) async fn drop_index(
    session: &SessionContext,
    table: &TableReference,
    index: &str,
) -> anyhow::Result<()> {
    let location = lance_table_location(session, table, "Index management").await?;
    let warehouse = lance_warehouse(session)?;
    beacon_lance::drop_index(&warehouse, &location, index).await
}

/// The indexes of `table`.
pub(super) async fn list_indexes(
    session: &SessionContext,
    table: &TableReference,
) -> anyhow::Result<Vec<IndexInfo>> {
    let location = lance_table_location(session, table, "Index management").await?;
    let warehouse = lance_warehouse(session)?;
    beacon_lance::list_indices(&warehouse, &location).await
}

/// Merges small fragments, applies the deletions and removes the versions that `options` allow.
pub(super) async fn compact_table(
    session: &SessionContext,
    table: &TableReference,
    options: &[(String, String)],
) -> anyhow::Result<CompactionReport> {
    let location = lance_table_location(session, table, "Compaction").await?;
    let options = CompactOptions::from_pairs(options)
        .map_err(|e| anyhow::anyhow!("Invalid COMPACT TABLE option: {e}"))?;
    let warehouse = lance_warehouse(session)?;
    beacon_lance::compact_table(&warehouse, &location, &options).await
}
