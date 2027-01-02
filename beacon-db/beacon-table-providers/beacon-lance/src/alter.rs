//! Schema evolution for managed Lance tables (`ALTER TABLE`).
//!
//! Maps beacon's `ALTER TABLE` operations onto Lance's native schema-evolution
//! API: `add_columns` (all-null new columns), `drop_columns`, and `alter_columns`
//! (rename / cast). Each change is its own atomic dataset version, so existing
//! data is preserved without a table rebuild — unlike the Iceberg path.

use std::sync::Arc;

use arrow::datatypes::{Field, Schema as ArrowSchema};
use beacon_catalog::operations::SchemaChange;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{ColumnAlteration, NewColumnTransform};
use tokio::sync::OwnedMutexGuard;

use crate::io::lance_compatible_type;
use crate::warehouse::LanceWarehouse;

/// Apply `changes` in order to the Lance table at `uri`.
///
/// `_lock` is the lock of `uri` from [`LanceWarehouse::lock`], so no other write runs. The caller
/// waits for it, because a cancel must stop that wait but not the changes.
pub async fn alter_table(
    warehouse: &LanceWarehouse,
    uri: &str,
    changes: &[SchemaChange],
    _lock: OwnedMutexGuard<()>,
) -> anyhow::Result<()> {
    tracing::info!(uri = %uri, changes = changes.len(), "altering Lance table");

    let mut dataset = DatasetBuilder::from_uri(uri)
        .with_session(warehouse.session())
        .load()
        .await
        .map_err(|e| anyhow::anyhow!("Failed to open Lance dataset '{uri}': {e}"))?;

    for change in changes {
        match change {
            SchemaChange::AddColumn { name, data_type } => {
                // New columns are nullable so existing rows read NULL. Widen Arrow
                // "view" types (Utf8View/BinaryView from DataFusion) to the
                // non-view types Lance can store, matching the write path.
                let schema = Arc::new(ArrowSchema::new(vec![Field::new(
                    name,
                    lance_compatible_type(data_type),
                    true,
                )]));
                dataset
                    .add_columns(NewColumnTransform::AllNulls(schema), None, None)
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to add column '{name}': {e}"))?;
            }
            SchemaChange::DropColumn { name } => {
                dataset
                    .drop_columns(&[name.as_str()])
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to drop column '{name}': {e}"))?;
            }
            SchemaChange::RenameColumn { from, to } => {
                let alteration = ColumnAlteration::new(from.clone()).rename(to.clone());
                dataset
                    .alter_columns(&[alteration])
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to rename column '{from}': {e}"))?;
            }
            SchemaChange::AlterColumnType { name, data_type } => {
                let alteration =
                    ColumnAlteration::new(name.clone()).cast_to(lance_compatible_type(data_type));
                dataset
                    .alter_columns(&[alteration])
                    .await
                    .map_err(|e| anyhow::anyhow!("Failed to alter column type '{name}': {e}"))?;
            }
        }
    }

    Ok(())
}
