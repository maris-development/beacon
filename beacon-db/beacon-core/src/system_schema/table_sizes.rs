//! `beacon.system.table_sizes` — the size of each managed table as SQL.
//!
//! One row for each Lance table in the default schema, also the internal
//! `__beacon_*` tables: they share `beacon.db` with the tables of the user.
//! Each scan opens every table and lists its objects in the store.

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, StringArray, UInt64Array},
    datatypes::{DataType, Field, Schema, SchemaRef},
    record_batch::RecordBatch,
};
use beacon_lance::{LanceTable, LanceWarehouse, TableSize};
use datafusion::{catalog::SchemaProvider, error::DataFusionError, prelude::SessionContext};
use futures::{StreamExt, TryStreamExt};

use super::table::{Snapshot, SystemTable};
use crate::schema_persistence::PersistentSchemaProvider;
use crate::statement_plan::{upgrade_session, SessionCell};

/// The value of the `engine` column: Lance holds every managed table.
const LANCE_ENGINE: &str = "lance";

/// The number of tables that are measured at the same time.
const CONCURRENT_TABLES: usize = 8;

fn table_sizes_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("table_name", DataType::Utf8, false),
        Field::new("engine", DataType::Utf8, false),
        Field::new("row_count", DataType::UInt64, false),
        Field::new("fragment_count", DataType::UInt64, false),
        Field::new("version_count", DataType::UInt64, false),
        Field::new("bytes_on_disk", DataType::UInt64, false),
    ]))
}

/// The default schema.
fn default_schema(ctx: &SessionContext) -> anyhow::Result<Arc<dyn SchemaProvider>> {
    let config = ctx.copied_config();
    let catalog_options = &config.options().catalog;
    ctx.catalog(&catalog_options.default_catalog)
        .and_then(|catalog| catalog.schema(&catalog_options.default_schema))
        .ok_or_else(|| anyhow::anyhow!("the default schema is not registered"))
}

/// The name and the `db://` location of each Lance table in the default schema,
/// in name order.
async fn lance_tables(schema: &Arc<dyn SchemaProvider>) -> anyhow::Result<Vec<(String, String)>> {
    let provider = schema
        .downcast_ref::<PersistentSchemaProvider>()
        .ok_or_else(|| anyhow::anyhow!("the default schema is not the persistent provider"))?;

    let mut names = provider.all_table_names();
    names.sort_unstable();
    let mut tables = Vec::with_capacity(names.len());
    for name in names {
        // A table that a concurrent DROP removed is `None` here.
        let location = provider.table(&name).await?.and_then(|table| {
            table
                .downcast_ref::<LanceTable>()
                .map(|lance| lance.definition().location.clone())
        });
        if let Some(location) = location {
            tables.push((name, location));
        }
    }
    Ok(tables)
}

/// The size of each managed table, in name order.
async fn table_sizes(ctx: &SessionContext) -> anyhow::Result<Vec<(String, TableSize)>> {
    let warehouse = ctx
        .state()
        .config()
        .get_extension::<LanceWarehouse>()
        .ok_or_else(|| anyhow::anyhow!("Lance warehouse is unavailable"))?;
    let schema = default_schema(ctx)?;
    let tables = lance_tables(&schema).await?;
    let mut measurements = Vec::with_capacity(tables.len());
    for (name, location) in tables {
        measurements.push(measure(warehouse.clone(), schema.clone(), name, location));
    }
    let measured: Vec<Option<(String, TableSize)>> = futures::stream::iter(measurements)
        // `buffered` keeps the name order.
        .buffered(CONCURRENT_TABLES)
        .try_collect()
        .await?;
    let mut rows = Vec::with_capacity(measured.len());
    for row in measured.into_iter().flatten() {
        rows.push(row);
    }
    Ok(rows)
}

/// The size of table `name` at `location`, or `None` when a concurrent DROP removed it.
async fn measure(
    warehouse: Arc<LanceWarehouse>,
    schema: Arc<dyn SchemaProvider>,
    name: String,
    location: String,
) -> anyhow::Result<Option<(String, TableSize)>> {
    let size = beacon_lance::table_size(&warehouse, &location).await;
    let exists = size.is_ok() || schema.table_exist(&name);
    keep_unless_dropped(name, size, exists)
}

/// The row of `name`, no row when the measurement failed because the table is gone,
/// or the error of a table that still exists.
fn keep_unless_dropped(
    name: String,
    size: anyhow::Result<TableSize>,
    exists: bool,
) -> anyhow::Result<Option<(String, TableSize)>> {
    match size {
        Ok(size) => Ok(Some((name, size))),
        Err(_) if !exists => Ok(None),
        Err(error) => Err(error),
    }
}

/// `beacon.system.table_sizes` — measured at scan time.
pub(super) fn table_sizes_table(session: SessionCell) -> SystemTable {
    let schema = table_sizes_schema();
    let snapshot_schema = schema.clone();
    let snapshot: Snapshot = Arc::new(move || {
        let session = session.clone();
        let schema = snapshot_schema.clone();
        Box::pin(async move {
            let ctx = upgrade_session(&session, "beacon.system.table_sizes")
                .map_err(|error| DataFusionError::External(error.into()))?;
            let rows = table_sizes(&ctx)
                .await
                .map_err(|error| DataFusionError::External(error.into()))?;
            let names: StringArray = rows.iter().map(|(name, _)| Some(name.as_str())).collect();
            let engines: StringArray = rows.iter().map(|_| Some(LANCE_ENGINE)).collect();
            let column = |value: fn(&TableSize) -> u64| -> ArrayRef {
                Arc::new(UInt64Array::from_iter_values(
                    rows.iter().map(|(_, size)| value(size)),
                ))
            };
            Ok(RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(names) as ArrayRef,
                    Arc::new(engines),
                    column(|size| size.rows),
                    column(|size| size.fragments),
                    column(|size| size.versions),
                    column(|size| size.bytes),
                ],
            )?)
        })
    });
    SystemTable::new(schema, snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failed_measurement_of_a_dropped_table_gives_no_row() {
        let error = anyhow::anyhow!("Failed to open Lance dataset");
        let kept = keep_unless_dropped("gone".to_string(), Err(error), false)
            .expect("a dropped table is not an error");
        assert!(kept.is_none());
    }

    #[test]
    fn a_failed_measurement_of_an_existing_table_is_an_error() {
        let error = anyhow::anyhow!("Failed to open Lance dataset");
        assert!(keep_unless_dropped("here".to_string(), Err(error), true).is_err());
    }
}
