//! The internal table `__beacon_catalogs`, with one row for each attached catalog.
//!
//! The definition is JSON, so a new option needs no change of the table. The callers of a write
//! hold the [`AttachLock`](beacon_catalog::attached_catalogs::AttachLock).

use std::sync::Arc;

use anyhow::Context;
use arrow::array::AsArray;
use beacon_catalog::attached_catalogs::default_catalog;
use beacon_catalog::catalog_definition::CatalogDefinition;
use datafusion::common::TableReference;
use datafusion::prelude::SessionContext;

use crate::internal_sql::{literal, run};

/// The internal managed table that holds the attached catalogs.
const CATALOGS_TABLE: &str = "__beacon_catalogs";

/// Fixed, because `SET datafusion.catalog.default_schema` must not hide the table.
const CATALOGS_SCHEMA: &str = "public";

/// One row of the table.
pub(crate) struct CatalogRow {
    pub(crate) name: String,
    pub(crate) catalog_type: String,
    pub(crate) definition: String,
}

/// The full SQL name of the table.
fn store_name(session: &SessionContext) -> String {
    let catalog = default_catalog(session);
    format!("\"{catalog}\".\"{CATALOGS_SCHEMA}\".\"{CATALOGS_TABLE}\"")
}

/// Create the catalogs table if it does not exist.
pub async fn ensure_catalogs_table(session: &Arc<SessionContext>) -> anyhow::Result<()> {
    let store = store_name(session);
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {store} (name VARCHAR, type VARCHAR, definition VARCHAR)"
    );
    run(session, sql).await?;
    Ok(())
}

/// Add or change the row of the catalog `name`.
pub(crate) async fn save(
    session: &Arc<SessionContext>,
    name: &str,
    definition: &CatalogDefinition,
) -> anyhow::Result<()> {
    // The super-user can drop the table while Beacon runs.
    ensure_catalogs_table(session).await?;
    let exists = load(session, name).await?.is_some();
    let store = store_name(session);
    let name = literal(name);
    let catalog_type = literal(&definition.catalog_type);
    let definition = literal(&definition.to_json()?);
    let sql = if exists {
        format!(
            "UPDATE {store} SET type = {catalog_type}, definition = {definition} \
             WHERE name = {name}"
        )
    } else {
        format!("INSERT INTO {store} VALUES ({name}, {catalog_type}, {definition})")
    };
    run(session, sql).await?;
    Ok(())
}

/// Delete the row of the catalog `name`. Returns whether there was one.
pub(crate) async fn delete(session: &Arc<SessionContext>, name: &str) -> anyhow::Result<bool> {
    if load(session, name).await?.is_none() {
        return Ok(false);
    }
    let store = store_name(session);
    let sql = format!("DELETE FROM {store} WHERE name = {}", literal(name));
    run(session, sql).await?;
    Ok(true)
}

/// The row of the catalog `name`.
pub(crate) async fn load(
    session: &Arc<SessionContext>,
    name: &str,
) -> anyhow::Result<Option<CatalogRow>> {
    for row in load_all(session).await? {
        if row.name == name {
            return Ok(Some(row));
        }
    }
    Ok(None)
}

/// Each row, sorted by name. A missing table has no rows.
pub(crate) async fn load_all(session: &Arc<SessionContext>) -> anyhow::Result<Vec<CatalogRow>> {
    let table = TableReference::full(default_catalog(session), CATALOGS_SCHEMA, CATALOGS_TABLE);
    if !session.table_exist(table)? {
        return Ok(Vec::new());
    }
    let store = store_name(session);
    let sql = format!("SELECT name, type, definition FROM {store} ORDER BY name");
    let mut rows = Vec::new();
    for batch in run(session, sql).await? {
        let text = "a column of the catalogs table is not text";
        let names = batch.column(0).as_string_opt::<i32>().context(text)?;
        let types = batch.column(1).as_string_opt::<i32>().context(text)?;
        let definitions = batch.column(2).as_string_opt::<i32>().context(text)?;
        for row in 0..batch.num_rows() {
            rows.push(CatalogRow {
                name: names.value(row).to_string(),
                catalog_type: types.value(row).to_string(),
                definition: definitions.value(row).to_string(),
            });
        }
    }
    Ok(rows)
}
