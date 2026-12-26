//! The internal tables with one row for each name, such as the crawlers.
//!
//! The definition is JSON, so a new option needs no change of the table. Each read and each write
//! is a SQL statement. The start of Beacon creates the tables.

use std::sync::Arc;

use anyhow::Context;
use arrow::array::AsArray;
use datafusion::prelude::SessionContext;

use crate::internal_sql::{internal_table, literal, run};

/// The internal managed table with this name. It has the columns `name` and `definition`.
///
/// The caller of a write holds a lock, so a name never has two rows.
pub(crate) struct DefinitionTable(pub(crate) &'static str);

impl DefinitionTable {
    /// Create the table if it does not exist.
    pub(crate) async fn ensure(&self, session: &Arc<SessionContext>) -> anyhow::Result<()> {
        let store = internal_table(session, self.0);
        let sql = format!("CREATE TABLE IF NOT EXISTS {store} (name VARCHAR, definition VARCHAR)");
        run(session, sql).await?;
        Ok(())
    }

    /// The name and the JSON of each row, sorted by name. A missing table has no rows.
    pub(crate) async fn rows(
        &self,
        session: &Arc<SessionContext>,
    ) -> anyhow::Result<Vec<(String, String)>> {
        let store = internal_table(session, self.0);
        if !session.table_exist(store.as_str())? {
            return Ok(Vec::new());
        }
        let sql = format!("SELECT name, definition FROM {store} ORDER BY name");
        let mut rows = Vec::new();
        for batch in run(session, sql).await? {
            let names = batch.column(0).as_string_opt::<i32>();
            let definitions = batch.column(1).as_string_opt::<i32>();
            let (names, definitions) = names
                .zip(definitions)
                .with_context(|| format!("a column of {} is not text", self.0))?;
            for row in 0..batch.num_rows() {
                rows.push((
                    names.value(row).to_string(),
                    definitions.value(row).to_string(),
                ));
            }
        }
        Ok(rows)
    }

    /// The JSON of the row `name`.
    pub(crate) async fn load(
        &self,
        session: &Arc<SessionContext>,
        name: &str,
    ) -> anyhow::Result<Option<String>> {
        for (stored, definition) in self.rows(session).await? {
            if stored == name {
                return Ok(Some(definition));
            }
        }
        Ok(None)
    }

    /// Add or change the row `name`.
    pub(crate) async fn save(
        &self,
        session: &Arc<SessionContext>,
        name: &str,
        definition: &str,
    ) -> anyhow::Result<()> {
        // The super-user can drop the table while Beacon runs.
        self.ensure(session).await?;
        let store = internal_table(session, self.0);
        let exists = self.load(session, name).await?.is_some();
        let (name, definition) = (literal(name), literal(definition));
        let sql = if exists {
            format!("UPDATE {store} SET definition = {definition} WHERE name = {name}")
        } else {
            format!("INSERT INTO {store} VALUES ({name}, {definition})")
        };
        run(session, sql).await?;
        Ok(())
    }

    /// Delete the row `name`. Returns whether there was one.
    pub(crate) async fn delete(
        &self,
        session: &Arc<SessionContext>,
        name: &str,
    ) -> anyhow::Result<bool> {
        if self.load(session, name).await?.is_none() {
            return Ok(false);
        }
        let store = internal_table(session, self.0);
        let sql = format!("DELETE FROM {store} WHERE name = {}", literal(name));
        run(session, sql).await?;
        Ok(true)
    }
}
