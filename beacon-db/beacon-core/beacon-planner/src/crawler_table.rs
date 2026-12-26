//! The internal table `__beacon_crawlers`, with one row for each crawler.
//!
//! The definition is JSON, so a new crawler option needs no change of the table. Each read and
//! each write is a SQL statement. The start of Beacon creates the table.

use std::sync::Arc;

use anyhow::Context;
use arrow::array::AsArray;
use beacon_local_catalog::crawler::{CrawlerDefinition, CrawlerStore};
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use datafusion::prelude::SessionContext;

use crate::internal_sql::{internal_table, literal, run};

/// The internal managed table that holds the crawlers.
const CRAWLERS_TABLE: &str = "__beacon_crawlers";

/// Create the crawlers table if it does not exist.
pub async fn ensure_crawlers_table(session: &Arc<SessionContext>) -> anyhow::Result<()> {
    let store = internal_table(session, CRAWLERS_TABLE);
    let sql = format!("CREATE TABLE IF NOT EXISTS {store} (name VARCHAR, definition VARCHAR)");
    run(session, sql).await?;
    Ok(())
}

/// The [`CrawlerStore`] over the internal table.
pub struct CrawlerTable {
    /// Weak, because the session owns the crawler manager and the manager owns this store.
    session: SessionCell,
    /// Held from the read of the stored row to the write, so a name never has two rows.
    write_lock: tokio::sync::Mutex<()>,
}

impl CrawlerTable {
    pub fn new(session: SessionCell) -> Self {
        Self {
            session,
            write_lock: tokio::sync::Mutex::new(()),
        }
    }

    fn session(&self) -> anyhow::Result<Arc<SessionContext>> {
        upgrade_session(&self.session, "crawler store")
    }
}

#[async_trait::async_trait]
impl CrawlerStore for CrawlerTable {
    async fn save(&self, def: &CrawlerDefinition) -> anyhow::Result<()> {
        let session = self.session()?;
        let _guard = self.write_lock.lock().await;
        // The super-user can drop the table while Beacon runs.
        ensure_crawlers_table(&session).await?;

        let store = internal_table(&session, CRAWLERS_TABLE);
        let name = literal(&def.name);
        let definition = literal(&serde_json::to_string(def)?);
        let mut exists = false;
        for (stored, _) in stored_rows(&session).await? {
            exists |= stored == def.name;
        }
        let sql = if exists {
            format!("UPDATE {store} SET definition = {definition} WHERE name = {name}")
        } else {
            format!("INSERT INTO {store} VALUES ({name}, {definition})")
        };
        run(&session, sql)
            .await
            .with_context(|| format!("failed to store crawler '{}'", def.name))?;
        Ok(())
    }

    async fn delete(&self, name: &str) -> anyhow::Result<()> {
        let session = self.session()?;
        let _guard = self.write_lock.lock().await;
        if !session.table_exist(CRAWLERS_TABLE)? {
            return Ok(());
        }
        let store = internal_table(&session, CRAWLERS_TABLE);
        let sql = format!("DELETE FROM {store} WHERE name = {}", literal(name));
        run(&session, sql)
            .await
            .with_context(|| format!("failed to delete crawler '{name}'"))?;
        Ok(())
    }

    async fn load_all(&self) -> anyhow::Result<Vec<CrawlerDefinition>> {
        let mut crawlers = Vec::new();
        for (name, definition) in stored_rows(&self.session()?).await? {
            match serde_json::from_str(&definition) {
                Ok(crawler) => crawlers.push(crawler),
                Err(error) => tracing::error!("Skipped the stored crawler '{name}': {error}"),
            }
        }
        Ok(crawlers)
    }
}

/// Add the crawlers whose names the table does not have. A stored crawler stays.
pub(crate) async fn add_missing_crawlers(
    session: &Arc<SessionContext>,
    crawlers: &[CrawlerDefinition],
) -> anyhow::Result<()> {
    let stored = stored_rows(session).await?;
    let mut rows = Vec::new();
    for crawler in crawlers {
        if stored.iter().any(|(name, _)| *name == crawler.name) {
            continue;
        }
        let definition = serde_json::to_string(crawler)?;
        rows.push(format!(
            "({}, {})",
            literal(&crawler.name),
            literal(&definition)
        ));
    }
    if !rows.is_empty() {
        let store = internal_table(session, CRAWLERS_TABLE);
        let sql = format!("INSERT INTO {store} VALUES {}", rows.join(", "));
        run(session, sql).await?;
    }
    Ok(())
}

/// The name and the JSON definition of each stored crawler.
async fn stored_rows(session: &Arc<SessionContext>) -> anyhow::Result<Vec<(String, String)>> {
    let store = internal_table(session, CRAWLERS_TABLE);
    let sql = format!("SELECT name, definition FROM {store} ORDER BY name");
    let mut rows = Vec::new();
    for batch in run(session, sql).await? {
        let text = "a column of the crawlers table is not text";
        let names = batch.column(0).as_string_opt::<i32>().context(text)?;
        let definitions = batch.column(1).as_string_opt::<i32>().context(text)?;
        for row in 0..batch.num_rows() {
            rows.push((
                names.value(row).to_string(),
                definitions.value(row).to_string(),
            ));
        }
    }
    Ok(rows)
}
