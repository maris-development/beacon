//! The internal table `__beacon_crawlers`, with one row for each crawler.

use std::sync::Arc;

use anyhow::Context;
use beacon_local_catalog::crawler::{CrawlerDefinition, CrawlerStore};
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use datafusion::prelude::SessionContext;

use crate::definition_table::DefinitionTable;
use crate::internal_sql::{internal_table, literal, run};

const CRAWLERS: DefinitionTable = DefinitionTable("__beacon_crawlers");

/// Create the crawlers table if it does not exist.
pub async fn ensure_crawlers_table(session: &Arc<SessionContext>) -> anyhow::Result<()> {
    CRAWLERS.ensure(session).await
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
        let definition = serde_json::to_string(def)?;
        CRAWLERS
            .save(&session, &def.name, &definition)
            .await
            .with_context(|| format!("failed to store crawler '{}'", def.name))
    }

    async fn delete(&self, name: &str) -> anyhow::Result<()> {
        let session = self.session()?;
        let _guard = self.write_lock.lock().await;
        CRAWLERS
            .delete(&session, name)
            .await
            .with_context(|| format!("failed to delete crawler '{name}'"))?;
        Ok(())
    }

    async fn load_all(&self) -> anyhow::Result<Vec<CrawlerDefinition>> {
        let mut crawlers = Vec::new();
        for (name, definition) in CRAWLERS.rows(&self.session()?).await? {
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
    let stored = CRAWLERS.rows(session).await?;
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
        let store = internal_table(session, CRAWLERS.0);
        let sql = format!("INSERT INTO {store} VALUES {}", rows.join(", "));
        run(session, sql).await?;
    }
    Ok(())
}
