//! The store of the crawler definitions, as the manager sees it.

use super::definition::CrawlerDefinition;

/// Keeps the crawler definitions of a database.
///
/// The planner crate implements this trait with SQL. This crate is below the planner, so it knows
/// only the trait.
#[async_trait::async_trait]
pub trait CrawlerStore: Send + Sync {
    /// Store `def`. It replaces the definition with the same name.
    async fn save(&self, def: &CrawlerDefinition) -> anyhow::Result<()>;

    /// Remove the definition of `name`. A missing definition is not an error.
    async fn delete(&self, name: &str) -> anyhow::Result<()>;

    /// Every stored definition. An unreadable one is logged and skipped.
    async fn load_all(&self) -> anyhow::Result<Vec<CrawlerDefinition>>;
}
