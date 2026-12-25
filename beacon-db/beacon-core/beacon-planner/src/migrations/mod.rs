//! The migrations that run when Beacon starts.
//!
//! The internal table `__beacon_migrations` holds the name of each migration that is complete, so
//! a migration runs one time per database. To add one, write a [`Migration`] in its own file and
//! add it at the end of [`all`].
//!
//! The migrations run after Beacon loads the tables. A change of the stored table definitions
//! thus cannot be a migration here.

mod comment_files;
mod crawler_files;

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::Context;
use arrow::array::AsArray;
use datafusion::prelude::SessionContext;

use crate::internal_sql::{internal_table, literal, run};

/// The internal managed table that holds the complete migrations.
const MIGRATIONS_TABLE: &str = "__beacon_migrations";

/// One change of the stored state of a database.
#[async_trait::async_trait]
pub trait Migration: Send + Sync {
    /// The name in `__beacon_migrations`. It must never change.
    fn name(&self) -> &'static str;

    /// Do the change. Beacon can stop before it records the name, so a second run must be safe.
    async fn run(&self, session: &Arc<SessionContext>) -> anyhow::Result<()>;
}

/// Every migration, in the order in which they run.
pub fn all() -> Vec<Box<dyn Migration>> {
    vec![
        Box::new(comment_files::CommentFilesToTable),
        Box::new(crawler_files::CrawlerFilesToTable),
    ]
}

/// Run each of `migrations` that this database does not have yet, in order.
///
/// A failure stops the later migrations. The next start tries again.
pub async fn run_pending(
    session: &Arc<SessionContext>,
    migrations: &[Box<dyn Migration>],
) -> anyhow::Result<()> {
    let store = internal_table(session, MIGRATIONS_TABLE);
    let create =
        format!("CREATE TABLE IF NOT EXISTS {store} (name VARCHAR, applied_at TIMESTAMP(3))");
    run(session, create).await?;

    let mut applied = HashSet::new();
    for batch in run(session, format!("SELECT name FROM {store}")).await? {
        let names = batch
            .column(0)
            .as_string_opt::<i32>()
            .with_context(|| format!("the names in {MIGRATIONS_TABLE} are not text"))?;
        for name in names.iter().flatten() {
            applied.insert(name.to_string());
        }
    }

    for migration in migrations {
        let name = migration.name();
        if applied.contains(name) {
            continue;
        }
        migration
            .run(session)
            .await
            .with_context(|| format!("the migration '{name}' failed"))?;
        let record = format!("INSERT INTO {store} VALUES ({}, now())", literal(name));
        run(session, record)
            .await
            .with_context(|| format!("failed to record the migration '{name}'"))?;
        tracing::info!("The migration '{name}' is complete");
    }
    Ok(())
}
