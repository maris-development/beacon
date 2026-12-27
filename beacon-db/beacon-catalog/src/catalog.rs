//! The concrete type of each catalog in a session.
//!
//! [`BeaconCatalog`] locks the table name, checks what has that name, and then lets the
//! [`CatalogOperations`] below it do the work. So a catalog that somebody adds needs no lock and no
//! check for `IF EXISTS`.

use std::future::Future;
use std::sync::Arc;

use beacon_datafusion_ext::table_ext::{TableDefinition, INTERNAL_TABLE_PREFIX};
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::TableReference;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::{CreateExternalTable, CreateView};

use crate::name_lock::{LockedName, NameLocks};
use crate::name_rule::check_new_name;
use crate::operations::{
    CatalogOperations, CompactionReport, CrawledTable, CreateIndex, CreateTable, IndexInfo,
    ObjectKind, SchemaChange,
};
use crate::run_to_end::run_to_end;

/// A catalog in the session. A clone shares the locks.
///
/// Only one statement at a time changes a table name. A cancel stops a statement that waits for the
/// name. It does not stop `CREATE TABLE`, `ALTER TABLE` and `DROP` after that, so they are never
/// half done.
#[derive(Debug, Clone)]
pub struct BeaconCatalog {
    operations: Arc<dyn CatalogOperations>,
    names: NameLocks,
}

impl BeaconCatalog {
    pub fn new(operations: Arc<dyn CatalogOperations>) -> Self {
        Self {
            operations,
            names: NameLocks::default(),
        }
    }

    async fn lock(&self, table: &TableReference) -> LockedName {
        self.names.lock(table).await
    }

    /// `CREATE TABLE`: makes an empty table and returns it. For `AS SELECT`, the caller inserts the
    /// rows.
    ///
    /// Returns `None` when the name is in use and `if_not_exists` is set.
    pub async fn create_table(
        &self,
        table: &TableReference,
        request: CreateTable,
        if_not_exists: bool,
    ) -> anyhow::Result<Option<Arc<dyn TableProvider>>> {
        let name = self.lock(table).await;
        match self.operations.find(table).await? {
            Some(_) if if_not_exists => return Ok(None),
            Some(kind) => return Err(already_exists("Table", table, kind)),
            None => {}
        }
        check_new_name("Table", table.table())?;
        let operations = self.operations.clone();
        let table = table.clone();
        run_to_end(async move {
            let _name = name;
            Ok(Some(operations.create_table(&table, request).await?))
        })
        .await
    }

    /// `CREATE EXTERNAL TABLE`. `OR REPLACE` does not replace a view.
    pub async fn create_external_table(&self, command: &CreateExternalTable) -> anyhow::Result<()> {
        let table = &command.name;
        let _name = self.lock(table).await;
        match self.operations.find(table).await? {
            Some(ObjectKind::View) if command.or_replace => {
                anyhow::bail!("'{table}' is a view; run DROP VIEW first")
            }
            Some(_) if command.or_replace => {}
            Some(_) if command.if_not_exists => return Ok(()),
            Some(kind) => return Err(already_exists("Table", table, kind)),
            None => {}
        }
        check_new_name("Table", table.table())?;
        self.operations.create_external_table(command).await
    }

    /// `CREATE VIEW`. `OR REPLACE` does not replace a table.
    pub async fn create_view(&self, command: &CreateView) -> anyhow::Result<()> {
        let table = &command.name;
        let _name = self.lock(table).await;
        match self.operations.find(table).await? {
            Some(ObjectKind::Table) if command.or_replace => {
                anyhow::bail!("'{table}' is not a view; run DROP TABLE first")
            }
            Some(kind) if !command.or_replace => return Err(already_exists("View", table, kind)),
            _ => {}
        }
        check_new_name("View", table.table())?;
        self.operations.create_view(command).await
    }

    /// `CREATE MATERIALIZED VIEW`: runs `query` and stores its rows.
    pub async fn create_materialized_view(
        &self,
        table: &TableReference,
        query: &str,
    ) -> anyhow::Result<()> {
        let _name = self.lock(table).await;
        if let Some(kind) = self.operations.find(table).await? {
            return Err(already_exists("Materialized view", table, kind));
        }
        check_new_name("Materialized view", table.table())?;
        self.operations.create_materialized_view(table, query).await
    }

    /// `DROP TABLE`, for a table or a view. `then` runs after the drop, before another statement can
    /// take the name.
    pub async fn drop_table(
        &self,
        table: &TableReference,
        if_exists: bool,
        then: impl Future<Output = ()> + Send + 'static,
    ) -> anyhow::Result<()> {
        let name = self.lock(table).await;
        if self.operations.find(table).await?.is_none() {
            anyhow::ensure!(if_exists, "Table '{table}' does not exist");
            return Ok(());
        }
        let operations = self.operations.clone();
        let table = table.clone();
        run_to_end(async move {
            let dropped = operations.drop_table(&table).await;
            // The delete of the data can fail after the table is gone.
            if dropped.is_ok() || matches!(operations.find(&table).await, Ok(None)) {
                let _name = keep_unless_internal(&table, name);
                then.await;
            }
            dropped
        })
        .await
    }

    /// `DROP VIEW`. `then` runs after the drop, before another statement can take the name.
    pub async fn drop_view(
        &self,
        table: &TableReference,
        if_exists: bool,
        then: impl Future<Output = ()> + Send + 'static,
    ) -> anyhow::Result<()> {
        let name = self.lock(table).await;
        match self.operations.find(table).await? {
            Some(ObjectKind::View) => {}
            Some(_) => anyhow::bail!("'{table}' is not a view; use DROP TABLE"),
            None if if_exists => return Ok(()),
            None => anyhow::bail!("View '{table}' does not exist"),
        }
        let operations = self.operations.clone();
        let table = table.clone();
        run_to_end(async move {
            operations.drop_view(&table).await?;
            let _name = keep_unless_internal(&table, name);
            then.await;
            Ok(())
        })
        .await
    }

    /// `ALTER TABLE`: applies the changes in order. `then` runs after them, before another statement
    /// can change the table.
    pub async fn alter_table(
        &self,
        table: &TableReference,
        changes: Vec<SchemaChange>,
        then: impl Future<Output = anyhow::Result<()>> + Send + 'static,
    ) -> anyhow::Result<()> {
        let name = self.lock(table).await;
        anyhow::ensure!(
            self.operations.find(table).await?.is_some(),
            "Table '{table}' does not exist"
        );
        let change = self.operations.alter_table(table, changes).await?;
        let table = table.clone();
        run_to_end(async move {
            change.await?;
            let _name = keep_unless_internal(&table, name);
            then.await
        })
        .await
    }

    /// `REFRESH` of an external table or a materialized view.
    pub async fn refresh_table(&self, table: &TableReference) -> anyhow::Result<()> {
        let _name = self.lock(table).await;
        anyhow::ensure!(
            self.operations.find(table).await?.is_some(),
            "'{table}' does not exist"
        );
        self.operations.refresh_table(table).await
    }

    /// Registers a table that `crawler` found, or updates it. It leaves the table of another owner.
    pub async fn register_crawled_table(
        &self,
        table: &TableReference,
        crawler: &str,
        definition: Arc<dyn TableDefinition>,
    ) -> anyhow::Result<CrawledTable> {
        let _name = self.lock(table).await;
        self.operations
            .register_crawled_table(table, crawler, definition)
            .await
    }

    /// `CREATE INDEX`.
    pub async fn create_index(
        &self,
        table: &TableReference,
        index: CreateIndex,
    ) -> anyhow::Result<()> {
        self.operations.create_index(table, index).await
    }

    /// `DROP INDEX`, with the name of the index.
    pub async fn drop_index(&self, table: &TableReference, index: &str) -> anyhow::Result<()> {
        self.operations.drop_index(table, index).await
    }

    /// `SHOW INDEXES`.
    pub async fn list_indexes(&self, table: &TableReference) -> anyhow::Result<Vec<IndexInfo>> {
        self.operations.list_indexes(table).await
    }

    /// `COMPACT TABLE`, with the pairs of its `WITH` clause.
    pub async fn compact_table(
        &self,
        table: &TableReference,
        options: &[(String, String)],
    ) -> anyhow::Result<CompactionReport> {
        self.operations.compact_table(table, options).await
    }
}

/// Frees the name of an internal table, and keeps each other name.
///
/// The work after a drop changes the comments. That can create `__beacon_comments`, which locks that
/// name. A `DROP` of it that kept the name could then wait forever.
fn keep_unless_internal(table: &TableReference, name: LockedName) -> Option<LockedName> {
    (!table.table().starts_with(INTERNAL_TABLE_PREFIX)).then_some(name)
}

/// The error of a `CREATE` for a name that is in use. `subject` is what the statement makes.
fn already_exists(subject: &str, table: &TableReference, kind: ObjectKind) -> anyhow::Error {
    let table = table.table();
    if kind == ObjectKind::DefaultTable {
        // The user did not make this table, so the text says how to free the name.
        return anyhow::anyhow!(
            "{subject} '{table}' already exists. Beacon creates it at startup as the default \
             table. Run `DROP TABLE \"{table}\"` first to take the name."
        );
    }
    anyhow::anyhow!("{subject} '{table}' already exists")
}

impl CatalogProvider for BeaconCatalog {
    fn schema_names(&self) -> Vec<String> {
        self.operations.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.operations.schema(name)
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> DataFusionResult<Option<Arc<dyn SchemaProvider>>> {
        self.operations.register_schema(name, schema)
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> DataFusionResult<Option<Arc<dyn SchemaProvider>>> {
        self.operations.deregister_schema(name, cascade)
    }
}

#[cfg(test)]
#[path = "tests/catalog.rs"]
mod tests;
