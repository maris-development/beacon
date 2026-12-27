//! The catalog `beacon`: the tables and views that this instance stores itself.

mod external_tables;
mod storage;
mod views;

use std::sync::Arc;

use anyhow::Context;
use async_trait::async_trait;
use beacon_catalog::operations::{
    CatalogOperations, Change, CompactionReport, CrawledTable, CreateIndex, CreateTable, IndexInfo,
    ObjectKind, SchemaChange,
};
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use beacon_datafusion_ext::table_ext::TableDefinition;
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::TableReference;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::{CreateExternalTable, CreateView};
use datafusion::prelude::SessionContext;

pub use storage::lance_warehouse;

use crate::crawler::CRAWLER_OWNER_OPTION;
use crate::schema_persistence::PersistentSchemaProvider;

/// The catalog of the tables, views and files that belong to this Beacon.
#[derive(Debug)]
pub struct LocalCatalog {
    schemas: MemoryCatalogProvider,
    // Weak, because the session holds this catalog and keeps the database file open.
    session: SessionCell,
}

impl LocalCatalog {
    /// A catalog without schemas. An operation fails until `session` is filled.
    pub fn new(session: SessionCell) -> Self {
        Self {
            schemas: MemoryCatalogProvider::new(),
            session,
        }
    }

    fn session(&self) -> anyhow::Result<Arc<SessionContext>> {
        upgrade_session(&self.session, "local catalog")
    }

    /// The schema that holds `table`.
    ///
    /// # Errors
    ///
    /// Returns an error when the catalog has no such schema.
    fn schema_of(&self, table: &TableReference) -> anyhow::Result<Arc<dyn SchemaProvider>> {
        let config = self.session()?.copied_config();
        let options = &config.options().catalog;
        let name = table.schema().unwrap_or(&options.default_schema);
        self.schemas
            .schema(name)
            .with_context(|| format!("the schema '{name}' of '{table}' does not exist"))
    }

    /// The table `table`, if it is loaded.
    async fn loaded(
        &self,
        table: &TableReference,
    ) -> anyhow::Result<Option<Arc<dyn TableProvider>>> {
        let schema = self.schema_of(table)?;
        Ok(match schema.downcast_ref::<PersistentSchemaProvider>() {
            Some(stored) => stored.loaded(table.table()).await,
            None => None,
        })
    }

    /// The stored definition of `table`, also when the table is not loaded. `Null` without one.
    async fn definition(&self, table: &TableReference) -> anyhow::Result<serde_json::Value> {
        let schema = self.schema_of(table)?;
        let Some(stored) = schema.downcast_ref::<PersistentSchemaProvider>() else {
            return Ok(serde_json::Value::Null);
        };
        Ok(serde_json::to_value(
            stored.definition(table.table()).await,
        )?)
    }
}

impl CatalogProvider for LocalCatalog {
    fn schema_names(&self) -> Vec<String> {
        self.schemas.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.schemas.schema(name)
    }

    fn register_schema(
        &self,
        name: &str,
        schema: Arc<dyn SchemaProvider>,
    ) -> DataFusionResult<Option<Arc<dyn SchemaProvider>>> {
        self.schemas.register_schema(name, schema)
    }

    fn deregister_schema(
        &self,
        name: &str,
        cascade: bool,
    ) -> DataFusionResult<Option<Arc<dyn SchemaProvider>>> {
        self.schemas.deregister_schema(name, cascade)
    }
}

#[async_trait]
impl CatalogOperations for LocalCatalog {
    async fn find(&self, table: &TableReference) -> anyhow::Result<Option<ObjectKind>> {
        let schema = self.schema_of(table)?;
        if let Some(stored) = schema.downcast_ref::<PersistentSchemaProvider>() {
            return Ok(stored.kind(table.table()).await);
        }
        Ok(schema
            .table_exist(table.table())
            .then_some(ObjectKind::Table))
    }

    async fn create_table(
        &self,
        table: &TableReference,
        request: CreateTable,
    ) -> anyhow::Result<Arc<dyn TableProvider>> {
        storage::create_table(&*self.session()?, table, request).await
    }

    async fn create_external_table(&self, command: &CreateExternalTable) -> anyhow::Result<()> {
        let stored = self.definition(&command.name).await?;
        // A replacement would keep the data of these tables without a name.
        anyhow::ensure!(
            stored["definition_type"] != "lance"
                && stored["definition_type"] != "materialized_view",
            "'{}' is a managed table; run DROP TABLE first",
            command.name
        );
        let old = self.loaded(&command.name).await?;
        external_tables::create_external_table(&self.session()?, command, old).await
    }

    async fn drop_table(&self, table: &TableReference) -> anyhow::Result<()> {
        let provider = self.loaded(table).await?;
        let stored = self.definition(table).await?;
        storage::drop_table(&*self.session()?, table, provider, &stored).await
    }

    async fn alter_table(
        &self,
        table: &TableReference,
        changes: Vec<SchemaChange>,
    ) -> anyhow::Result<Change> {
        storage::alter_table(self.session()?, table, changes).await
    }

    async fn refresh_table(&self, table: &TableReference) -> anyhow::Result<()> {
        let session = self.session()?;
        let schema = self.schema_of(table)?;
        let unloaded = schema
            .downcast_ref::<PersistentSchemaProvider>()
            .and_then(|stored| stored.unloaded_definition(table.table()));
        if let Some(definition) = unloaded {
            let provider = definition.build_provider(session.clone()).await?;
            session.register_table(table.clone(), provider)?;
            return Ok(());
        }
        views::refresh_table(&session, table).await
    }

    async fn create_view(&self, command: &CreateView) -> anyhow::Result<()> {
        views::create_view(&*self.session()?, command)
    }

    async fn drop_view(&self, table: &TableReference) -> anyhow::Result<()> {
        self.session()?.deregister_table(table.clone())?;
        Ok(())
    }

    async fn create_materialized_view(
        &self,
        table: &TableReference,
        query: &str,
    ) -> anyhow::Result<()> {
        views::create_materialized_view(&self.session()?, table, query).await
    }

    async fn register_crawled_table(
        &self,
        table: &TableReference,
        crawler: &str,
        definition: Arc<dyn TableDefinition>,
    ) -> anyhow::Result<CrawledTable> {
        let present = self.find(table).await?.is_some();
        // Each type of definition that a crawler makes has the key `options`.
        let stored = self.definition(table).await?;
        if present && stored["options"][CRAWLER_OWNER_OPTION] != crawler {
            return Ok(CrawledTable::NotOwned);
        }
        let session = self.session()?;
        let provider = definition.build_provider(session.clone()).await?;
        session.register_table(table.clone(), provider)?;
        Ok(if present {
            CrawledTable::Updated
        } else {
            CrawledTable::Created
        })
    }

    async fn create_index(&self, table: &TableReference, index: CreateIndex) -> anyhow::Result<()> {
        storage::create_index(&*self.session()?, table, &index).await
    }

    async fn drop_index(&self, table: &TableReference, index: &str) -> anyhow::Result<()> {
        storage::drop_index(&*self.session()?, table, index).await
    }

    async fn list_indexes(&self, table: &TableReference) -> anyhow::Result<Vec<IndexInfo>> {
        storage::list_indexes(&*self.session()?, table).await
    }

    async fn compact_table(
        &self,
        table: &TableReference,
        options: &[(String, String)],
    ) -> anyhow::Result<CompactionReport> {
        storage::compact_table(&*self.session()?, table, options).await
    }
}
