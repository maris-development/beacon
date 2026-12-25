//! The catalog `beacon`: the tables and views that this instance stores itself.

mod storage;

use std::sync::Arc;

use async_trait::async_trait;
use beacon_datafusion_ext::catalog::{CatalogOperations, CompactionReport, CreateIndex, IndexInfo};
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, SchemaProvider};
use datafusion::common::TableReference;
use datafusion::error::Result as DataFusionResult;
use datafusion::prelude::SessionContext;

pub use storage::lance_warehouse;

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
