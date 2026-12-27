//! The catalog type `shelf`, so a test of `ATTACH` needs no remote.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use beacon_catalog::catalog_type::{CatalogSource, CatalogType};
use beacon_catalog::operations::CatalogOperations;
use beacon_datafusion_ext::secrets::SecretType;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::catalog::{
    CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
};
use datafusion::datasource::empty::EmptyTable;
use tokio::sync::watch;

/// What a [`ShelfType`] does when Beacon opens a catalog.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Gate {
    Open,
    /// Wait until the gate changes.
    Hold,
    Closed,
}

/// Its only option is `token`, and `open` is the only right value. Each catalog has the empty table
/// `public.t`.
#[derive(Debug)]
pub struct ShelfType {
    gate: watch::Sender<Gate>,
    opens: watch::Sender<usize>,
}

impl ShelfType {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            gate: watch::Sender::new(Gate::Open),
            opens: watch::Sender::new(0),
        })
    }

    pub fn set(&self, gate: Gate) {
        self.gate.send_replace(gate);
    }

    /// The number of times that Beacon opened a catalog.
    pub fn opens(&self) -> usize {
        *self.opens.borrow()
    }

    /// Waits for the open with this number.
    pub async fn opened(&self, number: usize) {
        let mut opens = self.opens.subscribe();
        opens.wait_for(|opens| *opens >= number).await.unwrap();
    }
}

#[async_trait]
impl CatalogType for ShelfType {
    fn name(&self) -> &str {
        "shelf"
    }

    fn source(
        &self,
        url: &str,
        options: BTreeMap<String, String>,
    ) -> anyhow::Result<CatalogSource> {
        let mut source = CatalogSource::new(url);
        for (name, value) in options {
            anyhow::ensure!(name == "token", "the type 'shelf' has no option '{name}'");
            source.credential.insert(name, value);
        }
        Ok(source)
    }

    fn accepts_secret(&self, secret_type: SecretType) -> bool {
        secret_type == SecretType::Beacon
    }

    async fn open(&self, source: &CatalogSource) -> anyhow::Result<Arc<dyn CatalogOperations>> {
        self.opens.send_modify(|opens| *opens += 1);
        let mut gate = self.gate.subscribe();
        let gate = *gate.wait_for(|gate| *gate != Gate::Hold).await?;
        anyhow::ensure!(gate == Gate::Open, "the shelf is closed");
        let token = source.credential.get("token");
        anyhow::ensure!(token == Some("open"), "the shelf refuses the token");

        let columns = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let schema = MemorySchemaProvider::new();
        schema.register_table(
            "t".to_string(),
            Arc::new(EmptyTable::new(Arc::new(columns))),
        )?;
        let shelf = Shelf(MemoryCatalogProvider::new());
        shelf.0.register_schema("public", Arc::new(schema))?;
        Ok(Arc::new(shelf))
    }
}

#[derive(Debug)]
struct Shelf(MemoryCatalogProvider);

impl CatalogProvider for Shelf {
    fn schema_names(&self) -> Vec<String> {
        self.0.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.0.schema(name)
    }
}

impl CatalogOperations for Shelf {}
