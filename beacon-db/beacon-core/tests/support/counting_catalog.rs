//! A catalog that counts how often a caller lists its names or loads one of its tables.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::datasource::{MemTable, TableType};
use datafusion::error::Result;

const SCHEMA: &str = "public";

/// A catalog with the schema `public` and the tables `obs` and `Mixed`.
#[derive(Debug)]
pub struct CountingCatalog {
    schema: Arc<CountingSchema>,
}

impl CountingCatalog {
    /// Each table has the `BIGINT` column `id` with the rows 1, 2 and 3.
    pub fn new() -> Arc<Self> {
        let schema = CountingSchema {
            tables: [("obs", id_table()), ("Mixed", id_table())],
            listings: AtomicUsize::new(0),
            loads: AtomicUsize::new(0),
        };
        Arc::new(Self {
            schema: Arc::new(schema),
        })
    }

    /// The number of times that a caller read the schema names or the table names.
    pub fn listings(&self) -> usize {
        self.schema.listings.load(Ordering::SeqCst)
    }

    /// The number of table loads until now.
    pub fn loads(&self) -> usize {
        self.schema.loads.load(Ordering::SeqCst)
    }
}

impl CatalogProvider for CountingCatalog {
    fn schema_names(&self) -> Vec<String> {
        self.schema.listings.fetch_add(1, Ordering::SeqCst);
        vec![SCHEMA.to_string()]
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if name != SCHEMA {
            return None;
        }
        Some(self.schema.clone())
    }
}

#[derive(Debug)]
struct CountingSchema {
    tables: [(&'static str, Arc<MemTable>); 2],
    listings: AtomicUsize,
    loads: AtomicUsize,
}

#[async_trait::async_trait]
impl SchemaProvider for CountingSchema {
    fn table_names(&self) -> Vec<String> {
        self.listings.fetch_add(1, Ordering::SeqCst);
        let mut names = Vec::new();
        for (name, _) in &self.tables {
            names.push(name.to_string());
        }
        names
    }

    fn table_exist(&self, name: &str) -> bool {
        for (table, _) in &self.tables {
            if *table == name {
                return true;
            }
        }
        false
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        for (table, provider) in &self.tables {
            if *table == name {
                return Ok(Some(provider.clone()));
            }
        }
        Ok(None)
    }

    async fn table_type(&self, name: &str) -> Result<Option<TableType>> {
        if self.table_exist(name) {
            return Ok(Some(TableType::Base));
        }
        Ok(None)
    }
}

fn id_table() -> Arc<MemTable> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
    let ids = Arc::new(Int64Array::from(vec![1, 2, 3]));
    let batch = RecordBatch::try_new(schema.clone(), vec![ids]).expect("a valid batch");
    Arc::new(MemTable::try_new(schema, vec![vec![batch]]).expect("a valid table"))
}
