//! The interface that each Beacon catalog implements.
//!
//! [`CatalogOperations`] holds what a catalog can do with its tables and views, beside the reads of
//! DataFusion's [`CatalogProvider`]. A [`BeaconCatalog`](crate::catalog::BeaconCatalog) calls it.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use beacon_datafusion_ext::table_ext::TableDefinition;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{CatalogProvider, TableProvider};
use datafusion::common::TableReference;
use datafusion::logical_expr::{CreateExternalTable, CreateView};

/// The part of an operation that must run to its end, also when the statement is cancelled.
pub type Change = Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;

/// What a catalog can do with its tables and views.
///
/// A [`BeaconCatalog`](crate::catalog::BeaconCatalog) calls each operation with a table name that is
/// locked and checked with [`find`](Self::find). So an operation does not look for `IF EXISTS`.
///
/// Each default gives the error of [`not_supported`]. A read-only catalog needs only
/// `impl CatalogOperations for X {}`.
///
/// A table name is the name that the user writes. In a catalog beside the default one, it has the
/// name of the attach as its catalog, and the catalog looks up only the schema and the table.
#[async_trait]
pub trait CatalogOperations: CatalogProvider {
    /// What has the name `table` now. It must not load the table.
    ///
    /// The default knows only tables. A catalog with views has its own version.
    async fn find(&self, table: &TableReference) -> anyhow::Result<Option<ObjectKind>> {
        let Some(schema) = table.schema().and_then(|name| self.schema(name)) else {
            return Ok(None);
        };
        Ok(schema
            .table_exist(table.table())
            .then_some(ObjectKind::Table))
    }

    /// `CREATE TABLE`: makes an empty table and returns it.
    async fn create_table(
        &self,
        table: &TableReference,
        _request: CreateTable,
    ) -> anyhow::Result<Arc<dyn TableProvider>> {
        Err(not_supported("CREATE TABLE", table.catalog()))
    }

    /// `CREATE EXTERNAL TABLE`. The table replaces the one that has the name.
    async fn create_external_table(&self, command: &CreateExternalTable) -> anyhow::Result<()> {
        Err(not_supported(
            "CREATE EXTERNAL TABLE",
            command.name.catalog(),
        ))
    }

    /// `DROP TABLE`, with the data that the catalog owns.
    async fn drop_table(&self, table: &TableReference) -> anyhow::Result<()> {
        Err(not_supported("DROP TABLE", table.catalog()))
    }

    /// `ALTER TABLE`: waits until the table can change, and returns the work that applies the
    /// changes in order.
    async fn alter_table(
        &self,
        table: &TableReference,
        _changes: Vec<SchemaChange>,
    ) -> anyhow::Result<Change> {
        Err(not_supported("ALTER TABLE", table.catalog()))
    }

    /// `REFRESH` of an external table or a materialized view.
    async fn refresh_table(&self, table: &TableReference) -> anyhow::Result<()> {
        Err(not_supported("REFRESH", table.catalog()))
    }

    /// `CREATE VIEW`. The view replaces the one that has the name.
    async fn create_view(&self, command: &CreateView) -> anyhow::Result<()> {
        Err(not_supported("CREATE VIEW", command.name.catalog()))
    }

    /// `DROP VIEW`.
    async fn drop_view(&self, table: &TableReference) -> anyhow::Result<()> {
        Err(not_supported("DROP VIEW", table.catalog()))
    }

    /// `CREATE MATERIALIZED VIEW`: runs `query` and stores its rows.
    async fn create_materialized_view(
        &self,
        table: &TableReference,
        _query: &str,
    ) -> anyhow::Result<()> {
        Err(not_supported("CREATE MATERIALIZED VIEW", table.catalog()))
    }

    /// Registers a table that `crawler` found, or updates it.
    ///
    /// The name can be in use. The catalog leaves a table that `crawler` does not own.
    async fn register_crawled_table(
        &self,
        table: &TableReference,
        _crawler: &str,
        _definition: Arc<dyn TableDefinition>,
    ) -> anyhow::Result<CrawledTable> {
        Err(not_supported("RUN CRAWLER", table.catalog()))
    }

    /// `CREATE INDEX`.
    async fn create_index(
        &self,
        table: &TableReference,
        _index: CreateIndex,
    ) -> anyhow::Result<()> {
        Err(not_supported("CREATE INDEX", table.catalog()))
    }

    /// `DROP INDEX`, with the name of the index.
    async fn drop_index(&self, table: &TableReference, _index: &str) -> anyhow::Result<()> {
        Err(not_supported("DROP INDEX", table.catalog()))
    }

    /// `SHOW INDEXES`.
    async fn list_indexes(&self, table: &TableReference) -> anyhow::Result<Vec<IndexInfo>> {
        Err(not_supported("SHOW INDEXES", table.catalog()))
    }

    /// `COMPACT TABLE`, with the pairs of its `WITH` clause.
    async fn compact_table(
        &self,
        table: &TableReference,
        _options: &[(String, String)],
    ) -> anyhow::Result<CompactionReport> {
        Err(not_supported("COMPACT TABLE", table.catalog()))
    }

    /// `REFRESH CATALOG`: reads the table list again. `catalog` is the name of the attach.
    async fn refresh(&self, catalog: &str) -> anyhow::Result<()> {
        Err(not_supported("REFRESH CATALOG", Some(catalog)))
    }
}

/// The error for a `statement` that a catalog does not support.
pub fn not_supported(statement: &str, catalog: Option<&str>) -> anyhow::Error {
    match catalog {
        Some(catalog) => {
            anyhow::anyhow!("{statement} is not supported in the catalog '{catalog}'")
        }
        None => anyhow::anyhow!("{statement} is not supported in this catalog"),
    }
}

/// What a name in a catalog refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectKind {
    /// A table of any type, also a materialized view.
    Table,
    View,
    /// The empty table that Beacon creates at the start. `OR REPLACE` can take its name.
    DefaultTable,
}

/// What [`CatalogOperations::register_crawled_table`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrawledTable {
    Created,
    Updated,
    /// The name belongs to a table that the crawler does not own.
    NotOwned,
}

/// The table that [`CatalogOperations::create_table`] makes.
#[derive(Debug, Clone)]
pub struct CreateTable {
    pub schema: SchemaRef,
    /// The statement text to store with the table.
    pub definition: Option<String>,
}

/// The index that [`CatalogOperations::create_index`] makes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateIndex {
    pub column: String,
    pub name: String,
    /// The type after `USING`, as the user writes it. The catalog has its own default.
    pub using: Option<String>,
}

/// A single schema change to apply to a table.
#[derive(Debug, Clone)]
pub enum SchemaChange {
    /// Add a new, initially all-null column.
    AddColumn { name: String, data_type: DataType },
    /// Drop an existing column.
    DropColumn { name: String },
    /// Rename a column (values preserved).
    RenameColumn { from: String, to: String },
    /// Cast a column to a new data type.
    AlterColumnType { name: String, data_type: DataType },
}

/// One index of a table.
#[derive(Debug, Clone)]
pub struct IndexInfo {
    pub name: String,
    pub columns: Vec<String>,
}

/// What one `COMPACT TABLE` run did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CompactionReport {
    /// Fragments merged away.
    pub fragments_removed: u64,
    /// Fragments written in their place.
    pub fragments_added: u64,
    /// Files (data and deletion) the compaction superseded.
    pub files_removed: u64,
    /// Files the compaction wrote.
    pub files_added: u64,
    /// Superseded dataset versions the cleanup pass removed.
    pub versions_removed: u64,
    /// Bytes the cleanup pass freed. Zero when no version was old enough, even
    /// after a compaction that rewrote everything.
    pub bytes_removed: u64,
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use beacon_datafusion_ext::table_ext::ViewTableDefinition;
    use datafusion::arrow::datatypes::Schema;
    use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider, SchemaProvider};
    use datafusion::common::{Constraints, DFSchema, TableReference};
    use datafusion::logical_expr::{CreateExternalTable, CreateView, LogicalPlanBuilder};

    use super::*;

    /// A catalog that has no operations.
    #[derive(Debug, Default)]
    struct Empty(MemoryCatalogProvider);

    impl CatalogProvider for Empty {
        fn schema_names(&self) -> Vec<String> {
            self.0.schema_names()
        }

        fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
            self.0.schema(name)
        }

        fn register_schema(
            &self,
            name: &str,
            schema: Arc<dyn SchemaProvider>,
        ) -> datafusion::error::Result<Option<Arc<dyn SchemaProvider>>> {
            self.0.register_schema(name, schema)
        }

        fn deregister_schema(
            &self,
            name: &str,
            cascade: bool,
        ) -> datafusion::error::Result<Option<Arc<dyn SchemaProvider>>> {
            self.0.deregister_schema(name, cascade)
        }
    }

    impl CatalogOperations for Empty {}

    fn obs() -> TableReference {
        TableReference::full("lake", "public", "obs")
    }

    fn external_table() -> CreateExternalTable {
        CreateExternalTable {
            schema: Arc::new(DFSchema::empty()),
            name: obs(),
            locations: vec!["obs/".to_string()],
            file_type: "PARQUET".to_string(),
            table_partition_cols: Vec::new(),
            if_not_exists: true,
            or_replace: false,
            temporary: false,
            definition: None,
            order_exprs: Vec::new(),
            unbounded: false,
            options: Default::default(),
            constraints: Constraints::default(),
            column_defaults: Default::default(),
        }
    }

    fn view() -> CreateView {
        CreateView {
            name: obs(),
            input: Arc::new(LogicalPlanBuilder::empty(true).build().unwrap()),
            or_replace: true,
            definition: None,
            temporary: false,
        }
    }

    fn refusal<T>(result: anyhow::Result<T>) -> String {
        result.err().expect("a refusal").to_string()
    }

    #[tokio::test]
    async fn each_default_names_its_statement() {
        let catalog = Empty::default();
        let table = obs();
        let request = CreateTable {
            schema: Arc::new(Schema::empty()),
            definition: None,
        };
        let index = CreateIndex {
            column: "id".to_string(),
            name: "i".to_string(),
            using: None,
        };

        let crawled = Arc::new(ViewTableDefinition {
            name: "obs".to_string(),
            definition: "SELECT 1".to_string(),
            dependencies: Vec::new(),
        });

        let refusals = [
            refusal(catalog.create_table(&table, request).await),
            refusal(catalog.create_external_table(&external_table()).await),
            refusal(catalog.drop_table(&table).await),
            refusal(catalog.alter_table(&table, Vec::new()).await),
            refusal(catalog.refresh_table(&table).await),
            refusal(catalog.create_view(&view()).await),
            refusal(catalog.drop_view(&table).await),
            refusal(catalog.create_materialized_view(&table, "SELECT 1").await),
            refusal(catalog.register_crawled_table(&table, "c", crawled).await),
            refusal(catalog.create_index(&table, index).await),
            refusal(catalog.drop_index(&table, "i").await),
            refusal(catalog.list_indexes(&table).await),
            refusal(catalog.compact_table(&table, &[]).await),
            refusal(catalog.refresh("lake").await),
        ];

        let statements = [
            "CREATE TABLE",
            "CREATE EXTERNAL TABLE",
            "DROP TABLE",
            "ALTER TABLE",
            "REFRESH",
            "CREATE VIEW",
            "DROP VIEW",
            "CREATE MATERIALIZED VIEW",
            "RUN CRAWLER",
            "CREATE INDEX",
            "DROP INDEX",
            "SHOW INDEXES",
            "COMPACT TABLE",
            "REFRESH CATALOG",
        ];
        for (refusal, statement) in refusals.iter().zip(statements) {
            let expected = format!("{statement} is not supported in the catalog 'lake'");
            assert_eq!(refusal, &expected);
        }
    }

    #[tokio::test]
    async fn a_name_without_a_catalog_has_a_text() {
        let view = TableReference::bare("v");
        assert_eq!(
            refusal(Empty::default().drop_view(&view).await),
            "DROP VIEW is not supported in this catalog"
        );
    }
}
