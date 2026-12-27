//! The interface that each Beacon catalog implements.
//!
//! [`CatalogOperations`] holds what a catalog can do with its tables and views, beside the reads of
//! DataFusion's [`CatalogProvider`]. [`BeaconCatalog`] is the concrete type in the session, so a
//! downcast finds the operations of a catalog by its name.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::TableReference;
use datafusion::error::Result as DataFusionResult;
use datafusion::logical_expr::{CreateExternalTable, CreateView};

use crate::name_lock::{LockedName, NameLocks};

/// A catalog in the session. It makes the operations reachable from the name of the catalog, and has
/// one lock for each table name.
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

    /// Waits until no other statement changes `table`, and locks its name.
    pub async fn lock(&self, table: &TableReference) -> LockedName {
        self.names.lock(table).await
    }

    /// The catalog that does the work.
    pub fn operations(&self) -> &Arc<dyn CatalogOperations> {
        &self.operations
    }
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

/// What a catalog can do with its tables and views.
///
/// Each default gives the error of [`not_supported`], also for `IF EXISTS`. A read-only catalog
/// needs only `impl CatalogOperations for X {}`.
///
/// A table name is the name that the user writes. In a catalog beside the default one, it has the
/// name of the attach as its catalog, and the catalog looks up only the schema and the table.
#[async_trait]
pub trait CatalogOperations: CatalogProvider {
    /// `CREATE TABLE`: makes an empty table and returns it.
    ///
    /// Returns `None` when the table exists and the request has `if_not_exists`. For `AS SELECT`,
    /// the caller inserts the rows into the returned table.
    async fn create_table(
        &self,
        table: &TableReference,
        _request: CreateTable,
    ) -> anyhow::Result<Option<Arc<dyn TableProvider>>> {
        Err(not_supported("CREATE TABLE", table.catalog()))
    }

    /// `CREATE EXTERNAL TABLE`, with `IF NOT EXISTS` and `OR REPLACE` in the command.
    async fn create_external_table(&self, command: &CreateExternalTable) -> anyhow::Result<()> {
        Err(not_supported(
            "CREATE EXTERNAL TABLE",
            command.name.catalog(),
        ))
    }

    /// `DROP TABLE`, with the data that the catalog owns.
    async fn drop_table(&self, table: &TableReference, _if_exists: bool) -> anyhow::Result<()> {
        Err(not_supported("DROP TABLE", table.catalog()))
    }

    /// `ALTER TABLE`: applies the changes in order.
    async fn alter_table(
        &self,
        table: &TableReference,
        _changes: &[SchemaChange],
    ) -> anyhow::Result<()> {
        Err(not_supported("ALTER TABLE", table.catalog()))
    }

    /// `REFRESH` of an external table or a materialized view.
    async fn refresh_table(&self, table: &TableReference) -> anyhow::Result<()> {
        Err(not_supported("REFRESH", table.catalog()))
    }

    /// `CREATE VIEW`, with `OR REPLACE` in the command.
    async fn create_view(&self, command: &CreateView) -> anyhow::Result<()> {
        Err(not_supported("CREATE VIEW", command.name.catalog()))
    }

    /// `DROP VIEW`.
    async fn drop_view(&self, table: &TableReference, _if_exists: bool) -> anyhow::Result<()> {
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

/// The table that [`CatalogOperations::create_table`] makes.
#[derive(Debug, Clone)]
pub struct CreateTable {
    pub schema: SchemaRef,
    pub if_not_exists: bool,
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
    use std::time::Duration;

    use datafusion::arrow::datatypes::Schema;
    use datafusion::catalog::{
        CatalogProvider, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
    };
    use datafusion::common::{Constraints, DFSchema, TableReference};
    use datafusion::datasource::empty::EmptyTable;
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

    fn refusal<T: std::fmt::Debug>(result: anyhow::Result<T>) -> String {
        result.expect_err("a refusal").to_string()
    }

    #[tokio::test]
    async fn each_default_names_its_statement() {
        let catalog = Empty::default();
        let table = obs();
        let request = CreateTable {
            schema: Arc::new(Schema::empty()),
            if_not_exists: true,
            definition: None,
        };
        let index = CreateIndex {
            column: "id".to_string(),
            name: "i".to_string(),
            using: None,
        };

        let refusals = [
            refusal(catalog.create_table(&table, request).await),
            refusal(catalog.create_external_table(&external_table()).await),
            refusal(catalog.drop_table(&table, false).await),
            refusal(catalog.alter_table(&table, &[]).await),
            refusal(catalog.refresh_table(&table).await),
            refusal(catalog.create_view(&view()).await),
            refusal(catalog.drop_view(&table, false).await),
            refusal(catalog.create_materialized_view(&table, "SELECT 1").await),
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
    async fn if_exists_does_not_hide_a_refusal() {
        let catalog = Empty::default();
        assert!(catalog.drop_table(&obs(), true).await.is_err());
        assert!(catalog.drop_view(&obs(), true).await.is_err());
    }

    #[tokio::test]
    async fn a_name_without_a_catalog_has_a_text() {
        let view = TableReference::bare("v");
        assert_eq!(
            refusal(Empty::default().drop_view(&view, false).await),
            "DROP VIEW is not supported in this catalog"
        );
    }

    #[test]
    fn the_struct_passes_the_schemas_on() {
        let inner = Arc::new(Empty::default());
        let catalog = BeaconCatalog::new(inner.clone());
        let schema: Arc<dyn SchemaProvider> = Arc::new(MemorySchemaProvider::new());

        catalog.register_schema("public", schema.clone()).unwrap();
        assert_eq!(inner.schema_names(), ["public"]);
        assert_eq!(catalog.schema_names(), ["public"]);
        assert!(Arc::ptr_eq(&catalog.schema("public").unwrap(), &schema));

        // A schema with a table goes only with `cascade`.
        let table = Arc::new(EmptyTable::new(Arc::new(Schema::empty())));
        let full: Arc<dyn SchemaProvider> = Arc::new(MemorySchemaProvider::new());
        full.register_table("obs".to_string(), table).unwrap();
        let replaced = catalog.register_schema("public", full.clone()).unwrap();
        assert!(Arc::ptr_eq(&replaced.unwrap(), &schema));
        assert!(catalog.deregister_schema("public", false).is_err());
        let removed = catalog.deregister_schema("public", true).unwrap();
        assert!(Arc::ptr_eq(&removed.unwrap(), &full));
        assert!(inner.schema_names().is_empty());
    }

    #[test]
    fn a_downcast_finds_the_operations() {
        let operations: Arc<dyn CatalogOperations> = Arc::new(Empty::default());
        let catalog: Arc<dyn CatalogProvider> = Arc::new(BeaconCatalog::new(operations.clone()));
        let found = catalog.downcast_ref::<BeaconCatalog>().unwrap();
        assert!(Arc::ptr_eq(found.operations(), &operations));
    }

    #[tokio::test]
    async fn a_name_has_one_lock_in_a_catalog() {
        let catalog = BeaconCatalog::new(Arc::new(Empty::default()));
        let _lock = catalog.lock(&TableReference::bare("a")).await;
        for (table, waits) in [
            (TableReference::bare("a"), true),
            (TableReference::partial("public", "a"), true),
            (TableReference::full("lake", "public", "a"), true),
            (TableReference::bare("b"), false),
        ] {
            let clone = catalog.clone();
            let second = tokio::time::timeout(Duration::from_millis(50), clone.lock(&table)).await;
            assert_eq!(second.is_err(), waits, "{table}");
        }
        let other = BeaconCatalog::new(Arc::new(Empty::default()));
        let _free = other.lock(&TableReference::bare("a")).await;
    }
}
