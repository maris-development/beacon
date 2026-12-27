use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::datatypes::Schema;
use datafusion::catalog::{MemoryCatalogProvider, MemorySchemaProvider};
use datafusion::common::{Constraints, DFSchema};
use datafusion::datasource::empty::EmptyTable;
use datafusion::logical_expr::LogicalPlanBuilder;
use parking_lot::Mutex;
use tokio::sync::Semaphore;
use tokio::time::timeout;

use super::*;

/// A catalog that knows only names. Each change needs a permit of `gate`.
#[derive(Debug)]
struct Names {
    schemas: MemoryCatalogProvider,
    kinds: Mutex<HashMap<String, ObjectKind>>,
    gate: Semaphore,
}

impl Names {
    async fn set(&self, table: &TableReference, kind: Option<ObjectKind>) {
        self.gate.acquire().await.unwrap().forget();
        let name = table.table().to_string();
        match kind {
            Some(kind) => self.kinds.lock().insert(name, kind),
            None => self.kinds.lock().remove(&name),
        };
    }
}

impl CatalogProvider for Names {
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
impl CatalogOperations for Names {
    async fn find(&self, table: &TableReference) -> anyhow::Result<Option<ObjectKind>> {
        Ok(self.kinds.lock().get(table.table()).copied())
    }

    async fn create_table(
        &self,
        table: &TableReference,
        request: CreateTable,
    ) -> anyhow::Result<Arc<dyn TableProvider>> {
        self.set(table, Some(ObjectKind::Table)).await;
        Ok(Arc::new(EmptyTable::new(request.schema)))
    }

    async fn create_external_table(&self, command: &CreateExternalTable) -> anyhow::Result<()> {
        self.set(&command.name, Some(ObjectKind::Table)).await;
        Ok(())
    }

    async fn create_view(&self, command: &CreateView) -> anyhow::Result<()> {
        self.set(&command.name, Some(ObjectKind::View)).await;
        Ok(())
    }

    async fn drop_table(&self, table: &TableReference) -> anyhow::Result<()> {
        self.set(table, None).await;
        Ok(())
    }

    async fn drop_view(&self, table: &TableReference) -> anyhow::Result<()> {
        self.set(table, None).await;
        Ok(())
    }
}

/// A catalog with a table `t`, a view `v` and the default table `d`.
fn names(permits: usize) -> (Arc<Names>, BeaconCatalog) {
    let kinds = HashMap::from([
        ("t".to_string(), ObjectKind::Table),
        ("v".to_string(), ObjectKind::View),
        ("d".to_string(), ObjectKind::DefaultTable),
    ]);
    let names = Arc::new(Names {
        schemas: MemoryCatalogProvider::new(),
        kinds: Mutex::new(kinds),
        gate: Semaphore::new(permits),
    });
    (names.clone(), BeaconCatalog::new(names))
}

fn request() -> CreateTable {
    CreateTable {
        schema: Arc::new(Schema::empty()),
        definition: None,
    }
}

fn view(name: &str, or_replace: bool) -> CreateView {
    CreateView {
        name: name.into(),
        input: Arc::new(LogicalPlanBuilder::empty(true).build().unwrap()),
        or_replace,
        definition: None,
        temporary: false,
    }
}

fn external(name: &str, or_replace: bool, if_not_exists: bool) -> CreateExternalTable {
    CreateExternalTable {
        schema: Arc::new(DFSchema::empty()),
        name: name.into(),
        locations: Vec::new(),
        file_type: "CSV".to_string(),
        table_partition_cols: Vec::new(),
        if_not_exists,
        or_replace,
        temporary: false,
        definition: None,
        order_exprs: Vec::new(),
        unbounded: false,
        options: Default::default(),
        constraints: Constraints::default(),
        column_defaults: Default::default(),
    }
}

fn text<T>(result: anyhow::Result<T>) -> String {
    match result {
        Ok(_) => "ok".to_string(),
        Err(error) => error.to_string(),
    }
}

async fn nothing() {}

#[tokio::test]
async fn each_statement_checks_what_has_the_name() {
    let (_, catalog) = names(100);

    for (result, expected) in [
        (
            text(catalog.create_table(&"t".into(), request(), true).await),
            "ok",
        ),
        (
            text(catalog.create_table(&"t".into(), request(), false).await),
            "Table 't' already exists",
        ),
        (
            text(
                catalog
                    .create_table(&TableReference::bare("a b"), request(), false)
                    .await,
            ),
            "Table name 'a b' is not valid: use only letters, digits, '_' and '-'",
        ),
        (
            text(
                catalog
                    .create_external_table(&external("t", false, true))
                    .await,
            ),
            "ok",
        ),
        (
            text(
                catalog
                    .create_external_table(&external("v", false, false))
                    .await,
            ),
            "Table 'v' already exists",
        ),
        (
            text(
                catalog
                    .create_external_table(&external("v", true, false))
                    .await,
            ),
            "'v' is a view; run DROP VIEW first",
        ),
        (
            text(
                catalog
                    .create_external_table(&external("t", true, false))
                    .await,
            ),
            "ok",
        ),
        (
            text(catalog.create_view(&view("v", false)).await),
            "View 'v' already exists",
        ),
        (text(catalog.create_view(&view("v", true)).await), "ok"),
        (
            text(catalog.create_view(&view("t", true)).await),
            "'t' is not a view; run DROP TABLE first",
        ),
        (
            text(
                catalog
                    .create_materialized_view(&"t".into(), "SELECT 1")
                    .await,
            ),
            "Materialized view 't' already exists",
        ),
        (
            text(catalog.drop_view(&"t".into(), true, nothing()).await),
            "'t' is not a view; use DROP TABLE",
        ),
        (
            text(catalog.drop_view(&"x".into(), false, nothing()).await),
            "View 'x' does not exist",
        ),
        (
            text(catalog.drop_view(&"x".into(), true, nothing()).await),
            "ok",
        ),
        (
            text(catalog.drop_table(&"x".into(), false, nothing()).await),
            "Table 'x' does not exist",
        ),
        (
            text(catalog.drop_table(&"x".into(), true, nothing()).await),
            "ok",
        ),
        (
            text(
                catalog
                    .alter_table(&"x".into(), Vec::new(), async { Ok(()) })
                    .await,
            ),
            "Table 'x' does not exist",
        ),
        (
            text(catalog.refresh_table(&"x".into()).await),
            "'x' does not exist",
        ),
        (
            text(catalog.drop_table(&"v".into(), false, nothing()).await),
            "ok",
        ),
    ] {
        assert_eq!(result, expected);
    }
    let default = text(catalog.create_table(&"d".into(), request(), false).await);
    assert!(
        default.contains("Run `DROP TABLE \"d\"` first"),
        "{default}"
    );
}

#[tokio::test]
async fn one_of_many_creates_succeeds_for_each_spelling_of_the_name() {
    let (names, catalog) = names(0);
    let mut creates = tokio::task::JoinSet::new();
    for table in [
        TableReference::bare("a"),
        TableReference::partial("public", "a"),
        TableReference::full("lake", "public", "a"),
    ] {
        let catalog = catalog.clone();
        creates.spawn(async move { text(catalog.create_table(&table, request(), false).await) });
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    names.gate.add_permits(10);
    let mut results = creates.join_all().await;
    results.sort();
    assert_eq!(
        results,
        ["Table 'a' already exists", "Table 'a' already exists", "ok"]
    );
}

#[tokio::test]
async fn a_cancel_stops_the_wait_but_not_the_drop() {
    let (names, catalog) = names(0);
    let done = Arc::new(AtomicBool::new(false));
    let after = done.clone();
    let first = catalog.clone();
    let drop = tokio::spawn(async move {
        let then = async move { after.store(true, Ordering::SeqCst) };
        first.drop_table(&"t".into(), false, then).await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop.abort();
    assert!(drop.await.unwrap_err().is_cancelled());

    // The `DROP` still has the name, so this statement waits.
    let short = Duration::from_millis(20);
    let create = timeout(short, catalog.create_table(&"t".into(), request(), false)).await;
    assert!(create.is_err());

    names.gate.add_permits(2);
    catalog
        .create_table(&"t".into(), request(), false)
        .await
        .unwrap();
    assert!(done.load(Ordering::SeqCst));
}

#[tokio::test]
async fn the_work_after_a_drop_can_create_an_internal_table_again() {
    let (_, catalog) = names(100);
    let table = TableReference::bare("__beacon_comments");
    catalog
        .create_table(&table, request(), false)
        .await
        .unwrap();

    let again = catalog.clone();
    let name = table.clone();
    let then = async move {
        again.create_table(&name, request(), false).await.unwrap();
    };
    let drop = catalog.drop_table(&table, false, then);
    timeout(Duration::from_secs(5), drop)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn the_struct_passes_the_schemas_on() {
    let (inner, catalog) = names(0);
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
