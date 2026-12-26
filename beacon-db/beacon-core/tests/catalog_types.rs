//! `ATTACH` with a catalog type that is not a remote Beacon.

use crate::common;

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use beacon_catalog::catalog_type::{CatalogSource, CatalogType};
use beacon_catalog::operations::CatalogOperations;
use beacon_core::runtime_builder::RuntimeBuilder;
use beacon_object_store::SecretType;
use common::{column_strings, restartable_runtime, scalar_i64, TestRuntime};
use datafusion::arrow::array::{ArrayRef, StringArray};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::catalog::{
    CatalogProvider, MemTable, MemoryCatalogProvider, MemorySchemaProvider, SchemaProvider,
};

const KEY: [u8; 32] = [7; 32];

/// The type `shelf`. Its URL is `shelf://<name>`, its option is `region`, and its secret is `key`.
#[derive(Debug)]
struct ShelfType;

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
            match name.as_str() {
                "region" => source.options.insert(name, value),
                "key" => source.credential.insert(name, value),
                _ => anyhow::bail!("the type 'shelf' has no option '{name}'"),
            };
        }
        Ok(source)
    }

    fn accepts_secret(&self, secret_type: SecretType) -> bool {
        secret_type == SecretType::S3
    }

    async fn open(&self, source: &CatalogSource) -> anyhow::Result<Arc<dyn CatalogOperations>> {
        let key = source.credential.get("key");
        let key = key.or(source.credential.get("access_key_id"));
        anyhow::ensure!(key == Some("open"), "the shelf refuses the key");
        let mut texts = vec![source.url.clone()];
        for (name, value) in &source.options {
            texts.push(format!("{name}={value}"));
        }
        let column: ArrayRef = Arc::new(StringArray::from(texts));
        let batch = RecordBatch::try_from_iter([("text", column)])?;
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
        let schema = MemorySchemaProvider::new();
        schema.register_table("about".to_string(), Arc::new(table))?;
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

fn with_shelf(builder: RuntimeBuilder) -> RuntimeBuilder {
    builder.with_catalog_type(Arc::new(ShelfType))
}

fn with_shelf_and_key(builder: RuntimeBuilder) -> RuntimeBuilder {
    with_shelf(builder).with_secrets_encryption(KEY)
}

async fn about(rt: &TestRuntime) -> Vec<String> {
    column_strings(&rt.sql("SELECT text FROM lib.public.about").await, 0)
}

/// The type and the definition of the only stored catalog.
async fn row(rt: &TestRuntime) -> (String, String) {
    let rows = rt
        .sql("SELECT type, definition FROM __beacon_catalogs")
        .await;
    (
        column_strings(&rows, 0).remove(0),
        column_strings(&rows, 1).remove(0),
    )
}

async fn error_of(rt: &TestRuntime, sql: &str) -> String {
    format!("{:#}", rt.try_sql(sql).await.unwrap_err())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attached_type_comes_back_after_a_restart() {
    for (encrypted, settings) in [
        (false, with_shelf as fn(RuntimeBuilder) -> RuntimeBuilder),
        (true, with_shelf_and_key),
    ] {
        let rt = restartable_runtime("shelf-restart", settings).await;
        rt.sql("ATTACH 'shelf://north' AS lib WITH ('type' 'shelf', 'region' 'eu', 'key' 'open')")
            .await;
        assert_eq!(about(&rt).await, ["shelf://north", "region=eu"]);
        let (name, definition) = row(&rt).await;
        assert_eq!(name, "shelf");
        assert_eq!(definition.contains("open"), !encrypted, "{definition}");

        let rt = rt.restart().await;
        assert_eq!(about(&rt).await, ["shelf://north", "region=eu"]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_type_has_any_case_and_any_scheme() {
    let rt = restartable_runtime("shelf-option", with_shelf).await;
    rt.sql("ATTACH 'https://h:1/north' AS lib WITH ('type' 'Shelf', 'key' 'open')")
        .await;
    let rt = rt.restart().await;
    assert_eq!(about(&rt).await, ["https://h:1/north"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_type_says_which_secrets_it_takes() {
    let rt = restartable_runtime("shelf-secret", with_shelf).await;
    rt.sql("CREATE SECRET wrong (TYPE BEACON, TOKEN 'open')")
        .await;
    rt.sql("CREATE SECRET right (TYPE S3, KEY_ID 'open')").await;
    let error = error_of(
        &rt,
        "ATTACH 'shelf://a' AS lib WITH ('type' 'shelf', 'secret' 'wrong')",
    )
    .await;
    assert!(
        error.contains("the catalog type 'shelf' does not take the beacon secret 'wrong'"),
        "{error}"
    );
    rt.sql("ATTACH 'shelf://a' AS lib WITH ('type' 'shelf', 'secret' 'right')")
        .await;
    let rt = rt.restart().await;
    assert_eq!(about(&rt).await, ["shelf://a"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attach_without_a_known_type_names_the_reason() {
    let rt = restartable_runtime("shelf-unknown", with_shelf).await;
    for (sql, reason) in [
        (
            "ATTACH 'x://a' AS lib WITH ('type' 'glue')",
            "no catalog type 'glue'; the known types are beacon, shelf",
        ),
        (
            "ATTACH 'shelf://a' AS lib",
            "is not one of beacon, grpc, https, http; for another catalog, add the option 'type'",
        ),
        (
            "ATTACH 'shelf://a' AS lib WITH ('type' 'shelf', 'colour' 'red')",
            "the type 'shelf' has no option 'colour'",
        ),
        (
            "ATTACH 'beacon://h:1' AS lib WITH ('usernme' 'a')",
            "the catalog type 'beacon' has no option 'usernme'",
        ),
        (
            "ATTACH 'beacon://h:1' AS lib WITH ('tls' 'yes')",
            "the option 'tls' takes 'true' or 'false'",
        ),
        (
            "ATTACH 'shelf://a' AS lib WITH ('type' 'shelf', 'key' 'hidden')",
            "the shelf refuses the key",
        ),
    ] {
        let error = error_of(&rt, sql).await;
        assert!(error.contains(reason), "{error}");
        assert!(!error.contains("hidden"), "{error}");
    }
    let rows = rt.sql("SELECT count(*) FROM __beacon_catalogs").await;
    assert_eq!(scalar_i64(&rows), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_keeps_its_name_without_its_type() {
    let rt = restartable_runtime("shelf-gone", |builder| builder).await;
    rt.sql("INSERT INTO __beacon_catalogs VALUES ('lib', 'shelf', '{\"url\":\"shelf://north\"}')")
        .await;
    let rt = rt.restart().await;
    let error = error_of(&rt, "SELECT * FROM lib.public.about").await;
    assert!(error.contains("its type is unknown"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_statement_that_the_type_does_not_support_names_itself() {
    let rt = restartable_runtime("shelf-operations", with_shelf).await;
    rt.sql("ATTACH 'shelf://a' AS lib WITH ('type' 'shelf', 'key' 'open')")
        .await;
    let expected = "COMPACT TABLE is not supported in the catalog 'lib'";
    let error = error_of(&rt, "COMPACT TABLE lib.public.about").await;
    assert!(error.contains(expected), "{error}");
    let rt = rt.restart().await;
    let error = error_of(&rt, "COMPACT TABLE lib.public.about").await;
    assert!(error.contains(expected), "{error}");
}
