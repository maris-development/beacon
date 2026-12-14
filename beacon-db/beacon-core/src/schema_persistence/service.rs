use object_store::ObjectStoreExt;
use std::sync::Arc;

use beacon_datafusion_ext::table_ext::{MaterializedView, TableDefinition, ViewTableDefinition};
use beacon_external_table::ExternalTable;
use datafusion::{
    catalog::TableProvider,
    datasource::ViewTable,
    error::DataFusionError,
    execution::{object_store::ObjectStoreUrl, runtime_env::RuntimeEnv},
    prelude::SessionContext,
};
use futures::StreamExt;

use super::is_reserved_table_folder;

/// The file name of the comments sidecar in a table directory.
const COMMENTS_FILE: &str = "comments.json";

fn comments_path(table_name: &str) -> object_store::path::Path {
    object_store::path::Path::from(format!("{table_name}/{COMMENTS_FILE}"))
}

fn table_json_path(table_name: &str) -> object_store::path::Path {
    object_store::path::Path::from(format!("{table_name}/table.json"))
}

/// Refuse a table name whose folder is the store root or holds other data.
fn ensure_table_folder(table_name: &str) -> datafusion::error::Result<()> {
    if is_reserved_table_folder(table_name) {
        return Err(DataFusionError::Plan(format!(
            "Table name '{table_name}' is reserved for the folders of the tables store"
        )));
    }
    Ok(())
}

#[derive(Clone)]
pub struct SchemaPersistenceService {
    /// The runtime env, not the session: a call from inside a session lock must not
    /// lock the session state again.
    runtime_env: Arc<RuntimeEnv>,
    table_directory_store_url: ObjectStoreUrl,
}

impl SchemaPersistenceService {
    pub fn new(
        session_context: Arc<SessionContext>,
        table_directory_store_url: ObjectStoreUrl,
    ) -> Self {
        Self::with_runtime_env(session_context.runtime_env(), table_directory_store_url)
    }

    /// A service that resolves the tables store in `runtime_env`.
    pub fn with_runtime_env(
        runtime_env: Arc<RuntimeEnv>,
        table_directory_store_url: ObjectStoreUrl,
    ) -> Self {
        Self {
            runtime_env,
            table_directory_store_url,
        }
    }

    pub async fn persist_provider_definition(
        &self,
        table_name: &str,
        table: &dyn TableProvider,
    ) -> datafusion::error::Result<()> {
        let table_json = Self::serialize_table_provider_definition(table_name, table)?;
        self.persist_table_definition_json(table_name, table_json)
            .await
    }

    /// Persist a table's comments sidecar to `db://<name>/comments.json`.
    ///
    /// Comments are stored separately from `table.json` so they apply to every
    /// table type and can change without a rebuild of the provider.
    pub async fn persist_table_comments_json(
        &self,
        table_name: &str,
        comments_json: String,
    ) -> datafusion::error::Result<()> {
        let table_object_store = self.table_object_store(table_name)?;
        table_object_store
            .put(
                &comments_path(table_name),
                comments_json.into_bytes().into(),
            )
            .await
            .map_err(|error| {
                DataFusionError::Plan(format!(
                    "Failed to store comments for table {}: {}",
                    table_name, error
                ))
            })?;
        Ok(())
    }

    /// Load a table's comments sidecar, or `None` if it has none.
    pub async fn load_table_comments_json(
        &self,
        table_name: &str,
    ) -> datafusion::error::Result<Option<String>> {
        let table_object_store = self.table_object_store(table_name)?;
        match table_object_store.get(&comments_path(table_name)).await {
            Ok(result) => {
                let bytes = result.bytes().await.map_err(|error| {
                    DataFusionError::Plan(format!(
                        "Failed to read comments for table {}: {}",
                        table_name, error
                    ))
                })?;
                let text = String::from_utf8(bytes.to_vec()).map_err(|error| {
                    DataFusionError::Plan(format!(
                        "Comments for table {} are not valid UTF-8: {}",
                        table_name, error
                    ))
                })?;
                Ok(Some(text))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(DataFusionError::Plan(format!(
                "Failed to load comments for table {}: {}",
                table_name, error
            ))),
        }
    }

    /// Remove a table's comments sidecar. A missing sidecar is not an error.
    pub async fn remove_table_comments_json(
        &self,
        table_name: &str,
    ) -> datafusion::error::Result<()> {
        let table_object_store = self.table_object_store(table_name)?;
        match table_object_store.delete(&comments_path(table_name)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(DataFusionError::Plan(format!(
                "Failed to remove comments for table {}: {}",
                table_name, error
            ))),
        }
    }

    /// Every comments sidecar in the store, as `(table name, JSON)` pairs.
    pub async fn list_table_comments_json(
        &self,
    ) -> datafusion::error::Result<Vec<(String, String)>> {
        let store = self.table_object_store(COMMENTS_FILE)?;
        // Table folders are top-level, so one level avoids a walk of all data files.
        let folders = store.list_with_delimiter(None).await.map_err(|error| {
            DataFusionError::Plan(format!("Failed to list table comments: {error}"))
        })?;
        let mut sidecars = Vec::new();
        for folder in folders.common_prefixes {
            let table_name = folder.as_ref().to_string();
            if let Some(json) = self.load_table_comments_json(&table_name).await? {
                sidecars.push((table_name, json));
            }
        }
        Ok(sidecars)
    }

    /// Resolve the object store backing `db://` table definitions.
    fn table_object_store(
        &self,
        table_name: &str,
    ) -> datafusion::error::Result<Arc<dyn object_store::ObjectStore>> {
        self.runtime_env
            .object_store(&self.table_directory_store_url)
            .map_err(|error| {
                DataFusionError::Plan(format!(
                    "Failed to get table object store for table {}: {}",
                    table_name, error
                ))
            })
    }

    /// Delete the folder `<table_name>/`. The definition goes first and its error
    /// returns, so a table is either gone for good or still loads after a restart.
    /// The other files are deleted next; their errors are only logged.
    pub async fn remove_persisted_table(&self, table_name: &str) -> datafusion::error::Result<()> {
        ensure_table_folder(table_name)?;
        let path = object_store::path::Path::from(table_name);
        let table_object_store = self.table_object_store(table_name)?;

        match table_object_store
            .delete(&table_json_path(table_name))
            .await
        {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => {
                return Err(DataFusionError::Plan(format!(
                    "Failed to delete the definition of table {}: {}",
                    table_name, error
                )))
            }
        }

        let mut removable_files = table_object_store.list(Some(&path));
        while let Some(file) = removable_files.next().await {
            match file {
                Ok(file) => {
                    if let Err(error) = table_object_store.delete(&file.location).await {
                        tracing::error!(
                            "Failed to delete file {:?} for table {}: {}",
                            file.location,
                            table_name,
                            error
                        );
                    }
                }
                Err(error) => {
                    tracing::error!(
                        "Failed to list files for table {} during deregistration: {}",
                        table_name,
                        error
                    );
                }
            }
        }

        Ok(())
    }

    fn serialize_table_provider_definition(
        table_name: &str,
        table: &dyn TableProvider,
    ) -> datafusion::error::Result<String> {
        let definition = definition_from_provider(table_name, table)?;

        let json = serde_json::to_string_pretty(&definition).map_err(|error| {
            DataFusionError::Plan(format!(
                "Failed to serialize table definition for table {}: {}",
                table_name, error
            ))
        })?;

        Ok(json)
    }

    async fn persist_table_definition_json(
        &self,
        table_name: &str,
        table_json: String,
    ) -> datafusion::error::Result<()> {
        ensure_table_folder(table_name)?;
        let path = table_json_path(table_name);
        let table_object_store = self.table_object_store(table_name)?;

        table_object_store
            .put(&path, table_json.into_bytes().into())
            .await
            .map_err(|error| {
                DataFusionError::Plan(format!(
                    "Failed to store table definition for table {}: {}",
                    table_name, error
                ))
            })?;

        Ok(())
    }
}

/// Reconstruct a serializable [`TableDefinition`] from a live table provider by
/// downcasting it to one of beacon's managed provider types.
///
/// This is the inverse of building a provider from a definition: it lets the
/// catalog recover a table's persisted spec (used both to persist the table and
/// to surface its configuration) without keeping a parallel registry of
/// definitions alongside the providers.
pub fn definition_from_provider(
    table_name: &str,
    table: &dyn TableProvider,
) -> datafusion::error::Result<Arc<dyn TableDefinition>> {
    if let Some(table) = table.downcast_ref::<beacon_lance::LanceTable>() {
        Ok(Arc::new(table.definition().clone()))
    } else if let Some(table) = table.downcast_ref::<ExternalTable>() {
        Ok(Arc::new(table.definition()))
    } else if let Some(table) = table.downcast_ref::<MaterializedView>() {
        Ok(Arc::new(table.definition().clone()))
    } else if let Some(definition) = beacon_remote::remote_table_definition(table) {
        Ok(Arc::new(definition))
    } else if let Some(table) = table.downcast_ref::<beacon_delta::BeaconDeltaTable>() {
        Ok(Arc::new(table.definition().clone()))
    } else if let Some(definition) = beacon_iceberg::iceberg_table_definition(table) {
        Ok(Arc::new(definition))
    } else if let Some(table) = table.downcast_ref::<beacon_icechunk::IcechunkTable>() {
        Ok(Arc::new(table.definition().clone()))
    } else if let Some(table) = table.downcast_ref::<beacon_erddap::ErddapTable>() {
        Ok(Arc::new(table.definition().clone()))
    } else if let Some(definition) = beacon_sql_databases::sql_database_table_definition(table) {
        Ok(Arc::new(definition))
    } else if let Some(table) = table.downcast_ref::<beacon_plugin_tables::PluginTable>() {
        Ok(Arc::new(table.definition().clone()))
    } else if let Some(table) = table.downcast_ref::<ViewTable>() {
        let definition =
            ViewTableDefinition::try_from_view(table_name, table).map_err(|error| {
                DataFusionError::Plan(format!(
                    "Failed to create ViewTableDefinition for table {}: {}",
                    table_name, error
                ))
            })?;
        Ok(Arc::new(definition))
    } else {
        Err(DataFusionError::Plan(format!(
            "Unsupported table provider type for table {}",
            table_name
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::SchemaPersistenceService;
    use beacon_datafusion_ext::table_ext::ViewTableDefinition;
    use bytes::Bytes;
    use datafusion::{
        datasource::ViewTable, execution::object_store::ObjectStoreUrl, prelude::SessionContext,
    };
    use futures::stream::BoxStream;
    use futures::StreamExt;
    use object_store::{
        memory::InMemory, path::Path, CopyOptions, GetOptions, GetResult, ListResult,
        MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt, PutMultipartOptions, PutOptions,
        PutPayload, PutResult,
    };
    use std::ops::Range;
    use std::sync::Arc;
    use url::Url;

    fn test_service() -> (
        SchemaPersistenceService,
        Arc<SessionContext>,
        Arc<InMemory>,
        ObjectStoreUrl,
    ) {
        let session_context = Arc::new(SessionContext::new());
        let table_store = Arc::new(InMemory::new());
        let tables_url = ObjectStoreUrl::parse("db://").expect("db url should parse");

        session_context.register_object_store(
            &Url::parse(tables_url.as_str()).expect("db url should be valid"),
            table_store.clone(),
        );

        (
            SchemaPersistenceService::new(session_context.clone(), tables_url.clone()),
            session_context,
            table_store,
            tables_url,
        )
    }

    #[tokio::test]
    async fn persist_and_remove_view_definition_json() {
        let (service, session_context, table_store, tables_url) = test_service();
        let sql = "SELECT 1 AS x";
        let plan = session_context
            .state()
            .create_logical_plan(sql)
            .await
            .expect("logical plan should be created");
        let view = ViewTable::new(plan, Some(sql.to_string()));

        service
            .persist_provider_definition("saved_view", &view)
            .await
            .expect("view definition should be persisted");

        let table_json_path = Path::from("saved_view/table.json");
        let payload = table_store
            .get(&table_json_path)
            .await
            .expect("table.json should be present")
            .bytes()
            .await
            .expect("table.json bytes should be readable");

        let persisted: ViewTableDefinition =
            serde_json::from_slice(&payload).expect("persisted JSON should deserialize");
        assert_eq!(persisted.definition, sql);

        service
            .remove_persisted_table("saved_view")
            .await
            .expect("table directory should be removed");

        let object_store = session_context
            .runtime_env()
            .object_store(&tables_url)
            .expect("tables object store should be available");
        let mut remaining = object_store.list(Some(&Path::from("saved_view")));
        assert!(remaining.next().await.is_none());
    }

    #[tokio::test]
    async fn persist_view_definition_requires_sql_text() {
        let (service, session_context, _, _) = test_service();
        let plan = session_context
            .state()
            .create_logical_plan("SELECT 1 AS x")
            .await
            .expect("logical plan should be created");
        let view = ViewTable::new(plan, None);

        let err = service
            .persist_provider_definition("view_without_sql", &view)
            .await
            .expect_err("view without SQL definition should fail");

        assert!(err.to_string().contains("requires a SQL definition"));
    }

    #[tokio::test]
    async fn comments_sidecar_round_trip_and_cleanup() {
        let (service, _ctx, table_store, _url) = test_service();

        // Missing sidecar reads as None.
        assert!(service
            .load_table_comments_json("obs")
            .await
            .expect("load should succeed")
            .is_none());

        // Persist then load returns the stored JSON.
        let payload = r#"{"version":1,"table":"t"}"#.to_string();
        service
            .persist_table_comments_json("obs", payload.clone())
            .await
            .expect("persist should succeed");
        assert_eq!(
            service
                .load_table_comments_json("obs")
                .await
                .expect("load should succeed")
                .as_deref(),
            Some(payload.as_str())
        );
        assert!(table_store
            .get(&Path::from("obs/comments.json"))
            .await
            .is_ok());
        assert_eq!(
            service
                .list_table_comments_json()
                .await
                .expect("list should succeed"),
            vec![("obs".to_string(), payload.clone())]
        );

        // Explicit removal clears it (and is a no-op when already absent).
        service
            .remove_table_comments_json("obs")
            .await
            .expect("remove should succeed");
        assert!(service
            .load_table_comments_json("obs")
            .await
            .expect("load should succeed")
            .is_none());
        service
            .remove_table_comments_json("obs")
            .await
            .expect("removing an absent sidecar is not an error");

        // Dropping the whole table directory removes the sidecar too.
        service
            .persist_table_comments_json("obs", payload)
            .await
            .expect("persist should succeed");
        service
            .remove_persisted_table("obs")
            .await
            .expect("table removal should succeed");
        assert!(service
            .load_table_comments_json("obs")
            .await
            .expect("load should succeed")
            .is_none());
    }

    #[tokio::test]
    async fn remove_refuses_the_store_root_and_reserved_folders() {
        let (service, _ctx, table_store, _url) = test_service();
        for path in [
            "__crawlers__/argo.json",
            "__beacon_secrets__/s3.json",
            "__functions/f.json",
            "__materialized__/mv/1/part.parquet",
            "lance/default/t.lance/data.bin",
        ] {
            table_store
                .put(&Path::from(path), b"x".to_vec().into())
                .await
                .expect("fixture should be written");
        }

        for name in [
            "",
            " ",
            "__crawlers__",
            "__beacon_secrets__",
            "__functions",
            "__materialized__",
            "lance",
            "LANCE",
            "lance/default",
        ] {
            let error = service
                .remove_persisted_table(name)
                .await
                .expect_err(name)
                .to_string();
            assert!(error.contains("reserved"), "{name}: {error}");
        }

        let mut remaining = 0;
        let mut listing = table_store.list(None);
        while let Some(entry) = listing.next().await {
            entry.expect("listing should succeed");
            remaining += 1;
        }
        assert_eq!(remaining, 5, "no file of a reserved folder is deleted");
    }

    #[tokio::test]
    async fn persist_refuses_reserved_folders() {
        let (service, session_context, _, _) = test_service();
        let sql = "SELECT 1 AS x";
        let plan = session_context
            .state()
            .create_logical_plan(sql)
            .await
            .expect("logical plan should be created");
        let view = ViewTable::new(plan, Some(sql.to_string()));

        for name in ["lance", "__crawlers__"] {
            let error = service
                .persist_provider_definition(name, &view)
                .await
                .expect_err(name)
                .to_string();
            assert!(error.contains("reserved"), "{name}: {error}");
        }
    }

    #[tokio::test]
    async fn remove_returns_the_error_of_the_definition_delete() {
        let session_context = Arc::new(SessionContext::new());
        let store = Arc::new(DefinitionDeleteFails {
            inner: InMemory::new(),
        });
        let tables_url = ObjectStoreUrl::parse("db://").expect("db url should parse");
        session_context.register_object_store(
            &Url::parse(tables_url.as_str()).expect("db url should be valid"),
            store.clone(),
        );
        let service = SchemaPersistenceService::new(session_context, tables_url);
        for path in ["obs/table.json", "obs/data.parquet"] {
            store
                .put(&Path::from(path), b"x".to_vec().into())
                .await
                .expect("fixture should be written");
        }

        let error = service
            .remove_persisted_table("obs")
            .await
            .expect_err("a failed definition delete must fail the removal");

        assert!(error.to_string().contains("definition"), "{error}");
        assert!(
            store.get(&Path::from("obs/data.parquet")).await.is_ok(),
            "the data stays while the definition stays"
        );
    }

    /// An in-memory store that refuses to delete a `table.json`.
    #[derive(Debug)]
    struct DefinitionDeleteFails {
        inner: InMemory,
    }

    impl std::fmt::Display for DefinitionDeleteFails {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "DefinitionDeleteFails")
        }
    }

    fn refuse_table_json(location: object_store::Result<Path>) -> object_store::Result<Path> {
        let location = location?;
        if location.filename() == Some("table.json") {
            return Err(object_store::Error::Generic {
                store: "DefinitionDeleteFails",
                source: "delete refused".into(),
            });
        }
        Ok(location)
    }

    #[async_trait::async_trait]
    impl ObjectStore for DefinitionDeleteFails {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            self.inner.get_opts(location, options).await
        }

        async fn get_ranges(
            &self,
            location: &Path,
            ranges: &[Range<u64>],
        ) -> object_store::Result<Vec<Bytes>> {
            self.inner.get_ranges(location, ranges).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner
                .delete_stream(locations.map(refuse_table_json).boxed())
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
}
