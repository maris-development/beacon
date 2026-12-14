//! The `beacon.public` schema provider.
//!
//! This is a thin wrapper around DataFusion's native [`MemorySchemaProvider`]:
//! the in-memory catalog (register/lookup/deregister) is delegated to it
//! verbatim. The wrapper exists only to add one side effect — persisting and
//! removing each table's `db://<name>/table.json` definition as it is
//! registered or deregistered — so that the catalog survives restarts (it is
//! rebuilt at startup by [`super::init_tables`]).

use std::sync::Arc;

use datafusion::{
    catalog::{MemorySchemaProvider, SchemaProvider, TableProvider},
    datasource::MemTable,
    error::DataFusionError,
    execution::{object_store::ObjectStoreUrl, runtime_env::RuntimeEnv},
    prelude::SessionContext,
};
use futures::FutureExt;

use beacon_datafusion_ext::table_ext::INTERNAL_TABLE_PREFIX;

use super::default_table::DefaultTablePlaceholder;
use super::service::SchemaPersistenceService;

/// Schema provider for `beacon.public` that persists table definitions on
/// registration and removes them on deregistration.
pub struct PersistentSchemaProvider {
    inner: Arc<MemorySchemaProvider>,
    runtime_handle: tokio::runtime::Handle,
    /// Resolved once: DataFusion calls this provider under a read lock of the
    /// session state, and a second read lock waits behind a queued writer.
    /// The runtime env holds no reference to the session, so there is no cycle.
    runtime_env: Arc<RuntimeEnv>,
    db_store_url: ObjectStoreUrl,
}

impl std::fmt::Debug for PersistentSchemaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PersistentSchemaProvider")
            .field("table_directory_store_url", &self.db_store_url)
            .field("table_count", &self.inner.table_names().len())
            .finish()
    }
}

/// Whether `table` lives only in memory: a session-only table or the default-table
/// stand-in. Neither has a persisted definition.
fn is_session_only(table: &Arc<dyn TableProvider>) -> bool {
    table.is::<MemTable>() || table.is::<DefaultTablePlaceholder>()
}

impl PersistentSchemaProvider {
    pub fn new(
        runtime_handle: tokio::runtime::Handle,
        session_context: Arc<SessionContext>,
        db_store_url: ObjectStoreUrl,
    ) -> Self {
        Self {
            inner: Arc::new(MemorySchemaProvider::new()),
            runtime_handle,
            runtime_env: session_context.runtime_env(),
            db_store_url,
        }
    }

    fn schema_persistence_service(&self) -> SchemaPersistenceService {
        SchemaPersistenceService::with_runtime_env(
            self.runtime_env.clone(),
            self.db_store_url.clone(),
        )
    }

    /// The table under `name`, without an await: the in-memory catalog answers at once.
    fn current_table(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        match self.inner.table(name).now_or_never() {
            Some(Ok(table)) => table,
            _ => None,
        }
    }

    /// Registers a **session-only** table: added to the in-memory catalog but never persisted,
    /// so it holds for the process and writes no `db://<name>/table.json`.
    ///
    /// This is the path for `Connection.register(...)` in the embedded bindings — an ephemeral
    /// view over in-memory Python data (a pandas/pyarrow/polars frame). Such a table is backed
    /// by a plain [`MemTable`], which has no beacon
    /// [`TableDefinition`](beacon_datafusion_ext::table_ext::TableDefinition) to serialize;
    /// routing it through the persisting [`Self::register_table`] would fail on exactly that.
    ///
    /// A prior session-only table under `name` is replaced and returned. A persisted table
    /// under `name` is refused: a `DROP TABLE` of the session-only table would delete it.
    pub fn register_temporary_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        if let Some(existing) = self.current_table(&name) {
            if !is_session_only(&existing) {
                return Err(DataFusionError::Plan(format!(
                    "Table '{name}' is a persisted table; drop it before you register a session-only table under its name"
                )));
            }
        }
        let previous = self.inner.deregister_table(&name)?;
        self.inner.register_table(name, table)?;
        Ok(previous)
    }

    /// Removes a session-only table from the in-memory catalog **without** touching persisted
    /// state — the counterpart to [`Self::register_temporary_table`]. Returns the removed
    /// provider, if any. A persisted table under `name` stays and gives `None`.
    pub fn deregister_temporary_table(
        &self,
        name: &str,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        match self.current_table(name) {
            Some(existing) if is_session_only(&existing) => self.inner.deregister_table(name),
            _ => Ok(None),
        }
    }

    /// Run a persistence side effect to completion from the sync `SchemaProvider`
    /// trait methods. Requires a multi-threaded runtime (`block_in_place`).
    fn run_persistence<F, Fut>(&self, side_effect: F) -> datafusion::error::Result<()>
    where
        F: FnOnce(SchemaPersistenceService) -> Fut,
        Fut: std::future::Future<Output = datafusion::error::Result<()>>,
    {
        let persistence = self.schema_persistence_service();
        let handle = self.runtime_handle.clone();
        tokio::task::block_in_place(|| handle.block_on(side_effect(persistence)))
    }

    /// Register a provider that was loaded from a persisted definition, without
    /// re-persisting it. Used by [`super::init_tables`] during startup recovery.
    pub fn insert_loaded(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        self.inner.register_table(name, table)
    }

    /// The names of all tables, also the internal `__beacon_*` tables that
    /// [`SchemaProvider::table_names`] hides.
    pub fn all_table_names(&self) -> Vec<String> {
        self.inner.table_names()
    }

    /// Register the in-memory stand-in for `name`, the configured default table.
    ///
    /// A no-op when `name` already holds a table, so a table the user created
    /// under that name keeps the name. The stand-in itself is not persisted; it
    /// is recreated on every startup, so a query against the default table
    /// always plans.
    pub fn ensure_default_table(&self, name: &str) {
        if self.inner.table_exist(name) {
            return;
        }
        let provider: Arc<dyn TableProvider> = Arc::new(DefaultTablePlaceholder::new());
        let _ = self.inner.register_table(name.to_string(), provider);
    }
}

#[async_trait::async_trait]
impl SchemaProvider for PersistentSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        // Beacon's internal auth tables are hidden from user-facing listings
        // (this backs both `SHOW TABLES` and `information_schema`); they hold
        // password hashes and are super-user-only. `table`/`table_exist` still
        // resolve them so the auth write path and super-users reach them.
        self.inner
            .table_names()
            .into_iter()
            .filter(|name| !name.starts_with(INTERNAL_TABLE_PREFIX))
            .collect()
    }

    fn table_exist(&self, name: &str) -> bool {
        self.inner.table_exist(name)
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        self.inner.table(name).await
    }

    fn register_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        self.run_persistence(|persistence| {
            let persist_name = name.clone();
            let persist_table = table.clone();
            async move {
                persistence
                    .persist_provider_definition(&persist_name, persist_table.as_ref())
                    .await
            }
        })?;

        // DataFusion's `MemorySchemaProvider` refuses to overwrite an existing
        // entry, but beacon registers a fresh provider over an existing name to
        // swap it (materialized-view refresh, Iceberg replace/alter). Drop any
        // prior entry first so registration overwrites, returning the old one.
        let previous = self.inner.deregister_table(&name)?;
        self.inner.register_table(name, table)?;
        Ok(previous)
    }

    fn deregister_table(
        &self,
        name: &str,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        // `DROP TABLE IF EXISTS` comes here also for a name that holds no table.
        let Some(existing) = self.current_table(name) else {
            return Ok(None);
        };
        if !is_session_only(&existing) {
            self.run_persistence(|persistence| {
                let remove_name = name.to_string();
                async move { persistence.remove_persisted_table(&remove_name).await }
            })?;
        }

        self.inner.deregister_table(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::datasource::ViewTable;
    use futures::StreamExt;
    use object_store::{memory::InMemory, path::Path, ObjectStore, ObjectStoreExt};
    use url::Url;

    // The persistence side effect runs the async store I/O via `block_in_place`,
    // which requires a multi-threaded runtime.
    fn fixture() -> (PersistentSchemaProvider, Arc<SessionContext>, Arc<InMemory>) {
        let session_context = Arc::new(SessionContext::new());
        let tables_store = Arc::new(InMemory::new());
        let tables_url = ObjectStoreUrl::parse("db://").expect("db url should parse");
        session_context.register_object_store(
            &Url::parse(tables_url.as_str()).expect("db url should be valid"),
            tables_store.clone(),
        );
        let provider = PersistentSchemaProvider::new(
            tokio::runtime::Handle::current(),
            session_context.clone(),
            tables_url,
        );
        (provider, session_context, tables_store)
    }

    async fn view(session_context: &SessionContext, sql: &str) -> Arc<dyn TableProvider> {
        let plan = session_context
            .state()
            .create_logical_plan(sql)
            .await
            .expect("logical plan should be created");
        Arc::new(ViewTable::new(plan, Some(sql.to_string())))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn register_persists_definition_and_registers_in_catalog() {
        let (provider, ctx, store) = fixture();

        let previous = provider
            .register_table("v".to_string(), view(&ctx, "SELECT 1 AS x").await)
            .expect("registration should succeed");

        assert!(
            previous.is_none(),
            "first registration has no previous table"
        );
        assert!(provider.table_exist("v"));
        assert!(
            store.get(&Path::from("v/table.json")).await.is_ok(),
            "the definition should be persisted to the tables store"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn register_overwrites_existing_name() {
        // DataFusion's `MemorySchemaProvider` errors when a name already exists;
        // the wrapper must overwrite instead so materialized-view refresh and
        // Iceberg replace/alter can swap a fresh provider under the same name.
        let (provider, ctx, _store) = fixture();
        provider
            .register_table("v".to_string(), view(&ctx, "SELECT 1 AS x").await)
            .expect("first registration should succeed");

        let previous = provider
            .register_table("v".to_string(), view(&ctx, "SELECT 2 AS y").await)
            .expect("re-registering an existing name should overwrite, not error");

        assert!(
            previous.is_some(),
            "overwrite returns the replaced provider"
        );
        let table = provider
            .table("v")
            .await
            .expect("lookup should succeed")
            .expect("table should be present");
        assert_eq!(
            table.schema().field(0).name(),
            "y",
            "the catalog should resolve the newly registered provider"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn deregister_removes_from_catalog_and_store() {
        let (provider, ctx, store) = fixture();
        provider
            .register_table("v".to_string(), view(&ctx, "SELECT 1 AS x").await)
            .expect("registration should succeed");

        let removed = provider
            .deregister_table("v")
            .expect("deregistration should succeed");

        assert!(removed.is_some(), "deregister returns the removed provider");
        assert!(!provider.table_exist("v"));
        let mut listing = store.list(Some(&Path::from("v")));
        assert!(
            listing.next().await.is_none(),
            "the persisted definition should be removed"
        );
    }

    async fn store_paths(store: &InMemory) -> Vec<String> {
        let mut paths = Vec::new();
        let mut listing = store.list(None);
        while let Some(entry) = listing.next().await {
            paths.push(entry.expect("listing should succeed").location.to_string());
        }
        paths.sort();
        paths
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn deregister_of_a_missing_name_deletes_nothing() {
        let (provider, _ctx, store) = fixture();
        for path in [
            "__crawlers__/argo.json",
            "__beacon_secrets__/s3.json",
            "obs/data.bin",
        ] {
            store
                .put(&Path::from(path), b"x".to_vec().into())
                .await
                .expect("fixture should be written");
        }

        for name in ["__crawlers__", "__beacon_secrets__", "", "obs"] {
            let removed = provider
                .deregister_table(name)
                .expect("a missing name is not an error");
            assert!(removed.is_none(), "{name}");
        }

        assert_eq!(
            store_paths(&store).await,
            [
                "__beacon_secrets__/s3.json",
                "__crawlers__/argo.json",
                "obs/data.bin"
            ]
        );
    }

    fn mem_table() -> Arc<dyn TableProvider> {
        let schema = Arc::new(datafusion::arrow::datatypes::Schema::empty());
        Arc::new(MemTable::try_new(schema, vec![vec![]]).expect("mem table should build"))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_session_only_table_cannot_shadow_a_persisted_table() {
        let (provider, ctx, store) = fixture();
        provider
            .register_table("v".to_string(), view(&ctx, "SELECT 1 AS x").await)
            .expect("registration should succeed");

        let error = provider
            .register_temporary_table("v".to_string(), mem_table())
            .expect_err("a persisted name must be refused");
        assert!(error.to_string().contains("persisted"), "{error}");

        let removed = provider
            .deregister_temporary_table("v")
            .expect("deregistration should succeed");
        assert!(removed.is_none(), "a persisted table is not session-only");
        assert!(provider.table_exist("v"));
        assert_eq!(store_paths(&store).await, ["v/table.json"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn drop_of_a_session_only_table_leaves_the_store() {
        let (provider, _ctx, store) = fixture();
        store
            .put(&Path::from("t/other.bin"), b"x".to_vec().into())
            .await
            .expect("fixture should be written");
        provider
            .register_temporary_table("t".to_string(), mem_table())
            .expect("registration should succeed");
        provider
            .register_temporary_table("t".to_string(), mem_table())
            .expect("a session-only table can be replaced");

        let removed = provider
            .deregister_table("t")
            .expect("deregistration should succeed");

        assert!(removed.is_some());
        assert_eq!(store_paths(&store).await, ["t/other.bin"]);
    }

    type SharedState = Arc<parking_lot::RwLock<datafusion::execution::session_state::SessionState>>;
    type LockCase = (
        SharedState,
        Arc<PersistentSchemaProvider>,
        Arc<dyn TableProvider>,
    );

    /// What the helper threads of the lock test use: a `fn` item captures nothing.
    static LOCK_CASE: parking_lot::Mutex<Option<LockCase>> = parking_lot::Mutex::new(None);

    fn lock_case() -> LockCase {
        match LOCK_CASE.lock().as_ref() {
            Some(case) => case.clone(),
            None => panic!("the lock test sets the case first"),
        }
    }

    fn take_write_lock() {
        let (state, _, _) = lock_case();
        drop(state.write());
    }

    fn register_probe() -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        let (_, provider, table) = lock_case();
        provider.register_table("probe".to_string(), table)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn register_does_not_lock_the_session_state_again() {
        let (provider, ctx, _store) = fixture();
        let table = view(&ctx, "SELECT 1 AS x").await;
        let state = ctx.state_ref();
        *LOCK_CASE.lock() = Some((state.clone(), Arc::new(provider), table));

        // `SessionContext::register_table` holds this read lock while it calls the provider.
        let guard = state.read();
        let writer = std::thread::spawn(take_write_lock);
        // Give the writer time to queue. A queued writer blocks every new reader.
        std::thread::sleep(std::time::Duration::from_millis(200));
        let register = tokio::task::spawn_blocking(register_probe);
        let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), register).await;
        drop(guard);
        writer.join().expect("the writer should finish");
        *LOCK_CASE.lock() = None;

        outcome
            .expect("registration must not wait for the queued writer")
            .expect("the registration task should not panic")
            .expect("registration should succeed");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ensure_default_table_is_idempotent() {
        let (provider, _ctx, _store) = fixture();
        assert!(!provider.table_exist("default"));

        provider.ensure_default_table("default");
        provider.ensure_default_table("default");

        assert!(provider.table_exist("default"));
        assert_eq!(
            provider
                .table_names()
                .iter()
                .filter(|name| name.as_str() == "default")
                .count(),
            1,
            "the default table should be registered exactly once"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ensure_default_table_uses_the_configured_name() {
        let (provider, _ctx, _store) = fixture();

        provider.ensure_default_table("observations");

        assert!(provider.table_exist("observations"));
        assert!(
            !provider.table_exist("default"),
            "the stand-in takes the configured name, not the literal 'default'"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ensure_default_table_keeps_an_existing_table() {
        let (provider, ctx, _store) = fixture();
        provider
            .register_table("default".to_string(), view(&ctx, "SELECT 1 AS x").await)
            .expect("registration should succeed");

        provider.ensure_default_table("default");

        let table = provider
            .table("default")
            .await
            .expect("lookup should succeed")
            .expect("table should be present");
        assert_eq!(
            table.schema().field(0).name(),
            "x",
            "the user's table keeps the name; the stand-in must not replace it"
        );
    }
}
