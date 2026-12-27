//! The `beacon.public` schema provider.
//!
//! This is a thin wrapper around DataFusion's native [`MemorySchemaProvider`]:
//! the in-memory catalog (register/lookup/deregister) is delegated to it
//! verbatim. The wrapper exists only to add one side effect — persisting and
//! removing each table's `db://<name>/table.json` definition as it is
//! registered or deregistered — so that the catalog survives restarts (it is
//! rebuilt at startup by [`super::init_tables`]).

use std::collections::HashMap;
use std::sync::{Arc, Weak};

use beacon_catalog::operations::ObjectKind;
use datafusion::{
    catalog::{MemorySchemaProvider, SchemaProvider, TableProvider},
    datasource::{TableType, ViewTable},
    error::DataFusionError,
    execution::object_store::ObjectStoreUrl,
    prelude::SessionContext,
};

use beacon_datafusion_ext::table_ext::{TableDefinition, INTERNAL_TABLE_PREFIX};
use parking_lot::Mutex;

use super::default_table::DefaultTablePlaceholder;
use super::service::{definition_from_provider, SchemaPersistenceService};

tokio::task_local! {
    /// The views that this task loads now, so a view that reads itself does not load forever.
    static LOADING: Vec<String>;
}

/// A stored table or view that did not load at the start.
#[derive(Debug, Clone)]
struct Unloaded {
    definition: Arc<dyn TableDefinition>,
    reason: String,
}

impl Unloaded {
    fn is_view(&self) -> bool {
        self.definition.table_type() == TableType::View
    }
}

/// Schema provider for `beacon.public` that persists table definitions on
/// registration and removes them on deregistration.
pub struct PersistentSchemaProvider {
    inner: Arc<MemorySchemaProvider>,
    runtime_handle: tokio::runtime::Handle,
    /// A [`Weak`] back-reference: this provider is registered *in* the session
    /// context's catalog, so a strong reference would form a cycle that leaks the
    /// context (and the tables store it registers, holding its exclusive lock)
    /// for the process lifetime. Every use upgrades; during a live runtime the
    /// context always outlives this provider.
    session_context: Weak<SessionContext>,
    db_store_url: ObjectStoreUrl,
    /// The stored tables and views that did not load at the start. A query of a view loads it.
    ///
    /// The listings leave them out, because one table that fails makes a whole listing fail.
    unloaded: Mutex<HashMap<String, Unloaded>>,
}

impl std::fmt::Debug for PersistentSchemaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PersistentSchemaProvider")
            .field("table_directory_store_url", &self.db_store_url)
            .field("table_count", &self.inner.table_names().len())
            .finish()
    }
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
            session_context: Arc::downgrade(&session_context),
            db_store_url,
            unloaded: Mutex::new(HashMap::new()),
        }
    }

    /// The persistence side-effect service, or `None` if the session context has
    /// been torn down (in which case there is no tables store to persist to). In
    /// practice the context always outlives register/deregister on a live runtime.
    fn schema_persistence_service(&self) -> Option<SchemaPersistenceService> {
        Some(SchemaPersistenceService::new(
            self.session_context.upgrade()?,
            self.db_store_url.clone(),
        ))
    }

    /// Registers a **session-only** table: added to the in-memory catalog but never persisted,
    /// so it holds for the process and writes no `db://<name>/table.json`.
    ///
    /// This is the path for `Connection.register(...)` in the embedded bindings — an ephemeral
    /// view over in-memory Python data (a pandas/pyarrow/polars frame). Such a table is backed
    /// by a plain [`MemTable`](datafusion::datasource::MemTable), which has no beacon
    /// [`TableDefinition`](beacon_datafusion_ext::table_ext::TableDefinition) to serialize;
    /// routing it through the persisting [`Self::register_table`] would fail on exactly that.
    ///
    /// Overwrite semantics match [`Self::register_table`]: a prior entry under `name` is
    /// replaced and returned.
    pub fn register_temporary_table(
        &self,
        name: String,
        table: Arc<dyn TableProvider>,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        let previous = self.inner.deregister_table(&name)?;
        self.inner.register_table(name, table)?;
        Ok(previous)
    }

    /// Removes a table from the in-memory catalog **without** touching persisted state — the
    /// counterpart to [`Self::register_temporary_table`]. Returns the removed provider, if any.
    pub fn deregister_temporary_table(
        &self,
        name: &str,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        self.inner.deregister_table(name)
    }

    /// Run a persistence side effect to completion from the sync `SchemaProvider`
    /// trait methods. A no-op when the session context is gone. Requires a
    /// multi-threaded runtime (`block_in_place`).
    fn run_persistence<F, Fut>(&self, side_effect: F) -> datafusion::error::Result<()>
    where
        F: FnOnce(SchemaPersistenceService) -> Fut,
        Fut: std::future::Future<Output = datafusion::error::Result<()>>,
    {
        let Some(persistence) = self.schema_persistence_service() else {
            return Ok(());
        };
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

    /// Keep the name of a stored table or view that did not load for `reason`.
    pub fn keep_unloaded(
        &self,
        name: String,
        definition: Arc<dyn TableDefinition>,
        reason: String,
    ) {
        let unloaded = Unloaded { definition, reason };
        self.unloaded.lock().insert(name, unloaded);
    }

    /// The table `name`, if it is loaded. It loads nothing.
    pub async fn loaded(&self, name: &str) -> Option<Arc<dyn TableProvider>> {
        self.inner.table(name).await.ok().flatten()
    }

    /// What has the name `name`. It loads nothing.
    pub async fn kind(&self, name: &str) -> Option<ObjectKind> {
        // The unloaded views come first, because a query can load one between the two reads.
        if let Some(unloaded) = self.unloaded.lock().get(name) {
            return Some(match unloaded.is_view() {
                true => ObjectKind::View,
                false => ObjectKind::Table,
            });
        }
        let table = self.loaded(name).await?;
        if table.is::<ViewTable>() {
            return Some(ObjectKind::View);
        }
        if table.is::<DefaultTablePlaceholder>() {
            return Some(ObjectKind::DefaultTable);
        }
        Some(ObjectKind::Table)
    }

    /// The definition of `name`, also when it is not loaded. A temporary table has none.
    pub async fn definition(&self, name: &str) -> Option<Arc<dyn TableDefinition>> {
        if let Some(definition) = self.unloaded_definition(name) {
            return Some(definition);
        }
        let table = self.loaded(name).await?;
        definition_from_provider(name, table.as_ref()).ok()
    }

    /// The definition of a table or view that did not load.
    pub fn unloaded_definition(&self, name: &str) -> Option<Arc<dyn TableDefinition>> {
        Some(self.unloaded.lock().get(name)?.definition.clone())
    }

    /// Try to load each view that did not load before. A failure stays in the log.
    pub async fn load_unloaded_views(&self) {
        let mut names = Vec::new();
        for (name, unloaded) in self.unloaded.lock().iter() {
            if unloaded.is_view() {
                names.push(name.clone());
            }
        }
        names.sort();
        for name in names {
            if let Err(error) = self.table(&name).await {
                tracing::error!("{error}");
            }
        }
    }

    /// Build the view `name` from its definition, and register it.
    async fn load_view(
        &self,
        name: &str,
        definition: Arc<dyn TableDefinition>,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        let mut loading = LOADING.try_with(Vec::clone).unwrap_or_default();
        if loading.contains(&name.to_string()) {
            return Err(DataFusionError::Plan(format!(
                "the view '{name}' reads itself"
            )));
        }
        loading.push(name.to_string());
        let Some(session) = self.session_context.upgrade() else {
            return Ok(None);
        };
        let built = LOADING
            .scope(loading, definition.build_provider(session))
            .await;
        match built {
            Ok(provider) => self.insert_view(name, &definition, provider)?,
            Err(error) => {
                let error = error.context(format!("the view '{name}' does not load"));
                return Err(DataFusionError::External(format!("{error:#}").into()));
            }
        }
        // Another statement can replace or drop the view during the load, so this reads it again.
        self.inner.table(name).await
    }

    /// Register the view `name` if `definition` is still the one to load.
    fn insert_view(
        &self,
        name: &str,
        definition: &Arc<dyn TableDefinition>,
        provider: Arc<dyn TableProvider>,
    ) -> datafusion::error::Result<()> {
        let mut unloaded = self.unloaded.lock();
        let Some(present) = unloaded.get(name) else {
            return Ok(());
        };
        if Arc::ptr_eq(&present.definition, definition) && !self.inner.table_exist(name) {
            self.inner.register_table(name.to_string(), provider)?;
            unloaded.remove(name);
            tracing::info!("Registered view '{name}'");
        }
        Ok(())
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
        if self.table_exist(name) {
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
        self.unloaded.lock().contains_key(name) || self.inner.table_exist(name)
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>, DataFusionError> {
        if let Some(table) = self.inner.table(name).await? {
            return Ok(Some(table));
        }
        let unloaded = self.unloaded.lock().get(name).cloned();
        match unloaded {
            Some(unloaded) if unloaded.is_view() => {
                self.load_view(name, unloaded.definition).await
            }
            // No load here: each view on the table would wait for the source again.
            Some(unloaded) => Err(DataFusionError::Plan(format!(
                "the table '{name}' did not load at the start. Run REFRESH to load it again, or \
                 DROP TABLE to remove it. The reason: {}",
                unloaded.reason
            ))),
            // Another query can load the view between the two checks.
            None => self.inner.table(name).await,
        }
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
        let mut unloaded = self.unloaded.lock();
        unloaded.remove(&name);
        let previous = self.inner.deregister_table(&name)?;
        self.inner.register_table(name, table)?;
        Ok(previous)
    }

    fn deregister_table(
        &self,
        name: &str,
    ) -> datafusion::error::Result<Option<Arc<dyn TableProvider>>> {
        self.run_persistence(|persistence| {
            let remove_name = name.to_string();
            async move { persistence.remove_persisted_table(&remove_name).await }
        })?;

        let mut unloaded = self.unloaded.lock();
        unloaded.remove(name);
        self.inner.deregister_table(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
