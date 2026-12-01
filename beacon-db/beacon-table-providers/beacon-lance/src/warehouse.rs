//! Runtime-scoped Lance warehouse, backed by beacon's tables object store.
//!
//! Rather than raw filesystem paths, managed Lance datasets are read/written
//! through the same `object_store` instance beacon uses for the tables store. We
//! do this with Lance's [`ObjectStoreProvider`]/[`ObjectStoreRegistry`]: a
//! provider that hands Lance our store for a custom `db://` scheme is
//! registered in a registry, which travels to Lance through a [`Session`]. Reads
//! (`DatasetBuilder::with_session`) and writes (`WriteParams.session`) both pull
//! the registry from that session.
//!
//! The warehouse is **runtime-scoped** (built per `Runtime`, threaded through the
//! session as an extension), so multiple runtimes stay isolated. Beacon always
//! backs the tables store with a local filesystem, so this stays local in
//! practice — the abstraction just keeps Lance consistent with the rest of beacon.

use std::collections::HashMap;
use std::sync::Arc;

use lance::dataset::{DEFAULT_INDEX_CACHE_SIZE, DEFAULT_METADATA_CACHE_SIZE};
use lance::session::Session;
use lance_core::Result as LanceResult;
use lance_core::cache::{CacheBackend, MokaCacheBackend};
use lance_io::object_store::{
    ObjectStore, ObjectStoreParams, ObjectStoreProvider, ObjectStoreRegistry,
    DEFAULT_LOCAL_IO_PARALLELISM,
};
use object_store::DynObjectStore;

use crate::store_014::Store014;
use parking_lot::Mutex;
use tokio::sync::Mutex as AsyncMutex;
use url::Url;

/// The single namespace beacon creates managed tables under (kept parallel to
/// the Iceberg integration so table layouts are predictable).
pub const BEACON_NAMESPACE: &str = "beacon";

/// Custom URI scheme used to route managed Lance datasets through beacon's redb
/// (`db://`) object store via the registered [`BeaconTablesProvider`]. Lance
/// resolves this through its own session registry, separate from DataFusion's
/// `db://` registration for the catalog — both name the same physical store.
const SCHEME: &str = "db";

/// Sub-prefix within the tables store under which managed Lance datasets live.
const PREFIX: &str = "lance";

/// The namespace beacon uses, in the `Vec<String>` form the rest of the crate
/// expects.
pub fn beacon_namespace() -> Vec<String> {
    vec![BEACON_NAMESPACE.to_string()]
}

/// A Lance object-store provider that hands Lance beacon's redb store for the
/// `db://` scheme.
#[derive(Debug)]
struct BeaconTablesProvider {
    inner: Arc<DynObjectStore>,
}

#[async_trait::async_trait]
impl ObjectStoreProvider for BeaconTablesProvider {
    async fn new_store(
        &self,
        base_path: Url,
        _params: &ObjectStoreParams,
    ) -> LanceResult<ObjectStore> {
        // Lance sizes its I/O queue from this value; a capacity of 1 deadlocks it.
        // The store is local, so the Lance local default applies, not the CPU count.
        Ok(ObjectStore::new(
            Arc::new(Store014::new(self.inner.clone())),
            base_path,
            None,  // block_size
            None,  // wrapper
            false, // use_constant_size_upload_parts
            false, // list_is_lexically_ordered (local FS isn't; let Lance sort)
            DEFAULT_LOCAL_IO_PARALLELISM,
            3, // download_retry_count
            None,
        ))
    }

    /// Give each dataset its own registry/cache entry (and thus an `ObjectStore`
    /// with the correct base path), rather than sharing one keyed only by scheme.
    fn calculate_object_store_prefix(
        &self,
        url: &Url,
        _storage_options: Option<&HashMap<String, String>>,
    ) -> LanceResult<String> {
        Ok(format!("{}${}{}", url.scheme(), url.authority(), url.path()))
    }
}

/// A runtime-scoped Lance warehouse over beacon's tables object store.
#[derive(Debug)]
pub struct LanceWarehouse {
    /// The tables object store (used directly for `DROP` cleanup).
    store: Arc<DynObjectStore>,
    /// Lance session carrying the registry that resolves `db://`.
    session: Arc<Session>,
    /// The index cache of `session`. Lance keeps it private, so we hold the
    /// backend to clear a dropped table's entries (see [`Self::forget`]).
    index_cache: Arc<MokaCacheBackend>,
    /// Per-dataset write locks, keyed by dataset URI.
    locks: Mutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

/// Memory pool for Lance's index builds, in bytes. Lance's own default is
/// 100MB, which is not enough to sort a column of a large table: `CREATE INDEX`
/// on a 100M-row table failed with "Resources exhausted ... 32.0 KB remain
/// available for the total pool". With 1GB the same index builds in ~7s.
const INDEX_BUILD_MEM_POOL: &str = "1073741824";

/// Raise the memory limit Lance uses when building an index.
///
/// Lance reads this from the environment and offers no way to pass it in:
/// `lance::index::scalar` hardcodes `LanceExecutionOptions::default()`, whose
/// `mem_pool_size()` falls back to `$LANCE_MEM_POOL_SIZE`. So the environment is
/// the only lever available to us.
///
/// Called from `LanceWarehouse::new` (runtime startup) rather than from
/// `create_index`, because `set_var` is only sound while no other thread is
/// reading the environment; startup is the safest point we control. An explicit
/// `LANCE_MEM_POOL_SIZE` from the operator always wins.
fn raise_index_build_memory_limit() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        if std::env::var_os("LANCE_MEM_POOL_SIZE").is_none() {
            // SAFETY: runs once, at runtime construction, before any beacon
            // worker threads that might concurrently read the environment.
            unsafe { std::env::set_var("LANCE_MEM_POOL_SIZE", INDEX_BUILD_MEM_POOL) };
        }
    });
}

impl LanceWarehouse {
    /// Build a warehouse over `store` (beacon's tables object store).
    pub fn new(store: Arc<DynObjectStore>) -> Self {
        raise_index_build_memory_limit();
        let registry = ObjectStoreRegistry::default();
        registry.insert(
            SCHEME,
            Arc::new(BeaconTablesProvider {
                inner: store.clone(),
            }),
        );
        // Lance's cache capacities are in BYTES, weighed by each entry's size.
        // They used to be entry counts, and the old `128, 128` here survived that
        // API change as 128 *bytes* per cache: effectively no caching, so every
        // scan re-read the dataset and column metadata. That is invisible on
        // narrow tables and very expensive on wide ones (Lance notes column
        // metadata alone can be ~40MB for a few hundred columns).
        let index_cache = Arc::new(MokaCacheBackend::with_capacity(DEFAULT_INDEX_CACHE_SIZE));
        let session = Arc::new(Session::with_index_cache_backend(
            index_cache.clone(),
            DEFAULT_METADATA_CACHE_SIZE,
            Arc::new(registry),
        ));
        Self {
            store,
            session,
            index_cache,
            locks: Mutex::new(HashMap::new()),
        }
    }

    /// The Lance session (carries the object-store registry) for open/write.
    pub fn session(&self) -> Arc<Session> {
        self.session.clone()
    }

    /// Remove every cache entry of the dataset at `uri` from the session.
    ///
    /// Lance keys its caches by URI and version number. A new table with the
    /// name of a dropped table has the same URI and starts again at version 1,
    /// so without this it reads the manifests and index lists of the dropped
    /// table, and then fails on the index files that `DROP` deleted.
    ///
    /// Lance hashes its cache keys, so it cannot remove the keys of one URI.
    /// This clears both caches for all tables. `DROP` is rare, so the cost is
    /// some cold reads after it.
    pub async fn forget(&self, _uri: &str) {
        self.session.file_metadata_cache().clear().await;
        self.index_cache.clear().await;
    }

    /// The tables object store, for `DROP` cleanup.
    pub fn store(&self) -> &Arc<DynObjectStore> {
        &self.store
    }

    /// The `db://` URI of a managed table:
    /// `db:///lance/<namespace>/<name>.lance`.
    pub fn table_uri(&self, namespace: &[String], name: &str) -> String {
        let ns = namespace.join("/");
        format!("{SCHEME}:///{PREFIX}/{ns}/{name}.lance")
    }

    /// The object-store key prefix for a table URI (everything after the scheme
    /// authority), used to enumerate a dataset's objects on `DROP`.
    pub fn object_path(uri: &str) -> object_store::path::Path {
        let parsed = Url::parse(uri).ok();
        let path = parsed
            .as_ref()
            .map(|u| u.path().trim_start_matches('/').to_string())
            .unwrap_or_default();
        // `Url::path` is percent-encoded; the store keys hold the decoded name.
        object_store::path::Path::from_url_path(&path)
            .unwrap_or_else(|_| object_store::path::Path::from(path))
    }

    /// The write lock guarding a given dataset URI (created on first use).
    pub fn lock(&self, uri: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.locks.lock();
        locks
            .entry(uri.to_string())
            .or_insert_with(|| Arc::new(AsyncMutex::new(())))
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn warehouse() -> LanceWarehouse {
        LanceWarehouse::new(Arc::new(InMemory::new()))
    }

    #[test]
    fn beacon_namespace_is_the_single_default() {
        assert_eq!(beacon_namespace(), vec![BEACON_NAMESPACE.to_string()]);
        assert_eq!(BEACON_NAMESPACE, "beacon");
    }

    /// The table URI is the `db://` address the redb object store resolves, and
    /// it is persisted in `table.json`, so its exact shape must stay stable.
    #[test]
    fn table_uri_has_the_expected_scheme_prefix_and_extension() {
        let wh = warehouse();
        assert_eq!(
            wh.table_uri(&beacon_namespace(), "orders"),
            "db:///lance/beacon/orders.lance"
        );
        // Nested namespaces are joined with '/'.
        assert_eq!(
            wh.table_uri(&["a".to_string(), "b".to_string()], "t"),
            "db:///lance/a/b/t.lance"
        );
    }

    /// `object_path` is the key prefix used to enumerate a dataset's files on
    /// DROP: it must be everything after the scheme+authority, with no leading
    /// slash (a leading slash would miss every object).
    #[test]
    fn object_path_strips_scheme_and_leading_slash() {
        let uri = "db:///lance/beacon/orders.lance";
        assert_eq!(
            LanceWarehouse::object_path(uri).as_ref(),
            "lance/beacon/orders.lance"
        );
    }

    /// The prefix must match the store keys, which hold the decoded name.
    #[test]
    fn object_path_decodes_the_uri_path() {
        let uri = warehouse().table_uri(&["beacon".to_string()], "odd name é");
        assert_eq!(
            LanceWarehouse::object_path(&uri).as_ref(),
            "lance/beacon/odd name é.lance"
        );
    }

    /// Lance sizes its I/O queue from this value. A capacity of 1 blocks the
    /// queue on the first table write, so a host with one CPU never started.
    /// The value is the Lance local default and never the CPU count.
    #[tokio::test]
    async fn store_io_parallelism_is_the_lance_local_default() {
        let provider = BeaconTablesProvider {
            inner: Arc::new(InMemory::new()),
        };
        let params = ObjectStoreParams::default();
        let store = provider
            .new_store(Url::parse("db:///lance").expect("valid url"), &params)
            .await
            .expect("store should build");
        assert_eq!(store.io_parallelism(), DEFAULT_LOCAL_IO_PARALLELISM);
        assert!(
            store.io_parallelism() >= 2,
            "an I/O capacity of 1 deadlocks the Lance scheduler"
        );
    }

    /// The same URI must hand back the *same* lock instance (so writers actually
    /// serialize), while different URIs get independent locks.
    #[test]
    fn locks_are_per_uri_and_stable() {
        let wh = warehouse();
        let a1 = wh.lock("db:///lance/beacon/a.lance");
        let a2 = wh.lock("db:///lance/beacon/a.lance");
        let b = wh.lock("db:///lance/beacon/b.lance");
        assert!(Arc::ptr_eq(&a1, &a2), "same URI must share one lock");
        assert!(!Arc::ptr_eq(&a1, &b), "different URIs get distinct locks");
    }
}
