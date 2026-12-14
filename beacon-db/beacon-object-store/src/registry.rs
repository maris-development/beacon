//! A lazy [`ObjectStoreRegistry`] that materializes remote object stores on
//! demand, DataFusion-CLI style.
//!
//! [`LazyObjectStoreRegistry`] wraps a [`DefaultObjectStoreRegistry`] (which
//! holds beacon's eagerly-registered stores — `datasets://`, `db://`, `tmp://`,
//! and the built-in `file://`). On a lookup **miss** for a
//! supported remote scheme (`s3`/`gs`/`az`/`http`…), it builds the backing
//! store from the environment, layering in credentials from a matching
//! [`Secret`] (see [`crate::secrets`]), caches it, and returns it. Subsequent
//! lookups hit the cache until a secret is added or removed.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use datafusion::common::exec_datafusion_err;
use datafusion::execution::object_store::{DefaultObjectStoreRegistry, ObjectStoreRegistry};
use object_store::ObjectStore;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::azure::{AzureConfigKey, MicrosoftAzureBuilder};
use object_store::gcp::{GoogleCloudStorageBuilder, GoogleConfigKey};
use object_store::http::HttpBuilder;
use object_store::local::LocalFileSystem;
use object_store::{ClientConfigKey, ClientOptions};
use parking_lot::RwLock;
use url::Url;

use crate::secrets::{Secret, SecretStore};

/// An [`ObjectStoreRegistry`] that lazily builds remote stores on a miss, using
/// credentials from an in-memory [`SecretStore`].
pub struct LazyObjectStoreRegistry {
    inner: DefaultObjectStoreRegistry,
    /// The stores built on a miss, by store key, with the secret generation
    /// they were built from. A store from an older generation is rebuilt, so
    /// CREATE SECRET and DROP SECRET apply to the next query.
    lazy: RwLock<HashMap<Url, LazyStore>>,
    secrets: Arc<SecretStore>,
    local_files: LocalFiles,
}

/// A store built on a miss, see [`LazyObjectStoreRegistry::lazy`].
struct LazyStore {
    generation: u64,
    store: Arc<dyn ObjectStore>,
}

/// What a `file://` URL reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalFiles {
    /// The whole disk, through the built-in `file://` store.
    WholeDisk,
    /// Only the store that [`LazyObjectStoreRegistry::with_local_files`] registered.
    Scoped,
    /// Nothing.
    Absent,
}

impl LazyObjectStoreRegistry {
    /// A registry backed by the given secret store. The inner
    /// [`DefaultObjectStoreRegistry`] starts with the built-in `file://` store;
    /// beacon's other stores are registered on top via
    /// [`ObjectStoreRegistry::register_store`].
    pub fn new(secrets: Arc<SecretStore>) -> Self {
        Self {
            inner: DefaultObjectStoreRegistry::new(),
            lazy: RwLock::new(HashMap::new()),
            secrets,
            local_files: LocalFiles::WholeDisk,
        }
    }

    /// Sets the store that `file://` reaches, in place of the whole disk.
    ///
    /// `Some(store)` registers `store` as `file://`. `None` removes `file://`, so each
    /// `file://` URL fails. After this call the registry never builds a `file` store.
    pub fn with_local_files(mut self, local: Option<Arc<dyn ObjectStore>>) -> Self {
        let file_url = Url::parse("file://").expect("a valid file URL");
        self.local_files = match local {
            Some(store) => {
                self.inner.register_store(&file_url, store);
                LocalFiles::Scoped
            }
            None => {
                // The built-in store can be absent already; the result is the same.
                let _ = self.inner.deregister_store(&file_url);
                LocalFiles::Absent
            }
        };
        self
    }

    /// The secret store this registry consults; mutate it to add/remove
    /// credentials at runtime.
    pub fn secrets(&self) -> &Arc<SecretStore> {
        &self.secrets
    }
}

impl LazyObjectStoreRegistry {
    /// The error for a `file://` URL that the registry cannot give, or `None` when it builds one.
    fn file_scheme_refusal(&self) -> Option<datafusion::error::DataFusionError> {
        match self.local_files {
            LocalFiles::WholeDisk => None,
            LocalFiles::Scoped => Some(exec_datafusion_err!(
                "file:// reads only the local datasets directory"
            )),
            LocalFiles::Absent => Some(exec_datafusion_err!(
                "local paths are not available: this runtime has no local datasets directory; \
                 use a path with no scheme"
            )),
        }
    }
}

impl fmt::Debug for LazyObjectStoreRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazyObjectStoreRegistry")
            .field("secrets", &self.secrets)
            .finish()
    }
}

impl ObjectStoreRegistry for LazyObjectStoreRegistry {
    fn register_store(
        &self,
        url: &Url,
        store: Arc<dyn ObjectStore>,
    ) -> Option<Arc<dyn ObjectStore>> {
        // An explicit store replaces a lazily built one for the same key.
        let lazy = self.lazy.write().remove(&store_key_url(url));
        let previous = self.inner.register_store(url, store);
        match previous {
            Some(previous) => Some(previous),
            None => lazy.map(lazy_store_handle),
        }
    }

    fn deregister_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        if let Some(lazy) = self.lazy.write().remove(&store_key_url(url)) {
            return Ok(lazy.store);
        }
        self.inner.deregister_store(url)
    }

    fn get_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        // Fast path: an eager beacon store or file://.
        if let Ok(store) = self.inner.get_store(url) {
            return Ok(store);
        }

        if url.scheme() == "file"
            && let Some(refusal) = self.file_scheme_refusal()
        {
            return Err(refusal);
        }

        // Read the generation before the secrets, so a change during the build
        // marks the new store as stale.
        let generation = self.secrets.generation();
        let key = store_key_url(url);
        if let Some(lazy) = self.lazy.read().get(&key)
            && lazy.generation == generation
        {
            return Ok(lazy.store.clone());
        }

        // Miss or stale: build for a supported remote scheme, using the best
        // matching secret (or the environment chain if none applies).
        let secret = self.secrets.resolve(url);
        let store = build_object_store(&key, secret.as_ref())?;
        self.lazy.write().insert(
            key.clone(),
            LazyStore {
                generation,
                store: store.clone(),
            },
        );
        tracing::debug!(
            store = %key,
            secret = ?secret.as_ref().map(|s| &s.name),
            "lazily materialized object store",
        );
        Ok(store)
    }
}

/// The client options of a TYPE HTTP secret.
///
/// `bearer_token` (or `token`) sends an `Authorization: Bearer` header. The
/// other keys are `object_store` client keys, e.g. `timeout` or `allow_http`.
/// An unknown key is an error, so a secret never applies only in part.
fn http_client_options(
    url: &Url,
    opts: &HashMap<String, String>,
) -> datafusion::error::Result<ClientOptions> {
    let mut client = ClientOptions::new();
    let mut headers = http::HeaderMap::new();
    for (k, v) in opts {
        if k == "bearer_token" || k == "token" {
            let mut value = match http::HeaderValue::from_str(&format!("Bearer {v}")) {
                Ok(value) => value,
                Err(e) => {
                    return Err(exec_datafusion_err!(
                        "invalid HTTP secret token for {url}: {e}"
                    ));
                }
            };
            value.set_sensitive(true);
            headers.insert(http::header::AUTHORIZATION, value);
            continue;
        }
        match k.parse::<ClientConfigKey>() {
            Ok(key) => client = client.with_config(key, v.as_str()),
            Err(e) => {
                return Err(exec_datafusion_err!(
                    "unknown HTTP secret option `{k}` for {url}: {e}"
                ));
            }
        }
    }
    if !headers.is_empty() {
        client = client.with_default_headers(headers);
    }
    Ok(client)
}

fn lazy_store_handle(lazy: LazyStore) -> Arc<dyn ObjectStore> {
    lazy.store
}

/// The `scheme://authority` key an [`ObjectStoreRegistry`] uses to identify a
/// store, derived from a full object URL (the object path is irrelevant).
pub fn store_key_url(url: &Url) -> Url {
    let mut key = url.clone();
    key.set_path("");
    key.set_query(None);
    key.set_fragment(None);
    key
}

/// Build an [`ObjectStore`] for a `scheme://authority` URL. Credentials come
/// from `secret` (its `options` are `object_store` config keys applied to the
/// backend builder) layered over the standard environment chain
/// (`*Builder::from_env`); mirrors `beacon_object_storage::S3Config`.
pub fn build_object_store(
    url: &Url,
    secret: Option<&Secret>,
) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
    let opts = secret.map(|s| &s.options);
    let store: Arc<dyn ObjectStore> = match url.scheme() {
        "s3" | "s3a" => {
            let mut builder = AmazonS3Builder::from_env().with_url(url.as_str());
            if let Some(opts) = opts {
                for (k, v) in opts {
                    match k.parse::<AmazonS3ConfigKey>() {
                        Ok(key) => builder = builder.with_config(key, v.as_str()),
                        Err(e) => {
                            tracing::warn!(key = %k, error = %e, "ignoring unknown S3 secret option")
                        }
                    }
                }
            }
            // Sized pages, walked in parallel shards. See `big_page_list`.
            Arc::new(crate::big_page_list::BigPageList::new(
                builder
                    .build()
                    .map_err(|e| exec_datafusion_err!("failed to build S3 store for {url}: {e}"))?,
            ))
        }
        "gs" => {
            let mut builder = GoogleCloudStorageBuilder::from_env().with_url(url.as_str());
            if let Some(opts) = opts {
                for (k, v) in opts {
                    match k.parse::<GoogleConfigKey>() {
                        Ok(key) => builder = builder.with_config(key, v.as_str()),
                        Err(e) => {
                            tracing::warn!(key = %k, error = %e, "ignoring unknown GCS secret option")
                        }
                    }
                }
            }
            Arc::new(
                builder.build().map_err(|e| {
                    exec_datafusion_err!("failed to build GCS store for {url}: {e}")
                })?,
            )
        }
        "az" | "azure" | "abfs" | "abfss" | "wasb" | "wasbs" | "adl" => {
            let mut builder = MicrosoftAzureBuilder::from_env().with_url(url.as_str());
            if let Some(opts) = opts {
                for (k, v) in opts {
                    match k.parse::<AzureConfigKey>() {
                        Ok(key) => builder = builder.with_config(key, v.as_str()),
                        Err(e) => {
                            tracing::warn!(key = %k, error = %e, "ignoring unknown Azure secret option")
                        }
                    }
                }
            }
            Arc::new(
                builder.build().map_err(|e| {
                    exec_datafusion_err!("failed to build Azure store for {url}: {e}")
                })?,
            )
        }
        "http" | "https" => {
            let mut builder = HttpBuilder::new().with_url(url.as_str());
            if let Some(opts) = opts {
                builder = builder.with_client_options(http_client_options(url, opts)?);
            }
            match builder.build() {
                Ok(store) => Arc::new(store),
                Err(e) => {
                    return Err(exec_datafusion_err!(
                        "failed to build HTTP store for {url}: {e}"
                    ));
                }
            }
        }
        "file" => Arc::new(LocalFileSystem::new()),
        other => {
            return Err(exec_datafusion_err!(
                "unsupported object store scheme `{other}`"
            ));
        }
    };
    Ok(store)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use object_store::memory::InMemory;

    use super::*;
    use crate::secrets::SecretType;

    #[test]
    fn store_key_strips_path() {
        let key = store_key_url(&Url::parse("s3://bucket/a/b.parquet").unwrap());
        assert_eq!(key.as_str(), "s3://bucket");
    }

    #[test]
    fn lazy_builds_and_caches_s3_on_miss() {
        let registry = LazyObjectStoreRegistry::new(Arc::new(SecretStore::new()));
        let url = Url::parse("s3://bucket/a/x.parquet").unwrap();

        // First lookup materializes the store...
        let first = registry.get_store(&url).unwrap();
        // ...and a second returns the cached instance (same Arc).
        let second = registry.get_store(&url).unwrap();
        assert!(Arc::ptr_eq(&first, &second), "store was not cached");
    }

    #[test]
    fn lazy_build_applies_secret_and_ignores_unknown_keys() {
        let secrets = Arc::new(SecretStore::new());
        let mut options = HashMap::new();
        options.insert("region".to_string(), "eu-west-1".to_string());
        options.insert("access_key_id".to_string(), "AKIA".to_string());
        options.insert("secret_access_key".to_string(), "shhh".to_string());
        // An unknown option must be ignored, not fail the build.
        options.insert("not_a_real_key".to_string(), "whatever".to_string());
        secrets.add(Secret {
            name: "s3".into(),
            secret_type: SecretType::S3,
            scope: "s3://bucket".into(),
            options,
            persistent: false,
        });

        let registry = LazyObjectStoreRegistry::new(secrets);
        // Build succeeds (credentials are resolved lazily at request time).
        assert!(
            registry
                .get_store(&Url::parse("s3://bucket/a/x.parquet").unwrap())
                .is_ok()
        );
    }

    fn s3_secret(name: &str, scope: &str) -> Secret {
        Secret {
            name: name.into(),
            secret_type: SecretType::S3,
            scope: scope.into(),
            options: HashMap::from([("region".to_string(), "eu-west-1".to_string())]),
            persistent: false,
        }
    }

    #[test]
    fn a_secret_change_rebuilds_the_cached_store() {
        let secrets = Arc::new(SecretStore::new());
        let registry = LazyObjectStoreRegistry::new(secrets.clone());
        let url = Url::parse("s3://bucket/").unwrap();

        let without = registry.get_store(&url).unwrap();
        secrets.add(s3_secret("s", "s3://bucket"));
        let with = registry.get_store(&url).unwrap();
        assert!(
            !Arc::ptr_eq(&without, &with),
            "CREATE SECRET kept the old store"
        );
        assert!(
            Arc::ptr_eq(&with, &registry.get_store(&url).unwrap()),
            "no cache"
        );

        secrets.remove("s");
        let dropped = registry.get_store(&url).unwrap();
        assert!(
            !Arc::ptr_eq(&with, &dropped),
            "DROP SECRET kept the old store"
        );
    }

    #[test]
    fn a_lazy_store_can_be_deregistered_and_replaced() {
        let registry = LazyObjectStoreRegistry::new(Arc::new(SecretStore::new()));
        let url = Url::parse("s3://bucket/").unwrap();
        let built = registry.get_store(&url).unwrap();
        let removed = registry.deregister_store(&url).unwrap();
        assert!(Arc::ptr_eq(&built, &removed));

        let explicit: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        registry.get_store(&url).unwrap();
        registry.register_store(&url, explicit.clone());
        assert!(Arc::ptr_eq(&explicit, &registry.get_store(&url).unwrap()));
    }

    #[test]
    fn an_http_secret_applies_or_fails() {
        let secrets = Arc::new(SecretStore::new());
        secrets.add(Secret {
            name: "web".into(),
            secret_type: SecretType::Http,
            scope: "https://data.example.org".into(),
            options: HashMap::from([
                ("bearer_token".to_string(), "abc".to_string()),
                ("timeout".to_string(), "30s".to_string()),
            ]),
            persistent: false,
        });
        secrets.add(Secret {
            name: "typo".into(),
            secret_type: SecretType::Http,
            scope: "https://other.example.org".into(),
            options: HashMap::from([("not_a_key".to_string(), "x".to_string())]),
            persistent: false,
        });
        let registry = LazyObjectStoreRegistry::new(secrets);

        registry
            .get_store(&Url::parse("https://data.example.org/").unwrap())
            .unwrap();
        let err = registry
            .get_store(&Url::parse("https://other.example.org/").unwrap())
            .unwrap_err();
        assert!(err.to_string().contains("not_a_key"), "{err}");
    }

    #[test]
    fn file_scheme_hits_inner_default_store() {
        let registry = LazyObjectStoreRegistry::new(Arc::new(SecretStore::new()));
        assert!(
            registry
                .get_store(&Url::parse("file:///tmp/x").unwrap())
                .is_ok()
        );
    }

    #[test]
    fn no_local_files_refuses_every_file_url() {
        let registry =
            LazyObjectStoreRegistry::new(Arc::new(SecretStore::new())).with_local_files(None);

        for url in [
            "file://localhost/etc/passwd",
            "file:///etc",
            "file://otherhost/etc",
        ] {
            let err = registry.get_store(&Url::parse(url).unwrap()).unwrap_err();
            assert!(
                err.to_string().contains(
                    "local paths are not available: this runtime has no local datasets \
                     directory; use a path with no scheme"
                ),
                "{url}: {err}"
            );
        }
    }

    #[test]
    fn local_files_reach_only_the_scoped_store() {
        let scoped: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let registry = LazyObjectStoreRegistry::new(Arc::new(SecretStore::new()))
            .with_local_files(Some(scoped.clone()));

        let hit = registry
            .get_store(&Url::parse("file:///obs/a.csv").unwrap())
            .unwrap();
        assert!(Arc::ptr_eq(&hit, &scoped));

        let err = registry
            .get_store(&Url::parse("file://otherhost/etc/passwd").unwrap())
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("file:// reads only the local datasets directory"),
            "{err}"
        );
    }

    #[test]
    fn register_store_passthrough() {
        let registry = LazyObjectStoreRegistry::new(Arc::new(SecretStore::new()));
        let url = Url::parse("datasets://").unwrap();
        registry.register_store(&url, Arc::new(InMemory::new()));
        assert!(registry.get_store(&url).is_ok());
    }

    #[test]
    fn unsupported_scheme_errors() {
        let registry = LazyObjectStoreRegistry::new(Arc::new(SecretStore::new()));
        assert!(
            registry
                .get_store(&Url::parse("ftp://host/x").unwrap())
                .is_err()
        );
    }
}
