//! A lazy [`ObjectStoreRegistry`] that materializes remote object stores on
//! demand, DataFusion-CLI style.
//!
//! [`LazyObjectStoreRegistry`] wraps a [`DefaultObjectStoreRegistry`] (which
//! holds beacon's eagerly-registered stores — `datasets://`, `db://`, `tmp://`,
//! and the built-in `file://`). On a lookup **miss** for a
//! supported remote scheme (`s3`/`gs`/`az`/`http`…), it builds the backing
//! store from the environment, layering in credentials from a matching
//! [`Secret`] (see [`crate::secrets`]), caches it in its own map, and returns
//! it. Subsequent lookups hit the cache until a secret is added or removed;
//! the next lookup then builds the store again. Eager stores are never rebuilt.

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
use parking_lot::RwLock;
use url::Url;

use crate::secrets::{Secret, SecretStore};

/// An [`ObjectStoreRegistry`] that lazily builds remote stores on a miss, using
/// credentials from an in-memory [`SecretStore`].
pub struct LazyObjectStoreRegistry {
    inner: DefaultObjectStoreRegistry,
    /// Lazily built stores by `scheme://authority`, with the secret generation they saw.
    lazy: RwLock<HashMap<String, (u64, Arc<dyn ObjectStore>)>>,
    secrets: Arc<SecretStore>,
    local_files: LocalFiles,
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
        self.inner.register_store(url, store)
    }

    fn deregister_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        self.inner.deregister_store(url).or_else(|err| {
            match self.lazy.write().remove(store_key_url(url).as_str()) {
                Some((_, store)) => Ok(store),
                None => Err(err),
            }
        })
    }

    fn get_store(&self, url: &Url) -> datafusion::error::Result<Arc<dyn ObjectStore>> {
        // Eager stores win and are never rebuilt.
        if let Ok(store) = self.inner.get_store(url) {
            return Ok(store);
        }

        if url.scheme() == "file"
            && let Some(refusal) = self.file_scheme_refusal()
        {
            return Err(refusal);
        }

        let key = store_key_url(url);
        // Read the generation before the secret, so a later change forces a rebuild.
        let generation = self.secrets.generation();
        if let Some((built_at, store)) = self.lazy.read().get(key.as_str())
            && *built_at == generation
        {
            return Ok(store.clone());
        }

        // Miss or stale: build with the best matching secret, or the environment chain.
        let secret = self.secrets.resolve_store(url);
        let store = build_object_store(&key, secret.as_ref())?;
        self.lazy
            .write()
            .insert(key.to_string(), (generation, store.clone()));
        tracing::debug!(
            store = %key,
            secret = ?secret.as_ref().map(|s| &s.name),
            "lazily materialized object store",
        );
        Ok(store)
    }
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

/// The S3 settings of a storage secret, as [`s3_config`] gives them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct S3SecretConfig {
    /// The options with a known `object_store` config key.
    pub options: Vec<(AmazonS3ConfigKey, String)>,
    /// The option names that are not an `object_store` S3 config key.
    pub unknown_keys: Vec<String>,
}

/// The S3 settings of `secret` as `object_store` config keys, plus the names of unknown keys.
///
/// Every S3 client of Beacon reads a storage secret through this function. It logs nothing: the
/// caller decides how to report an unknown key.
pub fn s3_config(secret: Option<&Secret>) -> S3SecretConfig {
    let mut config = S3SecretConfig::default();
    let Some(secret) = secret else {
        return config;
    };
    for (k, v) in &secret.options {
        match k.parse::<AmazonS3ConfigKey>() {
            Ok(key) => config.options.push((key, v.clone())),
            Err(_) => config.unknown_keys.push(k.clone()),
        }
    }
    config
}

/// Parses a boolean config value with the rule of `object_store`.
///
/// `1`, `true`, `on`, `yes` and `y` are `true`; `0`, `false`, `off`, `no` and `n` are `false`,
/// in each case. Another value gives `None`, which `object_store` refuses.
pub fn parse_config_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" | "y" => Some(true),
        "0" | "false" | "off" | "no" | "n" => Some(false),
        _ => None,
    }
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
            let config = s3_config(secret);
            for key in &config.unknown_keys {
                tracing::warn!(%key, "ignoring unknown S3 secret option");
            }
            for (key, value) in config.options {
                builder = builder.with_config(key, value);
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
        "http" | "https" => Arc::new(
            HttpBuilder::new()
                .with_url(url.as_str())
                .build()
                .map_err(|e| exec_datafusion_err!("failed to build HTTP store for {url}: {e}"))?,
        ),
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

    fn secret(name: &str, ty: SecretType, scope: &str) -> Secret {
        Secret {
            name: name.to_string(),
            secret_type: ty,
            scope: scope.to_string(),
            options: HashMap::new(),
            persistent: false,
        }
    }

    #[test]
    fn a_new_secret_rebuilds_the_store() {
        let secrets = Arc::new(SecretStore::new());
        let registry = LazyObjectStoreRegistry::new(secrets.clone());
        let url = Url::parse("s3://bucket/x").unwrap();

        let first = registry.get_store(&url).unwrap();
        secrets.add(secret("b", SecretType::S3, "s3://bucket"));
        let second = registry.get_store(&url).unwrap();
        assert!(!Arc::ptr_eq(&first, &second), "store was not rebuilt");

        secrets.remove("b");
        let third = registry.get_store(&url).unwrap();
        assert!(!Arc::ptr_eq(&second, &third), "store was not rebuilt");
    }

    #[test]
    fn no_secret_change_keeps_the_store() {
        let secrets = Arc::new(SecretStore::new());
        secrets.add(secret("b", SecretType::S3, "s3://bucket"));
        let registry = LazyObjectStoreRegistry::new(secrets);
        let url = Url::parse("s3://bucket/x").unwrap();

        let first = registry.get_store(&url).unwrap();
        let second = registry.get_store(&url).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn an_eager_store_is_never_rebuilt() {
        let secrets = Arc::new(SecretStore::new());
        let registry = LazyObjectStoreRegistry::new(secrets.clone());
        let url = Url::parse("datasets://").unwrap();
        let eager: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        registry.register_store(&url, eager.clone());

        secrets.add(secret("b", SecretType::S3, "s3://"));
        let hit = registry
            .get_store(&Url::parse("datasets:///obs/a.csv").unwrap())
            .unwrap();
        assert!(Arc::ptr_eq(&hit, &eager));
    }

    #[test]
    fn deregister_removes_a_lazy_store() {
        let registry = LazyObjectStoreRegistry::new(Arc::new(SecretStore::new()));
        let url = Url::parse("s3://bucket/x").unwrap();

        let first = registry.get_store(&url).unwrap();
        let removed = registry
            .deregister_store(&Url::parse("s3://bucket").unwrap())
            .unwrap();
        assert!(Arc::ptr_eq(&first, &removed));
        let second = registry.get_store(&url).unwrap();
        assert!(!Arc::ptr_eq(&first, &second), "store was not removed");
    }

    #[test]
    fn config_bools_follow_the_object_store_rule() {
        for (value, parsed) in [
            ("true", Some(true)),
            ("1", Some(true)),
            ("yes", Some(true)),
            ("Y", Some(true)),
            ("false", Some(false)),
            ("off", Some(false)),
            ("notabool", None),
            (" true", None),
        ] {
            assert_eq!(parse_config_bool(value), parsed, "{value}");
            // `object_store` builds the store only for a value that it parses.
            let built = AmazonS3Builder::new()
                .with_bucket_name("bucket")
                .with_config(AmazonS3ConfigKey::SkipSignature, value)
                .build();
            assert_eq!(built.is_ok(), parsed.is_some(), "{value}");
        }
    }

    #[test]
    fn s3_config_reports_unknown_keys() {
        let mut secret = secret("b", SecretType::S3, "s3://bucket");
        secret.options = HashMap::from([
            ("region".to_string(), "eu-west-1".to_string()),
            ("not_a_real_key".to_string(), "x".to_string()),
        ]);
        let config = s3_config(Some(&secret));
        assert_eq!(
            config.options,
            [(AmazonS3ConfigKey::Region, "eu-west-1".to_string())]
        );
        assert_eq!(config.unknown_keys, ["not_a_real_key"]);
        assert_eq!(s3_config(None), S3SecretConfig::default());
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
