//! In-memory `CREATE SECRET` store for object-store credentials.
//!
//! A [`Secret`] is a named set of credentials scoped to a URL prefix (its
//! `scope`, e.g. `s3://bucket` or `s3://` for all of S3). When an object store
//! must be built for a path, the [`SecretStore`] returns the secret whose scope
//! is the **longest matching prefix** of that path — so multiple accounts /
//! buckets can coexist and a broad `s3://` secret acts as a default.
//!
//! Credentials are held in memory only (nothing is persisted yet). The option
//! keys are `object_store` config keys (e.g. `access_key_id`,
//! `secret_access_key`, `region`, `endpoint`, `session_token`, `allow_http`),
//! so they can be handed straight to the backend builders.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use object_store::ObjectStore;
use parking_lot::RwLock;
use url::Url;

/// The object-store backend a [`Secret`] provides credentials for.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub enum SecretType {
    S3,
    Gcs,
    Azure,
    Http,
    /// Credentials for a remote Beacon instance's Flight SQL server (a bearer `token`, or
    /// `username`/`password`). Unlike the object-store types this is not resolved by URL — it is
    /// looked up by name when `ATTACH` references it.
    Beacon,
}

impl SecretType {
    /// Whether this secret type applies to a URL of the given scheme. [`SecretType::Beacon`] is
    /// never resolved by URL (it is referenced by name), so it matches no scheme.
    pub fn matches_scheme(&self, scheme: &str) -> bool {
        matches!(
            (self, scheme),
            (SecretType::S3, "s3" | "s3a")
                | (SecretType::Gcs, "gs")
                | (
                    SecretType::Azure,
                    "az" | "azure" | "abfs" | "abfss" | "wasb" | "wasbs" | "adl"
                )
                | (SecretType::Http, "http" | "https")
        )
    }

    /// Parse a `TYPE` token (case-insensitive), accepting the common aliases.
    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_uppercase().as_str() {
            "S3" => Some(SecretType::S3),
            "GCS" | "GS" => Some(SecretType::Gcs),
            "AZURE" | "AZ" => Some(SecretType::Azure),
            "HTTP" | "HTTPS" => Some(SecretType::Http),
            "BEACON" => Some(SecretType::Beacon),
            _ => None,
        }
    }

    /// The lowercase name (for `SHOW SECRETS` and error messages).
    pub fn as_str(&self) -> &'static str {
        match self {
            SecretType::S3 => "s3",
            SecretType::Gcs => "gcs",
            SecretType::Azure => "azure",
            SecretType::Http => "http",
            SecretType::Beacon => "beacon",
        }
    }

    /// The scheme-wide scope used when `SCOPE` is omitted (all of that backend).
    pub fn default_scope(&self) -> &'static str {
        match self {
            SecretType::S3 => "s3://",
            SecretType::Gcs => "gs://",
            SecretType::Azure => "az://",
            SecretType::Http => "https://",
            SecretType::Beacon => "beacon://",
        }
    }

    /// Whether the credential keys are Beacon Flight SQL credentials (`token`/`username`/`password`)
    /// rather than `object_store` config keys — used to skip the S3-style option-name aliasing.
    pub fn is_beacon(&self) -> bool {
        matches!(self, SecretType::Beacon)
    }
}

/// A named, scoped set of object-store credentials.
#[derive(Clone)]
pub struct Secret {
    /// Unique name (the key in the [`SecretStore`]).
    pub name: String,
    /// Which backend these credentials are for.
    pub secret_type: SecretType,
    /// URL-prefix scope this secret applies to, e.g. `s3://bucket` or `s3://`
    /// (all S3). Matched against a path as a longest-prefix.
    pub scope: String,
    /// `object_store` config keys → values (e.g. `access_key_id`,
    /// `secret_access_key`, `region`, `endpoint`, `session_token`,
    /// `allow_http`). Applied verbatim to the backend builder.
    pub options: HashMap<String, String>,
    /// Whether this secret is persisted (encrypted) in the database file and reloaded at open, vs.
    /// session-only (in memory for this process).
    pub persistent: bool,
}

// Manual Debug: never print credential *values* (only the option keys), so a
// secret can't leak into logs via a `{:?}` of the runtime/registry.
impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<&str> = self.options.keys().map(String::as_str).collect();
        keys.sort_unstable();
        f.debug_struct("Secret")
            .field("name", &self.name)
            .field("secret_type", &self.secret_type)
            .field("scope", &self.scope)
            .field("option_keys", &keys)
            .field("persistent", &self.persistent)
            .finish()
    }
}

/// In-memory, thread-safe secret store.
///
/// Also carries the deployment master key used to encrypt/decrypt credentials at
/// rest (e.g. external-database passwords). The store is published as a session
/// extension, so plan-time code reaches the key through it rather than through a
/// configuration type — keeping the lower layers free of a config dependency.
#[derive(Default)]
pub struct SecretStore {
    secrets: RwLock<HashMap<String, Secret>>,
    /// Counts changes to `secrets`, so caches can see stale entries.
    generation: AtomicU64,
    master_key: Option<[u8; 32]>,
    /// The object store persistent secrets are written to and reloaded from. `None` for an
    /// in-memory database (`:memory:`), where persistence has nowhere durable to go.
    persistence_store: Option<Arc<dyn ObjectStore>>,
}

impl SecretStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build a store carrying the deployment master key. `None` leaves credential
    /// encryption unavailable (storing an encrypted secret then fails closed).
    pub fn new_with_master_key(master_key: Option<[u8; 32]>) -> Self {
        Self {
            master_key,
            ..Default::default()
        }
    }

    /// Attach the object store persistent secrets live in (the database file's store). `None`
    /// leaves persistence unavailable (persisting a secret then fails closed).
    pub fn with_persistence_store(mut self, store: Option<Arc<dyn ObjectStore>>) -> Self {
        self.persistence_store = store;
        self
    }

    /// The deployment master key, or `None` when credential encryption is disabled.
    pub fn master_key(&self) -> Option<&[u8; 32]> {
        self.master_key.as_ref()
    }

    /// The store persistent secrets are written to, or `None` when persistence is unavailable
    /// (an in-memory database).
    pub fn persistence_store(&self) -> Option<&Arc<dyn ObjectStore>> {
        self.persistence_store.as_ref()
    }

    /// Insert (or replace) a secret, returning the previous one with that name.
    pub fn add(&self, secret: Secret) -> Option<Secret> {
        let previous = self.secrets.write().insert(secret.name.clone(), secret);
        self.generation.fetch_add(1, Ordering::AcqRel);
        previous
    }

    /// Look up a secret by name (a clone).
    pub fn get(&self, name: &str) -> Option<Secret> {
        self.secrets.read().get(name).cloned()
    }

    /// Remove a secret by name, returning it if present.
    pub fn remove(&self, name: &str) -> Option<Secret> {
        let removed = self.secrets.write().remove(name);
        if removed.is_some() {
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
        removed
    }

    /// A counter that [`Self::add`] and [`Self::remove`] increase. A cache built at an
    /// older generation can hold stale credentials.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Snapshot of all secrets (clones).
    pub fn list(&self) -> Vec<Secret> {
        self.secrets.read().values().cloned().collect()
    }

    pub fn is_empty(&self) -> bool {
        self.secrets.read().is_empty()
    }

    /// The best secret for the store that holds `url`, as [`Self::resolve`] gives it for the
    /// store root `scheme://authority/`.
    ///
    /// A store serves the whole bucket, so a scope with a path never matches.
    pub fn resolve_store(&self, url: &Url) -> Option<Secret> {
        let mut root = crate::registry::store_key_url(url);
        root.set_path("/");
        self.resolve(&root)
    }

    /// The best secret for `url`: the longest-scope secret whose type matches
    /// the URL scheme and whose scope is a prefix of the URL. `None` if no
    /// secret applies (the caller then falls back to the environment chain).
    pub fn resolve(&self, url: &Url) -> Option<Secret> {
        let url_str = url.as_str();
        let scheme = url.scheme();
        self.secrets
            .read()
            .values()
            .filter(|s| s.secret_type.matches_scheme(scheme) && scope_matches(&s.scope, url_str))
            .max_by_key(|s| s.scope.len())
            .cloned()
    }
}

impl fmt::Debug for SecretStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<String> = self.secrets.read().keys().cloned().collect();
        names.sort_unstable();
        f.debug_struct("SecretStore")
            .field("names", &names)
            .finish()
    }
}

/// Whether `scope` is a prefix of `url` respecting path-segment boundaries, so
/// `s3://bucket` matches `s3://bucket/x` but not `s3://bucketother/x`.
fn scope_matches(scope: &str, url: &str) -> bool {
    let Some(rest) = url.strip_prefix(scope) else {
        return false;
    };
    rest.is_empty() || scope.ends_with('/') || rest.starts_with('/')
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn add_list_remove() {
        let store = SecretStore::new();
        assert!(store.is_empty());
        assert!(store.add(secret("a", SecretType::S3, "s3://")).is_none());
        assert_eq!(store.list().len(), 1);
        // replacing returns the old value
        assert!(store.add(secret("a", SecretType::S3, "s3://x")).is_some());
        assert_eq!(store.list().len(), 1);
        assert!(store.remove("a").is_some());
        assert!(store.is_empty());
    }

    #[test]
    fn resolve_store_matches_backend_and_bucket_scopes_only() {
        let url = Url::parse("s3://bucket/obs/a.nc").unwrap();
        for scope in ["s3://", "s3://bucket", "s3://bucket/"] {
            let store = SecretStore::new();
            store.add(secret("a", SecretType::S3, scope));
            assert!(store.resolve_store(&url).is_some(), "{scope}");
            let key = Url::parse("s3://bucket").unwrap();
            assert!(store.resolve_store(&key).is_some(), "{scope}");
        }
        let store = SecretStore::new();
        store.add(secret("a", SecretType::S3, "s3://bucket/obs"));
        assert!(store.resolve_store(&url).is_none());
    }

    #[test]
    fn remove_changes_the_generation_only_when_it_removes_a_secret() {
        let store = SecretStore::new();
        store.add(secret("a", SecretType::S3, "s3://"));
        let added = store.generation();
        assert!(store.remove("missing").is_none());
        assert_eq!(store.generation(), added);
        assert!(store.remove("a").is_some());
        assert_eq!(store.generation(), added + 1);
    }

    #[test]
    fn resolve_longest_prefix_wins() {
        let store = SecretStore::new();
        store.add(secret("default", SecretType::S3, "s3://"));
        store.add(secret("private", SecretType::S3, "s3://private"));

        let pick = |u: &str| store.resolve(&Url::parse(u).unwrap()).map(|s| s.name);
        assert_eq!(pick("s3://private/y").as_deref(), Some("private"));
        assert_eq!(pick("s3://public/x").as_deref(), Some("default"));
    }

    #[test]
    fn resolve_respects_segment_boundary() {
        let store = SecretStore::new();
        store.add(secret("bucket", SecretType::S3, "s3://bucket"));
        // Same prefix string but different bucket must NOT match.
        assert!(
            store
                .resolve(&Url::parse("s3://bucketother/x").unwrap())
                .is_none()
        );
        assert_eq!(
            store
                .resolve(&Url::parse("s3://bucket/x").unwrap())
                .map(|s| s.name)
                .as_deref(),
            Some("bucket")
        );
    }

    #[test]
    fn resolve_filters_by_type() {
        let store = SecretStore::new();
        store.add(secret("s3", SecretType::S3, "s3://"));
        // A gs:// URL must not match an S3 secret.
        assert!(
            store
                .resolve(&Url::parse("gs://bucket/x").unwrap())
                .is_none()
        );
    }

    #[test]
    fn matches_scheme_covers_every_backend_alias() {
        // The alias lists must agree with the ones `build_object_store` switches
        // on, or a secret silently stops applying to e.g. `s3a://` or `abfss://`.
        for scheme in ["s3", "s3a"] {
            assert!(SecretType::S3.matches_scheme(scheme), "{scheme}");
        }
        for scheme in ["az", "azure", "abfs", "abfss", "wasb", "wasbs", "adl"] {
            assert!(SecretType::Azure.matches_scheme(scheme), "{scheme}");
        }
        assert!(SecretType::Gcs.matches_scheme("gs"));
        assert!(SecretType::Http.matches_scheme("http"));
        assert!(SecretType::Http.matches_scheme("https"));

        // …and they do not overlap.
        assert!(!SecretType::S3.matches_scheme("gs"));
        assert!(!SecretType::Gcs.matches_scheme("s3"));
        assert!(!SecretType::Http.matches_scheme("file"));
    }

    #[test]
    fn a_scope_ending_in_a_slash_matches_mid_segment() {
        // `s3://bucket/prefix/` is an explicit path prefix, so it may match a
        // key that continues without a further separator.
        let store = SecretStore::new();
        store.add(secret("p", SecretType::S3, "s3://bucket/prefix/"));
        assert_eq!(
            store
                .resolve(&Url::parse("s3://bucket/prefix/deep/x").unwrap())
                .map(|s| s.name)
                .as_deref(),
            Some("p")
        );
        assert!(
            store
                .resolve(&Url::parse("s3://bucket/other/x").unwrap())
                .is_none()
        );
    }

    #[test]
    fn debug_redacts_option_values() {
        let mut options = HashMap::new();
        options.insert("access_key_id".to_string(), "AKIASECRET".to_string());
        options.insert("secret_access_key".to_string(), "topsecret".to_string());
        let s = Secret {
            name: "s".into(),
            secret_type: SecretType::S3,
            scope: "s3://".into(),
            options,
            persistent: false,
        };
        let dbg = format!("{s:?}");
        assert!(!dbg.contains("AKIASECRET"), "leaked key id: {dbg}");
        assert!(!dbg.contains("topsecret"), "leaked secret: {dbg}");
        // keys are fine to show
        assert!(dbg.contains("access_key_id"), "{dbg}");
    }
}
