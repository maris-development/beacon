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
    /// See [`SecretStore::generation`].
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
        let mut secrets = self.secrets.write();
        self.generation.fetch_add(1, Ordering::AcqRel);
        secrets.insert(secret.name.clone(), secret)
    }

    /// A counter that changes on each [`add`](Self::add) and each
    /// [`remove`](Self::remove) of a secret.
    ///
    /// A store built from the secrets is stale when this value changes.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Look up a secret by name (a clone).
    pub fn get(&self, name: &str) -> Option<Secret> {
        self.secrets.read().get(name).cloned()
    }

    /// Remove a secret by name, returning it if present.
    pub fn remove(&self, name: &str) -> Option<Secret> {
        let mut secrets = self.secrets.write();
        let removed = secrets.remove(name);
        if removed.is_some() {
            self.generation.fetch_add(1, Ordering::AcqRel);
        }
        removed
    }

    /// Snapshot of all secrets (clones).
    pub fn list(&self) -> Vec<Secret> {
        self.secrets.read().values().cloned().collect()
    }

    pub fn is_empty(&self) -> bool {
        self.secrets.read().is_empty()
    }

    /// The best secret for `url`: the longest-scope secret whose type matches
    /// the URL scheme and whose scope is a prefix of the URL. `None` if no
    /// secret applies (the caller then falls back to the environment chain).
    ///
    /// The registry calls this with a `scheme://authority` URL, because it
    /// builds one store per bucket or container. A scope path then cannot
    /// narrow the match, so the secret applies to the whole bucket. A URL with
    /// a path must match the scope path at a segment boundary.
    pub fn resolve(&self, url: &Url) -> Option<Secret> {
        let secrets = self.secrets.read();
        let mut best: Option<&Secret> = None;
        for secret in secrets.values() {
            if !secret.secret_type.matches_scheme(url.scheme())
                || !scope_matches(&secret.scope, url)
            {
                continue;
            }
            let better = match best {
                None => true,
                Some(current) => {
                    (secret.scope.len(), &secret.name) > (current.scope.len(), &current.name)
                }
            };
            if better {
                best = Some(secret);
            }
        }
        best.cloned()
    }
}

/// The scheme that names a whole backend, so its aliases match one scope.
fn scheme_family(scheme: &str) -> String {
    let scheme = scheme.to_ascii_lowercase();
    match scheme.as_str() {
        "s3a" => "s3".to_string(),
        "azure" | "abfs" | "abfss" | "wasb" | "wasbs" | "adl" => "az".to_string(),
        "http" => "https".to_string(),
        _ => scheme,
    }
}

/// The `[user@]host[:port]` part of `url`.
fn url_authority(url: &Url) -> String {
    let mut authority = String::new();
    if !url.username().is_empty() {
        authority.push_str(url.username());
        authority.push('@');
    }
    authority.push_str(url.host_str().unwrap_or(""));
    if let Some(port) = url.port() {
        authority.push(':');
        authority.push_str(&port.to_string());
    }
    authority
}

/// Whether `scope` covers `url`.
///
/// The scheme matches by family, so `az://` covers `abfss://` and `https://`
/// covers `http://`. A scope with no authority covers the whole backend. Else
/// the authority must be equal, without regard to case. The scope path counts
/// only when `url` has a path; then it must be a prefix at a segment boundary,
/// so `s3://bucket/a` covers `s3://bucket/a/x` but not `s3://bucket/ab`.
fn scope_matches(scope: &str, url: &Url) -> bool {
    let Some((scope_scheme, rest)) = scope.trim().split_once("://") else {
        return false;
    };
    if scheme_family(scope_scheme) != scheme_family(url.scheme()) {
        return false;
    }
    let (scope_authority, scope_path) = match rest.split_once('/') {
        Some((authority, path)) => (authority, path),
        None => (rest, ""),
    };
    if scope_authority.is_empty() {
        return true;
    }
    if !scope_authority.eq_ignore_ascii_case(&url_authority(url)) {
        return false;
    }
    let url_path = url.path().trim_start_matches('/');
    let scope_path = scope_path.trim_matches('/');
    if url_path.is_empty() || scope_path.is_empty() {
        return true;
    }
    let Some(after) = url_path.strip_prefix(scope_path) else {
        return false;
    };
    after.is_empty() || after.starts_with('/')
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

    fn resolved_name(store: &SecretStore, url: &str) -> Option<String> {
        let secret = store.resolve(&Url::parse(url).unwrap())?;
        Some(secret.name)
    }

    #[test]
    fn a_scope_with_a_path_covers_its_store_url() {
        // The registry resolves `scheme://authority` URLs only.
        let store = SecretStore::new();
        store.add(secret("path", SecretType::S3, "s3://bucket/prefix"));
        store.add(secret("slash", SecretType::Gcs, "gs://bucket/"));
        assert_eq!(
            resolved_name(&store, "s3://bucket").as_deref(),
            Some("path")
        );
        assert_eq!(
            resolved_name(&store, "s3://bucket/").as_deref(),
            Some("path")
        );
        assert_eq!(
            resolved_name(&store, "gs://bucket").as_deref(),
            Some("slash")
        );
        assert_eq!(resolved_name(&store, "s3://other"), None);
        // A URL with a path still respects the scope path.
        assert_eq!(
            resolved_name(&store, "s3://bucket/prefix/x").as_deref(),
            Some("path")
        );
        assert_eq!(resolved_name(&store, "s3://bucket/prefixed/x"), None);
    }

    #[test]
    fn a_scope_covers_every_alias_of_its_scheme() {
        let store = SecretStore::new();
        store.add(secret("az", SecretType::Azure, "az://"));
        store.add(secret("web", SecretType::Http, "https://"));
        store.add(secret("host", SecretType::Http, "https://Example.org"));
        store.add(secret("s3", SecretType::S3, "s3://bucket"));
        assert_eq!(
            resolved_name(&store, "abfss://c@acct.dfs.core.windows.net").as_deref(),
            Some("az")
        );
        assert_eq!(
            resolved_name(&store, "wasbs://c@acct.blob.core.windows.net").as_deref(),
            Some("az")
        );
        assert_eq!(
            resolved_name(&store, "http://plain.org").as_deref(),
            Some("web")
        );
        assert_eq!(
            resolved_name(&store, "http://example.org").as_deref(),
            Some("host")
        );
        assert_eq!(resolved_name(&store, "s3a://bucket").as_deref(), Some("s3"));
    }

    #[test]
    fn the_generation_changes_on_add_and_remove() {
        let store = SecretStore::new();
        let start = store.generation();
        store.add(secret("a", SecretType::S3, "s3://"));
        let added = store.generation();
        assert_ne!(start, added);
        assert!(store.remove("missing").is_none());
        assert_eq!(store.generation(), added, "no change, no new generation");
        store.remove("a");
        assert_ne!(store.generation(), added);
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
