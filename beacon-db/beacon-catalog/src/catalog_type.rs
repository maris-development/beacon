//! The types of catalogs that `ATTACH` can open, such as another Beacon.
//!
//! A [`CatalogType`] reads its own URL and its own options, and opens the catalog. Beacon does the
//! rest for each type: the names, the stored rows, the encryption and the restart.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use anyhow::Context as _;
use async_trait::async_trait;
use beacon_object_store::SecretType;
use datafusion::catalog::CatalogProvider;
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};

use crate::operations::{BeaconCatalog, CatalogOperations};

/// The secret values of a catalog by name, such as `token`. `Debug` shows only the names.
#[derive(Clone, Default, PartialEq, Eq, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Credential(BTreeMap<String, String>);

impl Credential {
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }

    /// Sets the value of `name`, and returns the value that it had.
    pub fn insert(&mut self, name: String, value: String) -> Option<String> {
        self.0.insert(name, value)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<HashMap<String, String>> for Credential {
    fn from(values: HashMap<String, String>) -> Self {
        Self(BTreeMap::from_iter(values))
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

/// What a [`CatalogType`] needs to open one catalog.
///
/// Beacon stores and shows the URL and the options, so only `credential` can hold a secret value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct CatalogSource {
    pub url: String,
    pub options: BTreeMap<String, String>,
    pub credential: Credential,
}

impl CatalogSource {
    /// A source without options and without a credential.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            options: BTreeMap::new(),
            credential: Credential::default(),
        }
    }
}

/// One type of catalog. The builder of the runtime gets the types.
#[async_trait]
pub trait CatalogType: fmt::Debug + Send + Sync {
    /// The name in `WITH ('type' ...)` and in the stored row, in lower case.
    fn name(&self) -> &str;

    /// The URL schemes that select this type in an `ATTACH` without a `type`, in lower case.
    ///
    /// A scheme belongs to one type only, so a type with `https` URLs has no scheme here.
    fn schemes(&self) -> Vec<String> {
        Vec::new()
    }

    /// Reads the URL and the options of an `ATTACH`, or of a stored row.
    ///
    /// It moves each secret value to the credential. The URL and the options of the result must
    /// read back to the same result, because Beacon stores them. `type` and `secret` are options of
    /// Beacon itself, and are never here.
    ///
    /// # Errors
    ///
    /// Returns an error for a URL or an option that the type does not know. The error must not
    /// show a secret value.
    fn source(&self, url: &str, options: BTreeMap<String, String>)
        -> anyhow::Result<CatalogSource>;

    /// Whether `WITH ('secret' ...)` can name a secret of `secret_type`. Its values then become the
    /// credential of the source.
    fn accepts_secret(&self, _secret_type: SecretType) -> bool {
        false
    }

    /// Opens the catalog. It has no session, so a slow remote does not keep a closed database open.
    ///
    /// # Errors
    ///
    /// Returns an error when the catalog does not open. The error must not show a secret value.
    async fn open(&self, source: &CatalogSource) -> anyhow::Result<Arc<dyn CatalogOperations>>;
}

/// Opens the catalog of `source` for the catalog list of a session.
///
/// # Errors
///
/// Returns the error of [`CatalogType::open`].
pub async fn open_catalog(
    catalog_type: &dyn CatalogType,
    source: &CatalogSource,
) -> anyhow::Result<Arc<dyn CatalogProvider>> {
    let operations = catalog_type.open(source).await?;
    Ok(Arc::new(BeaconCatalog::new(operations)))
}

/// The catalog types of a session.
#[derive(Debug)]
pub struct CatalogTypes(Vec<Arc<dyn CatalogType>>);

impl CatalogTypes {
    /// The list with `default`, the type of a URL without a scheme.
    pub fn new(default: Arc<dyn CatalogType>) -> Self {
        Self(vec![default])
    }

    /// Adds a type.
    ///
    /// # Errors
    ///
    /// Returns an error when another type has the name or one of the schemes.
    pub fn add(&mut self, new: Arc<dyn CatalogType>) -> anyhow::Result<()> {
        let name = new.name();
        anyhow::ensure!(
            self.by_name(name).is_none(),
            "there is a catalog type '{name}' already"
        );
        for scheme in new.schemes() {
            if let Some(other) = self.by_scheme(&scheme) {
                anyhow::bail!(
                    "the catalog type '{name}' has the URL scheme '{scheme}' of the type '{}'",
                    other.name()
                );
            }
        }
        self.0.push(new);
        Ok(())
    }

    /// The type `name`, in any case.
    #[allow(clippy::manual_find)]
    pub fn by_name(&self, name: &str) -> Option<&Arc<dyn CatalogType>> {
        for known in &self.0 {
            if known.name().eq_ignore_ascii_case(name) {
                return Some(known);
            }
        }
        None
    }

    fn by_scheme(&self, scheme: &str) -> Option<&Arc<dyn CatalogType>> {
        for known in &self.0 {
            for own in known.schemes() {
                if own.eq_ignore_ascii_case(scheme) {
                    return Some(known);
                }
            }
        }
        None
    }

    /// The type of an `ATTACH`: the type `name`, or else the type with the scheme of `url`.
    ///
    /// # Errors
    ///
    /// Returns an error when no type has that name or that scheme.
    pub fn select(&self, name: Option<&str>, url: &str) -> anyhow::Result<&Arc<dyn CatalogType>> {
        if let Some(name) = name {
            return self
                .by_name(name)
                .with_context(|| format!("no catalog type '{name}'; {}", self.known()));
        }
        match scheme_of(url) {
            Some(scheme) => self.by_scheme(scheme).with_context(|| {
                format!(
                    "no catalog type has the URL scheme '{scheme}'; {}",
                    self.known()
                )
            }),
            None => self.0.first().context("there are no catalog types"),
        }
    }

    fn known(&self) -> String {
        let mut names = Vec::new();
        for known in &self.0 {
            names.push(known.name());
        }
        format!("the known types are {}", names.join(", "))
    }
}

/// The scheme of `url`. A `://` later in the URL, such as in a password, starts no scheme.
fn scheme_of(url: &str) -> Option<&str> {
    let (scheme, _) = url.trim().split_once("://")?;
    for character in scheme.chars() {
        if !character.is_ascii_alphanumeric() && !"+-.".contains(character) {
            return None;
        }
    }
    Some(scheme)
}

/// The catalog types of `session`.
///
/// # Errors
///
/// Returns an error when the session has no [`CatalogTypes`] extension.
pub fn catalog_types(session: &SessionContext) -> anyhow::Result<Arc<CatalogTypes>> {
    session
        .state()
        .config()
        .get_extension::<CatalogTypes>()
        .context("the catalog types are not registered on the session")
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A type that never opens a catalog, so a connect takes its full time limit.
    #[derive(Debug)]
    pub(crate) struct Silent(pub(crate) &'static str, pub(crate) &'static [&'static str]);

    #[async_trait]
    impl CatalogType for Silent {
        fn name(&self) -> &str {
            self.0
        }

        fn schemes(&self) -> Vec<String> {
            let mut schemes = Vec::new();
            for scheme in self.1 {
                schemes.push(scheme.to_string());
            }
            schemes
        }

        fn source(
            &self,
            url: &str,
            options: BTreeMap<String, String>,
        ) -> anyhow::Result<CatalogSource> {
            let mut source = CatalogSource::new(url);
            source.options = options;
            Ok(source)
        }

        fn accepts_secret(&self, secret_type: SecretType) -> bool {
            secret_type == SecretType::Beacon
        }

        async fn open(&self, _: &CatalogSource) -> anyhow::Result<Arc<dyn CatalogOperations>> {
            std::future::pending().await
        }
    }

    fn types() -> CatalogTypes {
        let mut types = CatalogTypes::new(Arc::new(Silent("beacon", &["beacon", "https"])));
        types.add(Arc::new(Silent("glue", &["glue"]))).unwrap();
        types.add(Arc::new(Silent("rest", &[]))).unwrap();
        types
    }

    #[test]
    fn a_name_or_a_scheme_selects_a_type() {
        let types = types();
        for (name, url, expected) in [
            (None, "glue://a", "glue"),
            (None, " GLUE://a", "glue"),
            (None, "https://h", "beacon"),
            (None, "h:1", "beacon"),
            (None, "user:pass://word@h:1", "beacon"),
            (Some("Rest"), "https://h", "rest"),
            (Some("beacon"), "glue://a", "beacon"),
        ] {
            let found = types.select(name, url).unwrap();
            assert_eq!(found.name(), expected, "{url}");
        }
    }

    #[test]
    fn an_unknown_type_or_scheme_names_the_known_types() {
        let types = types();
        for (name, url) in [(Some("hive"), "https://h"), (None, "hive://h")] {
            let error = types.select(name, url).unwrap_err().to_string();
            assert!(
                error.contains("the known types are beacon, glue, rest"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_name_and_a_scheme_belong_to_one_type() {
        let mut types = types();
        assert!(types.add(Arc::new(Silent("GLUE", &[]))).is_err());
        assert!(types.add(Arc::new(Silent("other", &["https"]))).is_err());
        assert!(types.by_name("other").is_none());
    }

    #[test]
    fn a_credential_shows_only_its_names() {
        let mut source = CatalogSource::new("h:1");
        source
            .credential
            .insert("token".to_string(), "hidden".to_string());
        let shown = format!("{source:?}");
        assert!(
            shown.contains("token") && !shown.contains("hidden"),
            "{shown}"
        );
    }
}
