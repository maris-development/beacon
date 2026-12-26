//! The stored definition of an attached catalog.
//!
//! It holds what Beacon needs to open the catalog again. The credential in it is encrypted with the
//! master key. Without a master key it is clear text, so each start can attach the catalog.

use std::collections::BTreeMap;

use anyhow::Context as _;
use beacon_object_store::{EncryptedSecret, Secret, SecretStore};
use secrecy::ExposeSecret as _;
use serde::{Deserialize, Serialize};

use crate::catalog_type::{CatalogSource, CatalogType, Credential};

/// How to open a catalog again.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogDefinition {
    /// The type has a column of its own in the internal table.
    #[serde(skip)]
    pub catalog_type: String,
    pub url: String,
    #[serde(default, skip_serializing_if = "StoredCredential::is_none")]
    pub credential: StoredCredential,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

impl CatalogDefinition {
    /// The definition of `source`, without its credential.
    pub fn new(catalog_type: &str, source: &CatalogSource) -> Self {
        Self {
            catalog_type: catalog_type.to_string(),
            url: source.url.clone(),
            credential: StoredCredential::None,
            options: source.options.clone(),
        }
    }

    /// The definition as the JSON of its row.
    ///
    /// # Errors
    ///
    /// Returns an error when the JSON does not serialize.
    pub fn to_json(&self) -> anyhow::Result<String> {
        Ok(serde_json::to_string(self)?)
    }

    /// The definition in a row of the internal table.
    ///
    /// # Errors
    ///
    /// Returns an error for a text that is not such JSON, and for a field that this Beacon does not
    /// know. The catalog type checks the options.
    pub fn from_row(catalog_type: &str, json: &str) -> anyhow::Result<Self> {
        let mut definition: Self = serde_json::from_str(json)?;
        definition.catalog_type = catalog_type.to_string();
        Ok(definition)
    }

    /// Whether the type, the URL and the options are equal. The credential can differ.
    pub fn same_target(&self, other: &Self) -> bool {
        self.catalog_type == other.catalog_type
            && self.url == other.url
            && self.options == other.options
    }
}

/// The credential of a stored catalog.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredCredential {
    /// The attach has no credential.
    #[default]
    None,
    /// The name of a persistent secret.
    Secret(String),
    /// A [`BoundCredential`] under the master key.
    Encrypted(EncryptedSecret),
    /// The credential itself, because Beacon has no master key.
    ClearText(Credential),
}

/// The text that [`StoredCredential::Encrypted`] holds.
///
/// It has the URL and the options, so a changed row does not send the credential to another address
/// or without TLS.
#[derive(Serialize, Deserialize)]
struct BoundCredential {
    url: String,
    options: BTreeMap<String, String>,
    values: Credential,
}

impl StoredCredential {
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// The form of the credential of `source` that Beacon stores. Without `key` it is clear text.
    ///
    /// # Errors
    ///
    /// Returns an error when the encryption fails.
    pub fn new(source: &CatalogSource, key: Option<&[u8; 32]>) -> anyhow::Result<Self> {
        if source.credential.is_empty() {
            return Ok(Self::None);
        }
        let Some(key) = key else {
            return Ok(Self::ClearText(source.credential.clone()));
        };
        let text = serde_json::to_string(&BoundCredential {
            url: source.url.clone(),
            options: source.options.clone(),
            values: source.credential.clone(),
        })?;
        Ok(Self::Encrypted(EncryptedSecret::encrypt(&text, key)?))
    }

    /// The credential for `source`, which has the URL and the options of the row.
    ///
    /// # Errors
    ///
    /// Returns an error when the secret is not usable for `catalog_type`, when the master key is
    /// absent or another one, or when the credential is for another URL or for other options.
    pub fn resolve(
        &self,
        catalog_type: &dyn CatalogType,
        source: &CatalogSource,
        secrets: &SecretStore,
    ) -> anyhow::Result<Credential> {
        match self {
            Self::None => Ok(Credential::default()),
            Self::Secret(name) => Ok(find_secret(catalog_type, secrets, name)?.options.into()),
            Self::Encrypted(secret) => {
                let key = secrets.master_key().context("no master key is set")?;
                let text = secret.decrypt(key)?;
                // The error of the parser could show a part of the text.
                let Ok(bound) = serde_json::from_str::<BoundCredential>(text.expose_secret())
                else {
                    anyhow::bail!("the decrypted credential is not readable");
                };
                anyhow::ensure!(
                    bound.url == source.url && bound.options == source.options,
                    "the credential belongs to another URL or to other options than the stored ones"
                );
                Ok(bound.values)
            }
            Self::ClearText(credential) => Ok(credential.clone()),
        }
    }
}

/// The secret `name`, if `catalog_type` takes a secret of its type.
///
/// # Errors
///
/// Returns an error when there is no such secret, or when the type does not take it.
pub fn find_secret(
    catalog_type: &dyn CatalogType,
    secrets: &SecretStore,
    name: &str,
) -> anyhow::Result<Secret> {
    let secret = secrets
        .get(name)
        .with_context(|| format!("no secret named '{name}'"))?;
    anyhow::ensure!(
        catalog_type.accepts_secret(secret.secret_type),
        "the catalog type '{}' does not take the {} secret '{name}'",
        catalog_type.name(),
        secret.secret_type.as_str()
    );
    Ok(secret)
}

#[cfg(test)]
mod tests {
    use beacon_object_store::SecretType;

    use super::*;
    use crate::catalog_type::tests::Silent;

    const KEY: [u8; 32] = [7; 32];
    const TYPE: Silent = Silent("beacon", &[]);

    fn source() -> CatalogSource {
        let mut source = CatalogSource::new("beacon://h:32011");
        source.options.insert("tls".to_string(), "true".to_string());
        source
    }

    fn with_token() -> CatalogSource {
        let mut source = source();
        source
            .credential
            .insert("token".to_string(), "hidden-token".to_string());
        source
    }

    fn store(key: Option<[u8; 32]>) -> SecretStore {
        let store = SecretStore::new_with_master_key(key);
        for (name, secret_type) in [("wod", SecretType::Beacon), ("bucket", SecretType::S3)] {
            store.add(Secret {
                name: name.to_string(),
                secret_type,
                scope: secret_type.default_scope().to_string(),
                options: [("token".to_string(), "hidden-token".to_string())].into(),
                persistent: false,
            });
        }
        store
    }

    fn definition(credential: StoredCredential) -> CatalogDefinition {
        CatalogDefinition {
            credential,
            ..CatalogDefinition::new("beacon", &source())
        }
    }

    #[test]
    fn the_json_has_the_fields_of_the_design() {
        for (credential, expected) in [
            (StoredCredential::None, ""),
            (
                StoredCredential::Secret("wod".to_string()),
                r#""credential":{"secret":"wod"},"#,
            ),
            (
                StoredCredential::new(&with_token(), None).unwrap(),
                r#""credential":{"clear_text":{"token":"hidden-token"}},"#,
            ),
        ] {
            assert_eq!(
                definition(credential).to_json().unwrap(),
                format!(r#"{{"url":"beacon://h:32011",{expected}"options":{{"tls":"true"}}}}"#)
            );
        }
    }

    #[test]
    fn a_definition_reads_back() {
        let token = with_token().credential;
        for (form, expected) in [
            (StoredCredential::None, Credential::default()),
            (StoredCredential::Secret("wod".to_string()), token.clone()),
            (
                StoredCredential::new(&with_token(), Some(&KEY)).unwrap(),
                token.clone(),
            ),
            (StoredCredential::new(&with_token(), None).unwrap(), token),
        ] {
            let written = definition(form);
            let read = CatalogDefinition::from_row("beacon", &written.to_json().unwrap()).unwrap();
            assert!(read.same_target(&written));
            let resolved = read.credential.resolve(&TYPE, &source(), &store(Some(KEY)));
            assert_eq!(resolved.unwrap(), expected);
        }
    }

    #[test]
    fn a_row_with_an_unknown_field_is_an_error() {
        assert!(CatalogDefinition::from_row("beacon", r#"{"url":"h:1","later":1}"#).is_err());
        assert!(CatalogDefinition::from_row("beacon", "{").is_err());
    }

    #[test]
    fn a_credential_is_clear_text_only_without_a_key() {
        for key in [Some(&KEY), None] {
            let form = StoredCredential::new(&with_token(), key).unwrap();
            let shown = format!("{form:?}");
            assert!(!shown.contains("hidden"), "{shown}");
            let json = definition(form).to_json().unwrap();
            assert_eq!(json.contains("hidden"), key.is_none(), "{json}");
        }
        let form = StoredCredential::new(&source(), None).unwrap();
        assert!(form.is_none());
    }

    #[test]
    fn an_encrypted_credential_needs_its_key_its_url_and_its_options() {
        let form = StoredCredential::new(&with_token(), Some(&KEY)).unwrap();
        let mut other_url = source();
        other_url.url = "beacon://other:32011".to_string();
        let without_tls = CatalogSource::new("beacon://h:32011");
        for (source, key) in [
            (other_url, Some(KEY)),
            (without_tls, Some(KEY)),
            (source(), Some([8; 32])),
            (source(), None),
        ] {
            assert!(form.resolve(&TYPE, &source, &store(key)).is_err());
        }
    }

    #[test]
    fn a_secret_must_exist_and_have_the_right_type() {
        for (name, expected) in [
            ("nope", "no secret named 'nope'"),
            (
                "bucket",
                "the catalog type 'beacon' does not take the s3 secret 'bucket'",
            ),
        ] {
            let form = StoredCredential::Secret(name.to_string());
            let error = form.resolve(&TYPE, &source(), &store(None)).unwrap_err();
            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn the_target_is_the_type_the_url_and_the_options() {
        let base = definition(StoredCredential::None);
        assert!(base.same_target(&definition(StoredCredential::Secret("wod".to_string()))));
        let mut other_url = base.clone();
        other_url.url = "h:1".to_string();
        let mut other_type = base.clone();
        other_type.catalog_type = "glue".to_string();
        let mut other_options = base.clone();
        other_options.options.clear();
        for other in [other_url, other_type, other_options] {
            assert!(!base.same_target(&other));
        }
    }
}
