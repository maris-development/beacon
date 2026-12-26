//! The stored definition of an attached catalog.
//!
//! It holds what Beacon needs to open the catalog again. A password or a token in it is encrypted
//! with the master key. Without a master key it is clear text, so each start can attach the catalog.

use std::collections::BTreeMap;
use std::fmt;

use anyhow::Context as _;
use beacon_datafusion_ext::secrets::SecretStore;
use beacon_remote::RemoteCredential;
use beacon_sql_databases::EncryptedSecret;
use secrecy::ExposeSecret as _;
use serde::{Deserialize, Serialize};

/// The only catalog type: another Beacon, through Flight SQL.
pub const REMOTE_CATALOG_TYPE: &str = "beacon";

const URL_SCHEMES: [&str; 4] = ["beacon://", "grpc://", "https://", "http://"];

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
    /// The definition of a remote Beacon. `tls` is an option only when it is on.
    pub fn remote(url: &str, credential: StoredCredential, tls: bool) -> Self {
        let mut options = BTreeMap::new();
        if tls {
            options.insert("tls".to_string(), "true".to_string());
        }
        Self {
            catalog_type: REMOTE_CATALOG_TYPE.to_string(),
            url: url.trim().to_string(),
            credential,
            options,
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
    /// Returns an error for a text that is not such JSON, and for a field or an option that this
    /// Beacon does not know.
    pub fn from_row(catalog_type: &str, json: &str) -> anyhow::Result<Self> {
        let mut definition: Self = serde_json::from_str(json)?;
        definition.catalog_type = catalog_type.to_string();
        if catalog_type == REMOTE_CATALOG_TYPE {
            // An ignored option can change which tables the catalog shows.
            for (key, value) in &definition.options {
                anyhow::ensure!(
                    key == "tls" && value == "true",
                    "unknown catalog option '{key}' with the value '{value}'"
                );
            }
        }
        Ok(definition)
    }

    /// Whether the type, the URL and the options are equal. The credential can differ.
    pub fn same_target(&self, other: &Self) -> bool {
        self.catalog_type == other.catalog_type
            && self.url == other.url
            && self.options == other.options
    }

    /// Whether the option `tls` is on.
    pub fn tls(&self) -> bool {
        self.options.get("tls").is_some_and(|value| value == "true")
    }
}

/// The credential of a stored catalog.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoredCredential {
    /// The attach is anonymous.
    #[default]
    None,
    /// The name of a `TYPE BEACON` secret.
    Secret(String),
    /// An [`InlineCredential`] under the master key.
    Encrypted(EncryptedSecret),
    /// The credential itself, because Beacon has no master key.
    ClearText(InlineCredential),
}

/// A token, or a username and a password, with their address.
#[derive(Clone, Serialize, Deserialize)]
pub struct InlineCredential {
    /// The address for this credential, so a changed row does not send it to another address.
    url: String,
    /// So a changed row does not send it without encryption.
    tls: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    username: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    password: Option<String>,
}

/// Shows no part of the credential.
impl fmt::Debug for InlineCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InlineCredential")
            .field("url", &self.url)
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}

impl InlineCredential {
    /// The credential, if it belongs to `url` and `tls`.
    fn open(self, url: &str, tls: bool) -> anyhow::Result<RemoteCredential> {
        anyhow::ensure!(
            self.url == url && self.tls == tls,
            "the credential belongs to another URL or another 'tls' than the stored one"
        );
        RemoteCredential::from_parts(self.token, self.username, self.password)
    }
}

impl StoredCredential {
    pub fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    /// The form of `credential` that Beacon stores for `url` and `tls`. Without `key` it is clear text.
    ///
    /// # Errors
    ///
    /// Returns an error when the encryption fails.
    pub fn from_inline(
        credential: &RemoteCredential,
        url: &str,
        tls: bool,
        key: Option<&[u8; 32]>,
    ) -> anyhow::Result<Self> {
        let mut inline = InlineCredential {
            url: url.trim().to_string(),
            tls,
            token: None,
            username: None,
            password: None,
        };
        match credential {
            RemoteCredential::Anonymous => return Ok(Self::None),
            RemoteCredential::Bearer(token) => inline.token = Some(token.clone()),
            RemoteCredential::Basic { username, password } => {
                inline.username = Some(username.clone());
                inline.password = Some(password.clone());
            }
        }
        let Some(key) = key else {
            return Ok(Self::ClearText(inline));
        };
        let text = serde_json::to_string(&inline)?;
        Ok(Self::Encrypted(EncryptedSecret::encrypt(&text, key)?))
    }

    /// The credential for `url` and `tls`.
    ///
    /// # Errors
    ///
    /// Returns an error when the secret does not exist or has another type, when the master key is
    /// another one, or when the credential is for another URL or another value of `tls`.
    pub fn resolve(
        &self,
        secrets: &SecretStore,
        url: &str,
        tls: bool,
    ) -> anyhow::Result<RemoteCredential> {
        match self {
            Self::None => Ok(RemoteCredential::Anonymous),
            Self::Secret(name) => {
                let secret = secrets
                    .get(name)
                    .with_context(|| format!("no secret named '{name}'"))?;
                RemoteCredential::from_secret(&secret)
            }
            Self::Encrypted(secret) => {
                let key = secrets.master_key().context("no master key is set")?;
                let text = secret.decrypt(key)?;
                // The error of the parser could show a part of the text.
                let Ok(inline) = serde_json::from_str::<InlineCredential>(text.expose_secret())
                else {
                    anyhow::bail!("the decrypted credential is not readable");
                };
                inline.open(url, tls)
            }
            Self::ClearText(inline) => inline.clone().open(url, tls),
        }
    }
}

/// Checks that `url` has a scheme, a host and a port only. The scheme and the port are optional.
///
/// Beacon stores the URL as clear text, so it cannot hold a password.
///
/// # Errors
///
/// Returns an error for each other part. The error does not show the URL.
pub fn check_attach_url(url: &str) -> anyhow::Result<()> {
    let url = url.trim();
    let mut host = url;
    for scheme in URL_SCHEMES {
        if let Some(rest) = url.strip_prefix(scheme) {
            host = rest;
            break;
        }
    }
    let host = host.strip_suffix('/').unwrap_or(host);
    anyhow::ensure!(
        !host.is_empty() && !host.contains(['@', '/', '?', '#', '\\']),
        "an ATTACH URL has a scheme, a host and a port only; use a secret or the options of \
         ATTACH for the credentials"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use beacon_datafusion_ext::secrets::{Secret, SecretType};

    use super::*;

    const URL: &str = "beacon://h:32011";
    const KEY: [u8; 32] = [7; 32];

    fn password() -> RemoteCredential {
        RemoteCredential::Basic {
            username: "analyst".to_string(),
            password: "hidden-password".to_string(),
        }
    }

    fn token() -> RemoteCredential {
        RemoteCredential::Bearer("hidden-token".to_string())
    }

    fn store(key: Option<[u8; 32]>) -> SecretStore {
        let store = SecretStore::new_with_master_key(key);
        store.add(Secret {
            name: "wod".to_string(),
            secret_type: SecretType::Beacon,
            scope: "beacon://".to_string(),
            options: [("token".to_string(), "hidden-token".to_string())].into(),
            persistent: false,
        });
        store
    }

    fn json_of(credential: StoredCredential, tls: bool) -> String {
        CatalogDefinition::remote(URL, credential, tls)
            .to_json()
            .unwrap()
    }

    #[test]
    fn the_json_has_the_fields_of_the_design() {
        assert_eq!(
            json_of(StoredCredential::Secret("wod".to_string()), true),
            r#"{"url":"beacon://h:32011","credential":{"secret":"wod"},"options":{"tls":"true"}}"#
        );
        assert_eq!(
            json_of(StoredCredential::None, false),
            r#"{"url":"beacon://h:32011","options":{}}"#
        );
        assert_eq!(
            json_of(
                StoredCredential::from_inline(&token(), URL, false, None).unwrap(),
                false
            ),
            r#"{"url":"beacon://h:32011","credential":{"clear_text":{"url":"beacon://h:32011","tls":false,"token":"hidden-token"}},"options":{}}"#
        );
    }

    #[test]
    fn a_definition_reads_back() {
        let forms = [
            (StoredCredential::None, Some(RemoteCredential::Anonymous)),
            (StoredCredential::Secret("wod".to_string()), Some(token())),
            (
                StoredCredential::from_inline(&password(), URL, true, Some(&KEY)).unwrap(),
                Some(password()),
            ),
            (
                StoredCredential::from_inline(&token(), URL, true, Some(&KEY)).unwrap(),
                Some(token()),
            ),
            (
                StoredCredential::from_inline(&password(), URL, true, None).unwrap(),
                Some(password()),
            ),
            (
                StoredCredential::from_inline(&token(), URL, true, None).unwrap(),
                Some(token()),
            ),
        ];
        for (form, expected) in forms {
            let written = CatalogDefinition::remote(URL, form, true);
            let read = CatalogDefinition::from_row("beacon", &written.to_json().unwrap()).unwrap();
            assert!(read.same_target(&written));
            assert!(read.tls());
            let resolved = read.credential.resolve(&store(Some(KEY)), URL, true).ok();
            assert_eq!(resolved, expected);
        }
    }

    #[test]
    fn a_row_with_an_unknown_field_or_option_is_an_error() {
        assert!(CatalogDefinition::from_row("beacon", r#"{"url":"h:1","later":1}"#).is_err());
        assert!(CatalogDefinition::from_row("beacon", "{").is_err());
        for options in [r#"{"catalog":"archive"}"#, r#"{"tls":"no"}"#] {
            let row = format!(r#"{{"url":"h:1","options":{options}}}"#);
            assert!(
                CatalogDefinition::from_row("beacon", &row).is_err(),
                "{row}"
            );
        }
    }

    #[test]
    fn an_inline_credential_is_clear_text_only_without_a_key() {
        for credential in [password(), token()] {
            for key in [Some(&KEY), None] {
                let form = StoredCredential::from_inline(&credential, URL, true, key).unwrap();
                let shown = format!("{form:?}");
                let json = json_of(form, false);
                assert_eq!(json.contains("hidden"), key.is_none(), "{json}");
                assert!(
                    !shown.contains("hidden") && !shown.contains("analyst"),
                    "{shown}"
                );
            }
        }
    }

    #[test]
    fn a_clear_text_credential_needs_its_url_and_its_tls() {
        let form = StoredCredential::from_inline(&password(), URL, true, None).unwrap();
        assert!(form
            .resolve(&store(None), "beacon://other:32011", true)
            .is_err());
        assert!(form.resolve(&store(None), URL, false).is_err());
    }

    #[test]
    fn an_encrypted_credential_needs_its_key_its_url_and_its_tls() {
        let form = StoredCredential::from_inline(&password(), URL, true, Some(&KEY)).unwrap();
        assert!(form
            .resolve(&store(Some(KEY)), "beacon://other:32011", true)
            .is_err());
        assert!(form.resolve(&store(Some([8; 32])), URL, true).is_err());
        assert!(form.resolve(&store(None), URL, true).is_err());
        assert!(form.resolve(&store(Some(KEY)), URL, false).is_err());
    }

    #[test]
    fn a_missing_secret_is_an_error_with_its_name() {
        let form = StoredCredential::Secret("nope".to_string());
        let error = form
            .resolve(&store(None), URL, true)
            .unwrap_err()
            .to_string();
        assert_eq!(error, "no secret named 'nope'");
    }

    #[test]
    fn the_target_is_the_type_the_url_and_the_options() {
        let base = CatalogDefinition::remote(URL, StoredCredential::None, false);
        let secret = StoredCredential::Secret("wod".to_string());
        assert!(base.same_target(&CatalogDefinition::remote(URL, secret, false)));
        assert!(!base.same_target(&CatalogDefinition::remote(
            URL,
            StoredCredential::None,
            true
        )));
        assert!(!base.same_target(&CatalogDefinition::remote(
            "h:1",
            StoredCredential::None,
            false
        )));
        let mut other_type = base.clone();
        other_type.catalog_type = "glue".to_string();
        assert!(!base.same_target(&other_type));
    }

    #[test]
    fn an_attach_url_is_a_scheme_a_host_and_a_port() {
        for url in [
            "beacon://h:32011",
            "grpc://h:1",
            "https://h:1/",
            "http://h",
            "h:32011",
            "beacon://[::1]:32011",
        ] {
            assert!(check_attach_url(url).is_ok(), "{url}");
        }
        for url in [
            "beacon://user:hidden@h:1",
            "user:hidden@h:1",
            "h:1?token=hidden",
            "h:1/hidden",
            "h:1#hidden",
            "ftp://hidden:1",
            "beacon://",
            "",
        ] {
            let error = check_attach_url(url).unwrap_err().to_string();
            assert!(!error.contains("hidden"), "{error}");
        }
    }
}
