//! The catalog type `beacon`: `ATTACH` of another Beacon through Flight SQL.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::Context as _;
use async_trait::async_trait;
use beacon_catalog::catalog_type::{CatalogSource, CatalogType};
use beacon_catalog::operations::CatalogOperations;
use beacon_object_store::SecretType;

use crate::{RemoteCatalogProvider, RemoteConnection, RemoteCredential};

const SCHEMES: [&str; 4] = ["beacon", "grpc", "https", "http"];

/// The type of a remote Beacon. Its options are `tls`, `token`, `username` and `password`.
#[derive(Debug, Clone, Copy, Default)]
pub struct RemoteCatalogType;

impl RemoteCatalogType {
    /// The name in `WITH ('type' ...)`.
    pub const NAME: &'static str = "beacon";
}

#[async_trait]
impl CatalogType for RemoteCatalogType {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn schemes(&self) -> Vec<String> {
        let mut schemes = Vec::new();
        for scheme in SCHEMES {
            schemes.push(scheme.to_string());
        }
        schemes
    }

    fn source(
        &self,
        url: &str,
        options: BTreeMap<String, String>,
    ) -> anyhow::Result<CatalogSource> {
        let (address, in_url) = split_attach_url(url)?;
        let mut source = CatalogSource::new(address);
        for (name, value) in options {
            match name.as_str() {
                "token" | "username" | "password" => {
                    source.credential.insert(name, value);
                }
                "tls" if value.eq_ignore_ascii_case("true") => {
                    source.options.insert(name, "true".to_string());
                }
                "tls" if value.eq_ignore_ascii_case("false") => {}
                "tls" => anyhow::bail!("the option 'tls' takes 'true' or 'false'"),
                _ => anyhow::bail!("the catalog type 'beacon' has no option '{name}'"),
            }
        }
        if in_url != RemoteCredential::Anonymous {
            anyhow::ensure!(
                source.credential.is_empty(),
                "the ATTACH has credentials in its URL and in its options; use one of them"
            );
            for (name, value) in in_url.into_options() {
                source.credential.insert(name, value);
            }
        }
        credential_of(&source)?;
        Ok(source)
    }

    fn accepts_secret(&self, secret_type: SecretType) -> bool {
        secret_type == SecretType::Beacon
    }

    /// Contacts the remote and reads its list of tables.
    async fn open(&self, source: &CatalogSource) -> anyhow::Result<Arc<dyn CatalogOperations>> {
        let endpoint = endpoint_of(&source.url, source.options.contains_key("tls"));
        let connection = RemoteConnection::with_credential(endpoint, credential_of(source)?);
        Ok(Arc::new(RemoteCatalogProvider::connect(connection).await?))
    }
}

fn credential_of(source: &CatalogSource) -> anyhow::Result<RemoteCredential> {
    let credential = &source.credential;
    RemoteCredential::from_parts(
        credential.get("token").map(str::to_string),
        credential.get("username").map(str::to_string),
        credential.get("password").map(str::to_string),
    )
}

/// The scheme of `url` with its `://`, in lower case, and the rest of the URL.
fn split_scheme(url: &str) -> (String, &str) {
    for scheme in SCHEMES {
        let prefix = format!("{scheme}://");
        if let Some(start) = url.get(..prefix.len())
            && start.eq_ignore_ascii_case(&prefix)
        {
            return (prefix, &url[start.len()..]);
        }
    }
    (String::new(), url)
}

/// The gRPC endpoint of an attach URL. `tls` or `https://` selects `https`.
fn endpoint_of(url: &str, tls: bool) -> String {
    let (scheme, address) = split_scheme(url);
    let scheme = if tls || scheme == "https://" {
        "https"
    } else {
        "http"
    };
    format!("{scheme}://{}", address.trim_end_matches('/'))
}

/// Splits the URL of an `ATTACH` into an address and its credential.
///
/// The address has the scheme, the host, the port and the path. Beacon stores and shows it, so the
/// credential does not stay in it. Flight SQL has no query part, so `?` and `#` parts go.
///
/// # Errors
///
/// Returns an error for a URL without a host or with another scheme, for a username or a password
/// without the other one, and for an `@` after the host. The error does not show the URL.
fn split_attach_url(url: &str) -> anyhow::Result<(String, RemoteCredential)> {
    let (scheme, rest) = split_scheme(url.trim());
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, after) = rest.split_at(end);
    // An unencoded password can hold a `/`, and a part of it is then the host.
    anyhow::ensure!(
        !after.contains('@'),
        "the ATTACH URL has an '@' after its host; write the special characters of the username \
         and the password as % codes, for example '%2F' for '/'"
    );
    anyhow::ensure!(
        !scheme.is_empty() || !after.starts_with("//"),
        "the scheme of the ATTACH URL is not one of {}",
        SCHEMES.join(", ")
    );
    let path = &after[..after.find(['?', '#']).unwrap_or(after.len())];
    if path.len() < after.len() {
        tracing::warn!("ATTACH does not use the part of its URL after '?' or '#'");
    }

    let (login, host) = authority.rsplit_once('@').unwrap_or(("", authority));
    anyhow::ensure!(!host.is_empty(), "the ATTACH URL has no host");
    let (username, password) = match login.split_once(':') {
        Some((username, password)) => (username, Some(decode(password)?)),
        None => (login, None),
    };
    let username = match username {
        "" => None,
        username => Some(decode(username)?),
    };
    let credential = RemoteCredential::from_parts(None, username, password)
        .context("the ATTACH URL has an incomplete credential")?;
    Ok((format!("{scheme}{host}{path}"), credential))
}

/// The text of a URL part with `%` codes.
fn decode(part: &str) -> anyhow::Result<String> {
    let text = percent_encoding::percent_decode_str(part)
        .decode_utf8()
        .context("a % code in the ATTACH URL is not UTF-8")?;
    Ok(text.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn source(url: &str, options: &[(&str, &str)]) -> anyhow::Result<CatalogSource> {
        let mut map = BTreeMap::new();
        for (name, value) in options {
            map.insert(name.to_string(), value.to_string());
        }
        RemoteCatalogType.source(url, map)
    }

    #[test]
    fn a_source_reads_back_to_the_same_source() {
        for options in [&[][..], &[("tls", "TRUE")], &[("tls", "false")]] {
            let first = source(" BEACON://h:1/gate?x=1", options).unwrap();
            let again = RemoteCatalogType
                .source(&first.url, first.options.clone())
                .unwrap();
            assert_eq!(first, again);
            assert_eq!(first.url, "beacon://h:1/gate");
        }
    }

    #[test]
    fn a_credential_leaves_the_url_and_the_options() {
        let password = RemoteCredential::Basic {
            username: "a".to_string(),
            password: "hidden".to_string(),
        };
        let token = RemoteCredential::Bearer("hidden".to_string());
        for (url, options, expected) in [
            ("h:1", &[][..], RemoteCredential::Anonymous),
            ("a:hidden@h:1", &[], password.clone()),
            (
                "h:1",
                &[("username", "a"), ("password", "hidden")],
                password,
            ),
            ("h:1", &[("token", "hidden")], token),
        ] {
            let source = source(url, options).unwrap();
            assert_eq!(source.url, "h:1");
            assert!(source.options.is_empty());
            assert_eq!(credential_of(&source).unwrap(), expected);
        }
    }

    #[test]
    fn an_option_that_is_not_clear_is_an_error() {
        for (url, options) in [
            ("h:1", &[("usernme", "hidden")][..]),
            ("h:1", &[("tls", "hidden")]),
            ("h:1", &[("username", "a")]),
            ("h:1", &[("password", "hidden")]),
            ("h:1", &[("token", "hidden"), ("password", "hidden")]),
            ("a:b@h:1", &[("token", "hidden")]),
        ] {
            let error = format!("{:#}", source(url, options).unwrap_err());
            assert!(!error.contains("hidden"), "{error}");
        }
    }

    #[test]
    fn an_endpoint_has_the_scheme_of_its_tls() {
        for (url, tls, expected) in [
            ("beacon://host:50051", false, "http://host:50051"),
            ("grpc://host:50051", true, "https://host:50051"),
            ("host:50051", false, "http://host:50051"),
            ("https://host:50051/", false, "https://host:50051"),
            ("http://host:50051", false, "http://host:50051"),
            ("http://host:50051/gate/", true, "https://host:50051/gate"),
        ] {
            assert_eq!(endpoint_of(url, tls), expected);
        }
    }

    #[test]
    fn an_attach_url_splits_into_an_address_and_a_credential() {
        for (url, address) in [
            ("beacon://h:32011", "beacon://h:32011"),
            (" https://h:1/ ", "https://h:1/"),
            ("http://h", "http://h"),
            ("HTTP://h", "http://h"),
            ("h:32011", "h:32011"),
            ("beacon://[::1]:32011", "beacon://[::1]:32011"),
            ("grpc://h:1/gate/beacon", "grpc://h:1/gate/beacon"),
            ("h:1/gate?key=hidden", "h:1/gate"),
            ("h:1?key=hidden", "h:1"),
            ("h:1#hidden", "h:1"),
        ] {
            let split = split_attach_url(url).unwrap();
            assert_eq!(split, (address.to_string(), RemoteCredential::Anonymous));
        }
        for (url, address, username, password) in [
            ("beacon://a:b@h:1", "beacon://h:1", "a", "b"),
            ("a:b@h:1/gate", "h:1/gate", "a", "b"),
            ("beacon://a:@h:1", "beacon://h:1", "a", ""),
            ("beacon://a:b:c@h:1", "beacon://h:1", "a", "b:c"),
            ("beacon://a:b@c@h:1", "beacon://h:1", "a", "b@c"),
            ("a%40x:%2F%3a%25+@[::1]:1", "[::1]:1", "a@x", "/:%+"),
        ] {
            let credential = RemoteCredential::Basic {
                username: username.to_string(),
                password: password.to_string(),
            };
            let split = split_attach_url(url).unwrap();
            assert_eq!(split, (address.to_string(), credential), "{url}");
        }
    }

    #[test]
    fn an_attach_url_that_is_not_clear_is_an_error() {
        for url in [
            "beacon://",
            "",
            "beacon://a:hidden@",
            "beacon:///hidden",
            "beacon://hidden@h:1",
            "beacon://:hidden@h:1",
            "beacon://a:hid/den@h:1",
            "beacon://a:hid@den?hidden@h:1",
            "beacon://a:hidden%FF@h:1",
            "glue://hidden",
        ] {
            let error = format!("{:#}", split_attach_url(url).unwrap_err());
            assert!(!error.contains("hid"), "{error}");
        }
    }
}
