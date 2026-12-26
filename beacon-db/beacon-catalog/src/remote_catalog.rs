//! Opens the catalog of an attach.
//!
//! `ATTACH` and the start of Beacon share this function, so both get the same catalog.

use std::sync::Arc;

use datafusion::catalog::CatalogProvider;

use crate::catalog_definition::{CatalogDefinition, REMOTE_CATALOG_TYPE};

/// Opens the catalog of `definition`. This contacts the remote and reads its list of tables.
///
/// It takes no session, so a database that closes does not wait for the remote.
///
/// # Errors
///
/// Returns an error for an unknown catalog type, and when the remote refuses or does not answer.
pub async fn open_catalog(
    definition: &CatalogDefinition,
    credential: beacon_remote_catalog::RemoteCredential,
) -> anyhow::Result<Arc<dyn CatalogProvider>> {
    anyhow::ensure!(
        definition.catalog_type == REMOTE_CATALOG_TYPE,
        "unknown catalog type '{}'; the known type is {REMOTE_CATALOG_TYPE}",
        definition.catalog_type
    );
    let endpoint = normalize_remote_endpoint(&definition.url, definition.tls())?;
    let connection = beacon_remote_catalog::RemoteConnection::with_credential(endpoint, credential);
    let catalog = beacon_remote_catalog::RemoteCatalogProvider::connect(connection).await?;
    Ok(Arc::new(catalog))
}

/// Normalize an attach URL into a tonic gRPC endpoint (`http(s)://host:port`).
///
/// Accepts the `beacon://`/`grpc://` schemes used by `CREATE EXTERNAL TABLE … STORED AS BEACON`,
/// plain `http://`/`https://`, or a bare `host:port`. `tls` (or an explicit `https://`) selects
/// `https`.
pub(crate) fn normalize_remote_endpoint(url: &str, tls: bool) -> anyhow::Result<String> {
    let url = url.trim();
    let secure = tls || url.starts_with("https://");
    let authority = url
        .strip_prefix("beacon://")
        .or_else(|| url.strip_prefix("grpc://"))
        .or_else(|| url.strip_prefix("https://"))
        .or_else(|| url.strip_prefix("http://"))
        .unwrap_or(url)
        .trim_end_matches('/');

    anyhow::ensure!(!authority.is_empty(), "attach url missing host:port");

    let scheme = if secure { "https" } else { "http" };
    Ok(format!("{scheme}://{authority}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_endpoint_maps_schemes_and_tls() {
        // beacon:// / grpc:// / bare host:port default to http unless tls is asked for
        assert_eq!(
            normalize_remote_endpoint("beacon://host:50051", false).unwrap(),
            "http://host:50051"
        );
        assert_eq!(
            normalize_remote_endpoint("grpc://host:50051", true).unwrap(),
            "https://host:50051"
        );
        assert_eq!(
            normalize_remote_endpoint("host:50051", false).unwrap(),
            "http://host:50051"
        );
        // an explicit https:// implies tls even without the flag; a trailing slash is trimmed
        assert_eq!(
            normalize_remote_endpoint("https://host:50051/", false).unwrap(),
            "https://host:50051"
        );
        assert_eq!(
            normalize_remote_endpoint("http://host:50051", false).unwrap(),
            "http://host:50051"
        );
        assert!(normalize_remote_endpoint("beacon://", false).is_err());
    }
}
