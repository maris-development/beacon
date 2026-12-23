//! The attach of a remote Beacon as a catalog.
//!
//! The embedded API and the SQL `ATTACH` statement share this function, so both register the same
//! catalog provider.

use std::sync::Arc;

use crate::attached_catalogs::{attach_catalog, check_catalog_name};

/// Attach a remote Beacon as a catalog named `name` on `session_ctx`.
///
/// Shared by `Database::attach_remote` (the embedded API) and the SQL `ATTACH` statement, so both
/// register the identical [`RemoteCatalogProvider`](beacon_remote::RemoteCatalogProvider).
///
/// # Errors
///
/// Returns an error when the name is not free or not valid, or when the remote does not answer.
pub async fn attach_remote_catalog(
    session_ctx: &datafusion::prelude::SessionContext,
    name: &str,
    url: &str,
    credential: beacon_remote::RemoteCredential,
    tls: bool,
) -> anyhow::Result<()> {
    // Check the name first, so a bad name fails without a connect.
    check_catalog_name(session_ctx, name)?;
    let endpoint = normalize_remote_endpoint(url, tls)?;
    let connection = beacon_remote::RemoteConnection::with_credential(endpoint, credential);
    let catalog = beacon_remote::RemoteCatalogProvider::connect(connection).await?;
    attach_catalog(session_ctx, name, Arc::new(catalog))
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
