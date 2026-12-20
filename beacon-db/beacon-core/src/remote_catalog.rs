//! Remote Beacon catalogs: attach, detach and list.
//!
//! The embedded API and the SQL `ATTACH` and `DETACH` statements share these
//! functions, so both register the same catalog provider.

use std::sync::Arc;

/// Attach a remote Beacon as a catalog named `name` on `session_ctx`.
///
/// Shared by `Database::attach_remote` (the embedded API) and the SQL `ATTACH` statement, so both
/// register the identical [`RemoteCatalogProvider`](beacon_remote::RemoteCatalogProvider)
/// and are observed the same way by [`attached_remote_catalogs`].
pub(crate) async fn attach_remote_catalog(
    session_ctx: &datafusion::prelude::SessionContext,
    name: &str,
    url: &str,
    credential: beacon_remote::RemoteCredential,
    tls: bool,
) -> anyhow::Result<()> {
    anyhow::ensure!(!name.trim().is_empty(), "attach name must not be empty");
    let endpoint = normalize_remote_endpoint(url, tls)?;
    let connection =
        beacon_remote::RemoteConnection::with_credential(endpoint, credential);
    let catalog = beacon_remote::RemoteCatalogProvider::connect(connection).await?;
    session_ctx.register_catalog(name.to_string(), Arc::new(catalog));
    Ok(())
}

/// Detach a remote catalog by shadowing it with an empty one (DataFusion cannot deregister a
/// catalog). Returns whether a *remote* catalog was attached under that name — detaching a
/// non-remote catalog (e.g. `beacon`) is refused by returning `false`.
pub(crate) fn detach_remote_catalog(
    session_ctx: &datafusion::prelude::SessionContext,
    name: &str,
) -> anyhow::Result<bool> {
    if !is_remote_catalog(session_ctx, name) {
        return Ok(false);
    }
    session_ctx.register_catalog(
        name.to_string(),
        Arc::new(datafusion::catalog::MemoryCatalogProvider::new()),
    );
    Ok(true)
}

/// The names of the remote Beacon catalogs currently attached — derived from the session's
/// registered catalogs (those that are a `RemoteCatalogProvider`), so it is a single source of
/// truth shared by the embedded API and SQL `ATTACH`.
pub(crate) fn attached_remote_catalogs(
    session_ctx: &datafusion::prelude::SessionContext,
) -> Vec<String> {
    let mut names: Vec<String> = session_ctx
        .catalog_names()
        .into_iter()
        .filter(|name| is_remote_catalog(session_ctx, name))
        .collect();
    names.sort();
    names
}

/// Whether the catalog registered under `name` is a remote-Beacon catalog.
fn is_remote_catalog(session_ctx: &datafusion::prelude::SessionContext, name: &str) -> bool {
    session_ctx
        .catalog(name)
        .map(|catalog| {
            catalog
                .downcast_ref::<beacon_remote::RemoteCatalogProvider>()
                .is_some()
        })
        .unwrap_or(false)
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
