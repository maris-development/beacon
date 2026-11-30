//! The gate that keeps a caller who is not a super-user from a `read_*` call by URL scheme.
//!
//! The engine runs the planning of one query inside [`scope_url_schemes`]. Each `read_*` function
//! calls [`check_read_location`] before it looks up a store, so a refused path sends no request.
//! The value is task-local: it never leaks into other queries on the shared session.

use std::future::Future;

use datafusion::catalog::Session;
use datafusion::error::DataFusionError;
use datafusion::execution::object_store::ObjectStoreUrl;

use crate::listing_factory::ListingFactory;
use crate::listing_url_resolver::strip_windows_verbatim_prefix;

/// The error text for a `read_*` path with a URL scheme that the caller cannot use.
pub const URL_SCHEME_REFUSED: &str = "permission denied: only a super-user can read by URL scheme; use a path relative to the datasets store";

/// The refusal of a `read_*` path outside the datasets store. Its text is [`URL_SCHEME_REFUSED`].
///
/// The gate returns it as [`DataFusionError::External`], so a caller finds it in the error chain
/// with [`is_url_scheme_refused`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UrlSchemeRefused;

impl std::fmt::Display for UrlSchemeRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(URL_SCHEME_REFUSED)
    }
}

impl std::error::Error for UrlSchemeRefused {}

impl From<UrlSchemeRefused> for DataFusionError {
    fn from(refused: UrlSchemeRefused) -> Self {
        DataFusionError::External(Box::new(refused))
    }
}

/// Whether `error` or one of its sources is [`UrlSchemeRefused`].
pub fn is_url_scheme_refused(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |e| e.source()).any(|e| e.is::<UrlSchemeRefused>())
}

tokio::task_local! {
    static URL_SCHEMES_ALLOWED: bool;
}

/// Runs `fut` with the URL scheme permission `allowed`.
///
/// The value is visible to `fut` and to code that it runs on the same task, also inside
/// `block_in_place`. Work that `fut` spawns on another task does not see it.
pub async fn scope_url_schemes<F: Future>(allowed: bool, fut: F) -> F::Output {
    URL_SCHEMES_ALLOWED.scope(allowed, fut).await
}

/// Whether a `read_*` path can have a URL scheme.
///
/// Returns `true` outside a [`scope_url_schemes`] scope: startup, view loads, the crawler and
/// embedded callers.
pub fn url_schemes_allowed() -> bool {
    URL_SCHEMES_ALLOWED
        .try_with(|allowed| *allowed)
        .unwrap_or(true)
}

/// Refuses a `read_*` location outside the datasets store when the current scope does not
/// permit URL schemes.
///
/// The rule is [`beacon_object_store::resolve_location`] against `datasets_url`. With a datasets
/// store, a location in it always passes, also with `datasets://`. With no datasets store, a path
/// with no scheme is a local path and passes, but `datasets://x` resolves to its own store and
/// is refused.
///
/// # Errors
///
/// Returns [`UrlSchemeRefused`] when the location resolves to another store, or has a scheme
/// that does not resolve, and [`url_schemes_allowed`] is `false`.
pub fn check_read_location(
    datasets_url: Option<&ObjectStoreUrl>,
    location: &str,
) -> datafusion::error::Result<()> {
    if url_schemes_allowed() {
        return Ok(());
    }
    // The resolver removes a Windows verbatim prefix before it reads the scheme.
    let location = strip_windows_verbatim_prefix(location);
    match beacon_object_store::resolve_location(datasets_url, &location) {
        Ok(resolved) => match resolved.store_url {
            Some(store) if Some(&store) != datasets_url => Err(UrlSchemeRefused.into()),
            _ => Ok(()),
        },
        // Only a scheme gives a store URL that can fail to parse.
        Err(_) => Err(UrlSchemeRefused.into()),
    }
}

/// [`check_read_location`] against the datasets store of the [`ListingFactory`] of `session`.
///
/// A session with no listing factory has no datasets store.
pub fn check_session_read_location(
    session: &dyn Session,
    location: &str,
) -> datafusion::error::Result<()> {
    let factory = session.config().get_extension::<ListingFactory>();
    check_read_location(
        factory
            .as_deref()
            .and_then(ListingFactory::default_store_url),
        location,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn datasets() -> ObjectStoreUrl {
        ObjectStoreUrl::parse("datasets://").unwrap()
    }

    fn refused_in(datasets_url: Option<&ObjectStoreUrl>, path: &str) -> bool {
        match check_read_location(datasets_url, path) {
            Err(e) => {
                assert!(e.to_string().contains(URL_SCHEME_REFUSED), "{path}: {e}");
                assert!(is_url_scheme_refused(&e), "{path}: {e}");
                true
            }
            Ok(()) => false,
        }
    }

    fn refused(path: &str) -> bool {
        refused_in(Some(&datasets()), path)
    }

    #[test]
    fn no_scope_allows_schemes() {
        assert!(check_read_location(Some(&datasets()), "s3://b/x").is_ok());
    }

    #[tokio::test]
    async fn a_refused_scope_blocks_every_scheme() {
        scope_url_schemes(false, async {
            for path in [
                "s3://b/x",
                "S3://b/x",
                "https://h/x",
                "file:///x",
                "gs://b/x",
                "az://c/x",
            ] {
                assert!(refused(path), "{path} must be refused");
            }
            for path in [
                "obs/x",
                "/obs/x",
                "datasets://obs/x",
                "DATASETS:///obs/x",
                "C:/x",
                "C://x",
                "/s3://b/x",
                "C:/s3://b/x",
                "datasets://s3://b/x",
            ] {
                assert!(!refused(path), "{path} must pass");
            }
        })
        .await;
    }

    #[tokio::test]
    async fn without_a_datasets_store_only_local_paths_pass() {
        scope_url_schemes(false, async {
            for path in ["s3://b/x", "file:///x", "datasets://obs/x"] {
                assert!(refused_in(None, path), "{path} must be refused");
            }
            for path in ["obs/x", "/obs/x", "C:/x"] {
                assert!(!refused_in(None, path), "{path} must pass");
            }
        })
        .await;
    }

    #[tokio::test]
    async fn a_scheme_that_does_not_resolve_is_refused() {
        scope_url_schemes(false, async {
            assert!(refused("s3://b c/x"));
        })
        .await;
    }

    #[test]
    fn the_refusal_is_found_through_wrapping_errors() {
        let refused: DataFusionError = UrlSchemeRefused.into();
        let wrapped = DataFusionError::Context("planning".to_string(), Box::new(refused));
        let shared = DataFusionError::Shared(std::sync::Arc::new(wrapped));
        assert!(is_url_scheme_refused(&shared));
        let error = anyhow::Error::new(shared).context("query");
        assert!(error.chain().any(|e| is_url_scheme_refused(e)));
        assert!(!is_url_scheme_refused(&DataFusionError::Plan(
            URL_SCHEME_REFUSED.to_string()
        )));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn a_verbatim_prefix_does_not_hide_a_scheme() {
        scope_url_schemes(false, async {
            assert!(refused(r"\\?\s3://b/x"));
        })
        .await;
    }

    #[tokio::test]
    async fn an_allowed_scope_permits_schemes() {
        scope_url_schemes(true, async {
            assert!(check_read_location(Some(&datasets()), "s3://b/x").is_ok());
        })
        .await;
    }

    #[tokio::test]
    async fn scopes_do_not_leak_between_tasks() {
        let read_twice = || async {
            let first = url_schemes_allowed();
            tokio::task::yield_now().await;
            (first, url_schemes_allowed())
        };
        let (allowed, refused) = tokio::join!(
            scope_url_schemes(true, read_twice()),
            scope_url_schemes(false, read_twice()),
        );
        assert_eq!(allowed, (true, true));
        assert_eq!(refused, (false, false));
    }
}
