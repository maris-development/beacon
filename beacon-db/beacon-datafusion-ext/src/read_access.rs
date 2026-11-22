//! The gate that keeps a caller who is not a super-user from a `read_*` call by URL scheme.
//!
//! The engine runs the planning of one query inside [`scope_url_schemes`]. Each `read_*` function
//! calls [`check_read_path`] before it looks up a store, so a refused path sends no request.
//! The value is task-local: it never leaks into other queries on the shared session.

use std::future::Future;

use datafusion::error::DataFusionError;

use crate::listing_url_resolver::{scheme_of, strip_windows_verbatim_prefix};

/// The error text for a `read_*` path with a URL scheme that the caller cannot use.
pub const URL_SCHEME_REFUSED: &str = "permission denied: only a super-user can read by URL scheme; use a path relative to the datasets store";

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

/// Refuses a `read_*` path with a URL scheme when the current scope does not permit schemes.
///
/// `datasets://` (in each case) and a path with no scheme always pass.
///
/// # Errors
///
/// Returns [`URL_SCHEME_REFUSED`] when the path has a scheme other than `datasets` and
/// [`url_schemes_allowed`] is `false`.
pub fn check_read_path(path: &str) -> datafusion::error::Result<()> {
    if url_schemes_allowed() {
        return Ok(());
    }
    // The resolver removes a Windows verbatim prefix before it reads the scheme.
    match scheme_of(&strip_windows_verbatim_prefix(path)) {
        Some(scheme) if !scheme.eq_ignore_ascii_case("datasets") => {
            Err(DataFusionError::Plan(URL_SCHEME_REFUSED.to_string()))
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refused(path: &str) -> bool {
        match check_read_path(path) {
            Err(e) => {
                assert!(e.to_string().contains(URL_SCHEME_REFUSED), "{path}: {e}");
                true
            }
            Ok(()) => false,
        }
    }

    #[test]
    fn no_scope_allows_schemes() {
        assert!(check_read_path("s3://b/x").is_ok());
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
            ] {
                assert!(!refused(path), "{path} must pass");
            }
        })
        .await;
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
            assert!(check_read_path("s3://b/x").is_ok());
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
