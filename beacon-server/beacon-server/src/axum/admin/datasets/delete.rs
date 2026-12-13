//! Delete of one file, or of each file that matches a glob pattern.

use std::sync::Arc;

use ::axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use beacon_datafusion_ext::listing_url_resolver::split_path_and_glob;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStore, ObjectStoreExt};

use super::{bad_request, file_error, parse_path, store_error, FileError, HttpError};
use crate::server::Server;

/// Query parameters for a delete: the dataset key or a glob pattern.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct DeleteParams {
    /// Dataset key or glob pattern, relative to the datasets root.
    path: String,
}

/// One file that a glob delete did not remove.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct DeleteFailure {
    /// The object key of the file.
    path: String,
    /// The error of the store.
    error: String,
}

/// Result of a glob delete.
#[derive(Debug, Default, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct DeleteReport {
    /// The object keys of the deleted files, in sorted order.
    deleted: Vec<String>,
    /// The files that matched and that the store did not delete.
    failed: Vec<DeleteFailure>,
}

/// Deletes one dataset file, or each file that matches a glob pattern.
///
/// A `path` with `*`, `?`, `[` or `]` is a glob pattern with the rules of a
/// dataset listing: `*` also matches `/`. The endpoint deletes each file that
/// matches and answers `200` with the deleted paths. One failed delete does not
/// stop the other deletes; the answer is then `500` with the same body. The
/// endpoint does not check if a table uses a file.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    delete,
    path = "/api/admin/datasets",
    params(("path" = String, Query, description = "Dataset key or glob pattern, relative to the datasets root")),
    responses(
        (status = 200, description = "Each file that matched the pattern is deleted", body = DeleteReport),
        (status = 204, description = "File deleted"),
        (status = 400, description = "Invalid path or pattern"),
        (status = 404, description = "Dataset not found, or no file matches the pattern"),
        (status = 500, description = "One or more deletes of a pattern failed", body = DeleteReport)
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn delete_dataset(
    State(state): State<Arc<Server>>,
    Query(params): Query<DeleteParams>,
) -> Result<Response, HttpError> {
    let store = state.store().as_ref();
    let (base, glob) = split_path_and_glob(&params.path);
    if glob.is_none() {
        let path = parse_path(&params.path)?;
        // The head makes a missing file a 404 on each store type.
        store.head(&path).await.map_err(store_error)?;
        store.delete(&path).await.map_err(store_error)?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }

    // The listing starts at the literal folders before the first wildcard.
    let prefix = match base.to_string_lossy().as_ref() {
        "." => None,
        base => Some(parse_path(base)?),
    };
    let report = delete_matching(store, prefix.as_ref(), &params.path).await?;
    let status = if report.failed.is_empty() {
        StatusCode::OK
    } else {
        tracing::warn!(
            failed = report.failed.len(),
            "pattern delete left files behind"
        );
        StatusCode::INTERNAL_SERVER_ERROR
    };
    Ok((status, Json(report)).into_response())
}

/// Deletes each file below `prefix` that matches the glob `pattern`.
///
/// No match is a `404`.
async fn delete_matching(
    store: &dyn ObjectStore,
    prefix: Option<&Path>,
    pattern: &str,
) -> Result<DeleteReport, HttpError> {
    let glob = glob::Pattern::new(pattern).map_err(bad_request)?;
    let mut matches: Vec<Path> = store
        .list(prefix)
        .map_ok(|object| object.location)
        .try_filter(|path| futures::future::ready(glob.matches(path.as_ref())))
        .try_collect()
        .await
        .map_err(store_error)?;
    if matches.is_empty() {
        return Err(file_error(FileError::NotFound(pattern.to_string())));
    }
    matches.sort_by(|a, b| a.as_ref().cmp(b.as_ref()));

    let mut report = DeleteReport::default();
    for path in matches {
        match store.delete(&path).await {
            Ok(()) => report.deleted.push(path.to_string()),
            // A different request deleted the file after the listing.
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => report.failed.push(DeleteFailure {
                path: path.to_string(),
                error: error.to_string(),
            }),
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    #[path = "../../../../../../tests/support/failing_store.rs"]
    mod failing_store;

    use super::*;

    /// One failed delete does not stop the other deletes, and the report names it.
    #[tokio::test]
    async fn a_failed_delete_is_reported_next_to_the_deleted_files() {
        let store = failing_store::FailingDeleteStore::new("folder/b.csv");
        for path in ["folder/a.csv", "folder/b.csv", "folder/c.csv"] {
            store.put(&Path::from(path), "x".into()).await.unwrap();
        }

        let report = delete_matching(&store, None, "folder/*.csv").await.unwrap();

        assert_eq!(report.deleted, ["folder/a.csv", "folder/c.csv"]);
        assert_eq!(report.failed.len(), 1);
        assert_eq!(report.failed[0].path, "folder/b.csv");
        assert!(store.head(&Path::from("folder/b.csv")).await.is_ok());
    }
}
