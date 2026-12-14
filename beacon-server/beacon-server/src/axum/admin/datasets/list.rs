//! List of the files in the datasets store.

use std::sync::Arc;

use ::axum::{
    extract::{Query, State},
    Json,
};

use super::{matching_objects, parse_path, pattern_prefix, HttpError};
use crate::server::Server;

/// Query parameters for a list: an optional folder and an optional glob pattern.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct ListParams {
    /// Folder relative to the datasets root. The list holds only files below it.
    prefix: Option<String>,
    /// Glob pattern that the full path of a file must match.
    pattern: Option<String>,
}

/// One file of the datasets store.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct FileEntry {
    /// The object key of the file, relative to the datasets root.
    path: String,
    /// The size of the file in bytes.
    size: u64,
    /// The time of the last change, as an RFC 3339 timestamp.
    last_modified: String,
}

/// Lists the files of the datasets store, in sorted order.
///
/// No parameter lists each file. `prefix` is a folder: the list holds only the
/// files below it. `pattern` is a glob pattern with the rules of a dataset
/// listing: `*` also matches `/`. The pattern must match the full path of a
/// file, also when `prefix` is set. No match is an empty list.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/datasets/list",
    params(
        ("prefix" = Option<String>, Query, description = "Folder relative to the datasets root"),
        ("pattern" = Option<String>, Query, description = "Glob pattern that the full path must match")
    ),
    responses(
        (status = 200, description = "The files that match", body = Vec<FileEntry>),
        (status = 400, description = "Invalid prefix or pattern")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn list_datasets(
    State(state): State<Arc<Server>>,
    Query(params): Query<ListParams>,
) -> Result<Json<Vec<FileEntry>>, HttpError> {
    let pattern = params.pattern.as_deref().filter(|p| !p.is_empty());
    let prefix = match params.prefix.as_deref().filter(|p| !p.is_empty()) {
        Some(prefix) => Some(parse_path(prefix)?),
        // The listing starts at the literal folders of the pattern.
        None => pattern.map(pattern_prefix).transpose()?.flatten(),
    };

    let objects = matching_objects(state.store().as_ref(), prefix.as_ref(), pattern).await?;
    let files = objects
        .into_iter()
        .map(|object| FileEntry {
            path: object.location.to_string(),
            size: object.size,
            last_modified: object.last_modified.to_rfc3339(),
        })
        .collect();
    Ok(Json(files))
}
