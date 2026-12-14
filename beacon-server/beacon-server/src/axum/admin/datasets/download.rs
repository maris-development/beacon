//! Download of one file.

use std::sync::Arc;

use ::axum::{
    body::Body,
    extract::{Query, State},
    http::header,
    response::{IntoResponse, Response},
};
use object_store::ObjectStoreExt;

use super::{parse_path, store_error, HttpError};
use crate::server::Server;

/// Query parameters for a download: the dataset key.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct DownloadParams {
    /// Dataset key relative to the datasets root.
    path: String,
}

/// Streams a dataset file back to the caller as an attachment.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/datasets/download",
    params(("path" = String, Query, description = "Dataset key relative to the datasets root")),
    responses(
        (status = 200, description = "File contents", content_type = "application/octet-stream"),
        (status = 400, description = "Invalid path"),
        (status = 404, description = "Dataset not found")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn download_dataset(
    State(state): State<Arc<Server>>,
    Query(params): Query<DownloadParams>,
) -> Result<Response, HttpError> {
    let path = parse_path(&params.path)?;
    let result = state.store().get(&path).await.map_err(store_error)?;
    let size = result.meta.size;
    let filename = attachment_filename(&params.path);
    let body = Body::from_stream(result.into_stream());

    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream".to_string()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"{filename}\""),
            ),
            (header::CONTENT_LENGTH, size.to_string()),
        ],
        body,
    )
        .into_response())
}

/// Derive a safe `Content-Disposition` filename from the dataset key: the last
/// path segment with any quote/control characters stripped to prevent header
/// injection.
fn attachment_filename(path: &str) -> String {
    let base = path.rsplit('/').next().unwrap_or("download");
    let cleaned: String = base
        .chars()
        .filter(|c| *c != '"' && *c != '\\' && !c.is_control())
        .collect();
    if cleaned.is_empty() {
        "download".to_string()
    } else {
        cleaned
    }
}
