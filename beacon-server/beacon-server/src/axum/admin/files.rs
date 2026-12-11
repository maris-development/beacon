//! Authenticated file-management endpoints (upload / download / delete) for a
//! file of any format.
//!
//! The `/api/admin/files` routes replace the `/api/admin/datasets` routes. Each
//! handler here calls the handler of the dataset route, so the two route
//! families cannot differ in behavior. The root is the datasets store.

// The dataset handlers are deprecated as routes; they stay the one implementation.
#![allow(deprecated)]

use std::sync::Arc;

use ::axum::{
    body::Body,
    extract::{Query, State},
    http::StatusCode,
    response::Response,
    Json,
};

use super::datasets::{self, InitiateResult, PartParams, PathParams, UploadIdParams, UploadParams};
use crate::server::{
    files::{DeleteReport, UploadResult},
    storage::DatasetStorageInfo,
    Server,
};

/// Streams an uploaded file into the datasets store.
///
/// The body is the raw file bytes. The server does not hold the body in memory.
/// The server accepts each file format and each extension. The server validates
/// the path and enforces `BEACON_MAX_UPLOAD_BYTES`.
#[utoipa::path(
    tag = "admin",
    post,
    path = "/api/admin/files/upload",
    params(
        ("path" = String, Query, description = "Destination key relative to the datasets root"),
        ("overwrite" = Option<bool>, Query, description = "Replace an existing file (default false)")
    ),
    request_body(content = Vec<u8>, description = "Raw file bytes", content_type = "application/octet-stream"),
    responses(
        (status = 200, description = "File uploaded", body = UploadResult),
        (status = 400, description = "Invalid path"),
        (status = 409, description = "A file already exists at the destination"),
        (status = 413, description = "File exceeds the maximum upload size")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn upload_file(
    state: State<Arc<Server>>,
    params: Query<UploadParams>,
    body: Body,
) -> Result<Json<UploadResult>, (StatusCode, String)> {
    datasets::upload_dataset(state, params, body).await
}

/// Streams a file back to the caller as an attachment.
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/files/download",
    params(("path" = String, Query, description = "File key relative to the datasets root")),
    responses(
        (status = 200, description = "File contents", content_type = "application/octet-stream"),
        (status = 400, description = "Invalid path"),
        (status = 404, description = "File not found")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn download_file(
    state: State<Arc<Server>>,
    params: Query<PathParams>,
) -> Result<Response, (StatusCode, String)> {
    datasets::download_dataset(state, params).await
}

/// Deletes one file, or each file that matches a glob pattern.
///
/// A `path` with `*`, `?`, `[` or `]` is a glob pattern with the rules of a
/// dataset listing: `*` also matches `/`. The endpoint deletes each file that
/// matches and answers `200` with the deleted paths. One failed delete does not
/// stop the other deletes; the answer is then `500` with the same body. The
/// endpoint does not check if a table uses a file.
#[utoipa::path(
    tag = "admin",
    delete,
    path = "/api/admin/files",
    params(("path" = String, Query, description = "File key or glob pattern, relative to the datasets root")),
    responses(
        (status = 200, description = "Each file that matched the pattern is deleted", body = DeleteReport),
        (status = 204, description = "File deleted"),
        (status = 400, description = "Invalid path or pattern"),
        (status = 404, description = "File not found, or no file matches the pattern"),
        (status = 500, description = "One or more deletes of a pattern failed", body = DeleteReport)
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn delete_file(
    state: State<Arc<Server>>,
    params: Query<PathParams>,
) -> Result<Response, (StatusCode, String)> {
    datasets::delete_dataset(state, params).await
}

/// Begins a chunked (resumable) upload for a large file.
///
/// The client then PUTs each part to `…/upload/part` in order and finishes with
/// `…/upload/complete` (or `DELETE …/upload` to abort). Path and overwrite are
/// validated here, up front, before any part is accepted. Each format is accepted.
#[utoipa::path(
    tag = "admin",
    post,
    path = "/api/admin/files/upload/initiate",
    params(
        ("path" = String, Query, description = "Destination key relative to the datasets root"),
        ("overwrite" = Option<bool>, Query, description = "Replace an existing file (default false)")
    ),
    responses(
        (status = 200, description = "Upload session created", body = InitiateResult),
        (status = 400, description = "Invalid path"),
        (status = 409, description = "A file already exists at the destination")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn initiate_file_upload(
    state: State<Arc<Server>>,
    params: Query<UploadParams>,
) -> Result<Json<InitiateResult>, (StatusCode, String)> {
    datasets::initiate_upload(state, params).await
}

/// Submits one part of a chunked upload. The body is the raw bytes of the part.
/// A client can send the same `part_number` again after a failure.
#[utoipa::path(
    tag = "admin",
    put,
    path = "/api/admin/files/upload/part",
    params(
        ("upload_id" = String, Query, description = "Session id from initiate"),
        ("part_number" = u32, Query, description = "1-based part number, submitted in order")
    ),
    request_body(content = Vec<u8>, description = "Raw part bytes", content_type = "application/octet-stream"),
    responses(
        (status = 204, description = "Part accepted"),
        (status = 404, description = "Unknown or expired upload session"),
        (status = 409, description = "Part out of order"),
        (status = 413, description = "Part or cumulative size exceeds the limit")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn upload_file_part(
    state: State<Arc<Server>>,
    params: Query<PartParams>,
    body: Body,
) -> Result<StatusCode, (StatusCode, String)> {
    datasets::upload_part(state, params, body).await
}

/// Finalizes a chunked upload, assembling the parts into the destination object.
#[utoipa::path(
    tag = "admin",
    post,
    path = "/api/admin/files/upload/complete",
    params(("upload_id" = String, Query, description = "Session id from initiate")),
    responses(
        (status = 200, description = "Upload completed", body = UploadResult),
        (status = 404, description = "Unknown or expired upload session")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn complete_file_upload(
    state: State<Arc<Server>>,
    params: Query<UploadIdParams>,
) -> Result<Json<UploadResult>, (StatusCode, String)> {
    datasets::complete_upload(state, params).await
}

/// Aborts and discards an in-progress chunked upload.
#[utoipa::path(
    tag = "admin",
    delete,
    path = "/api/admin/files/upload",
    params(("upload_id" = String, Query, description = "Session id from initiate")),
    responses(
        (status = 204, description = "Upload aborted"),
        (status = 404, description = "Unknown or expired upload session")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn abort_file_upload(
    state: State<Arc<Server>>,
    params: Query<UploadIdParams>,
) -> Result<StatusCode, (StatusCode, String)> {
    datasets::abort_upload(state, params).await
}

/// Reports the disk space of the datasets store.
///
/// A local store answers with the space of the disk that holds the datasets
/// directory. An S3 bucket answers with the bucket name and the total size of
/// the objects. The bucket listing is slow on a large bucket.
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/files/storage",
    responses((status = 200, description = "Disk space of the datasets store", body = DatasetStorageInfo)),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn file_storage(state: State<Arc<Server>>) -> Json<DatasetStorageInfo> {
    datasets::dataset_storage(state).await
}
