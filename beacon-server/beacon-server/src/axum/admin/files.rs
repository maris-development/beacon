//! Authenticated file-management endpoints (upload / download / delete) for a
//! file of any format.
//!
//! The `/api/admin/files` routes replace the `/api/admin/datasets` routes. Each
//! handler takes the object store from the server state and works on that store.
//! All routes sit behind the super-user `basic_auth` gate attached in `setup_router`.

use std::sync::Arc;

use ::axum::{
    body::{to_bytes, Body},
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use futures::TryStreamExt;
use object_store::ObjectStoreExt;

use crate::server::{
    files::{self, DeleteReport, FileError, UploadResult},
    storage::{self, DatasetStorageInfo},
    uploads::PART_SIZE,
    Server,
};

/// Hard cap on the body of one chunked-upload part. The handler holds one part
/// in memory, so the cap bounds the memory of one request.
pub(super) const MAX_PART_BYTES: usize = 128 * 1024 * 1024;

/// Query parameters for an upload: destination key plus an optional overwrite flag.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct UploadParams {
    /// Destination key relative to the store root, e.g. `ctd/cruise42/a.csv`.
    path: String,
    /// Replace an existing file instead of failing with `409`. Defaults to false.
    #[serde(default)]
    overwrite: bool,
}

/// Query parameters for download/delete: the file key.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct PathParams {
    /// File key relative to the store root. Delete also accepts a glob pattern.
    path: String,
}

/// Query parameters identifying a chunked upload and a part within it.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct PartParams {
    /// The session id returned by `initiate`.
    upload_id: String,
    /// 1-based part number; parts must be submitted in order.
    part_number: u32,
}

/// Query parameters identifying a chunked upload session.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct UploadIdParams {
    upload_id: String,
}

/// Response from initiating a chunked upload.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub(crate) struct InitiateResult {
    /// Session id to pass to subsequent part/complete/abort calls.
    pub(super) upload_id: String,
    /// Size, in bytes, clients should slice the file into for each part.
    pub(super) part_size: usize,
}

/// Streams an uploaded file into the object store.
///
/// The body is the raw file bytes. The handler streams the body into a multipart
/// writer, so the server does not hold the file in memory. The handler accepts
/// each file format and each extension. It validates the path and enforces
/// `BEACON_MAX_UPLOAD_BYTES`.
#[tracing::instrument(level = "info", skip(state, body))]
#[utoipa::path(
    tag = "admin",
    post,
    path = "/api/admin/files/upload",
    params(
        ("path" = String, Query, description = "Destination key relative to the store root"),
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
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadParams>,
    body: Body,
) -> Result<Json<UploadResult>, (StatusCode, String)> {
    let path = files::validate_dataset_path(&params.path).map_err(file_error)?;
    let stream = body.into_data_stream().map_err(std::io::Error::other);
    let max_bytes = state.config().server.max_upload_bytes;
    let result = files::upload_dataset(
        state.store().as_ref(),
        &path,
        params.overwrite,
        max_bytes,
        stream,
    )
    .await
    .map_err(file_error)?;
    Ok(Json(result))
}

/// Streams a file back to the caller as an attachment.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/files/download",
    params(("path" = String, Query, description = "File key relative to the store root")),
    responses(
        (status = 200, description = "File contents", content_type = "application/octet-stream"),
        (status = 400, description = "Invalid path"),
        (status = 404, description = "File not found")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn download_file(
    State(state): State<Arc<Server>>,
    Query(params): Query<PathParams>,
) -> Result<Response, (StatusCode, String)> {
    let path = files::validate_dataset_path(&params.path).map_err(file_error)?;
    let result = files::download_dataset(state.store().as_ref(), &path)
        .await
        .map_err(file_error)?;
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

/// Deletes one file, or each file that matches a glob pattern.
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
    path = "/api/admin/files",
    params(("path" = String, Query, description = "File key or glob pattern, relative to the store root")),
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
    State(state): State<Arc<Server>>,
    Query(params): Query<PathParams>,
) -> Result<Response, (StatusCode, String)> {
    let store = state.store();
    if !files::is_glob(&params.path) {
        let path = files::validate_dataset_path(&params.path).map_err(file_error)?;
        files::delete_dataset(store.as_ref(), &path)
            .await
            .map_err(file_error)?;
        return Ok(StatusCode::NO_CONTENT.into_response());
    }
    let report = files::delete_datasets_matching(store, &params.path)
        .await
        .map_err(file_error)?;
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

/// Begins a chunked (resumable) upload for a large file.
///
/// The client then PUTs each part to `…/upload/part` in order and finishes with
/// `…/upload/complete` (or `DELETE …/upload` to abort). Path and overwrite are
/// validated here, up front, before any part is accepted. Each format is accepted.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    post,
    path = "/api/admin/files/upload/initiate",
    params(
        ("path" = String, Query, description = "Destination key relative to the store root"),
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
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadParams>,
) -> Result<Json<InitiateResult>, (StatusCode, String)> {
    let store = state.store().as_ref();
    let path = files::validate_dataset_path(&params.path).map_err(file_error)?;
    if !params.overwrite {
        // An early check saves the client the upload of a file that cannot land.
        match store.head(&path).await {
            Ok(_) => return Err(file_error(FileError::AlreadyExists(path.to_string()))),
            Err(object_store::Error::NotFound { .. }) => {}
            Err(error) => return Err(file_error(error.into())),
        }
    }
    let max_bytes = state.config().server.max_upload_bytes;
    let id = state
        .uploads()
        .initiate(store, path, max_bytes)
        .await
        .map_err(file_error)?;
    Ok(Json(InitiateResult {
        upload_id: id.to_string(),
        part_size: PART_SIZE,
    }))
}

/// Submits one part of a chunked upload. The body is the raw bytes of the part.
/// The handler holds the part in memory, bounded by `MAX_PART_BYTES`.
#[tracing::instrument(level = "info", skip(state, body))]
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
    State(state): State<Arc<Server>>,
    Query(params): Query<PartParams>,
    body: Body,
) -> Result<StatusCode, (StatusCode, String)> {
    let id = parse_upload_id(&params.upload_id)?;
    let bytes = to_bytes(body, MAX_PART_BYTES).await.map_err(|_| {
        (
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("upload part exceeds the maximum part size of {MAX_PART_BYTES} bytes"),
        )
    })?;
    state
        .uploads()
        .put_part(id, params.part_number, bytes)
        .await
        .map_err(file_error)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Finalizes a chunked upload, assembling the parts into the destination object.
#[tracing::instrument(level = "info", skip(state))]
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
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadIdParams>,
) -> Result<Json<UploadResult>, (StatusCode, String)> {
    let id = parse_upload_id(&params.upload_id)?;
    let result = state.uploads().complete(id).await.map_err(file_error)?;
    Ok(Json(result))
}

/// Aborts and discards an in-progress chunked upload.
#[tracing::instrument(level = "info", skip(state))]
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
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadIdParams>,
) -> Result<StatusCode, (StatusCode, String)> {
    let id = parse_upload_id(&params.upload_id)?;
    state.uploads().abort(id).await.map_err(file_error)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Reports the disk space of the object store.
///
/// A local store answers with the space of the disk that holds the directory.
/// An S3 bucket answers with the bucket name and the total size of the objects.
/// The bucket listing is slow on a large bucket.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/files/storage",
    responses((status = 200, description = "Disk space of the object store", body = DatasetStorageInfo)),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn file_storage(State(state): State<Arc<Server>>) -> Json<DatasetStorageInfo> {
    let config = state.config();
    let info = match (config.s3.datasets_on_s3, config.s3.bucket.as_deref()) {
        (true, Some(bucket)) => storage::s3_storage(state.store().as_ref(), bucket).await,
        _ => storage::local_storage(&config.data.datasets),
    };
    Json(info)
}

/// Parse an `upload_id` query value into a UUID, mapping a malformed id to `400`.
pub(super) fn parse_upload_id(raw: &str) -> Result<uuid::Uuid, (StatusCode, String)> {
    uuid::Uuid::parse_str(raw)
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid upload_id".to_string()))
}

/// Derive a safe `Content-Disposition` filename from the file key: the last
/// path segment with any quote/control characters stripped to prevent header
/// injection.
pub(super) fn attachment_filename(path: &str) -> String {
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

/// Map a [`FileError`] to an HTTP status + message. The mapping is the contract
/// the web UI relies on to distinguish (e.g.) "already exists" from "too large".
pub(super) fn file_error(err: FileError) -> (StatusCode, String) {
    let status = match &err {
        FileError::InvalidPath(_) | FileError::Body(_) => StatusCode::BAD_REQUEST,
        FileError::AlreadyExists(_)
        | FileError::InUse { .. }
        | FileError::PartOutOfOrder { .. } => StatusCode::CONFLICT,
        FileError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        FileError::NotFound(_) | FileError::UnknownUpload(_) => StatusCode::NOT_FOUND,
        FileError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    tracing::warn!(error = %err, "file operation failed");
    (status, err.to_string())
}
