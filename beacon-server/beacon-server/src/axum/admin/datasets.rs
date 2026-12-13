//! Authenticated dataset file-management endpoints (upload / download / delete).
//!
//! Each handler works directly on the object store of the server. The store is
//! rooted at the datasets directory or bucket, so a key cannot leave it. The one
//! reserved area is the [`INTERNAL_PREFIX`] folder. All routes sit behind the
//! super-user `basic_auth` gate attached in `setup_router`.

use std::sync::Arc;

use ::axum::{
    body::{to_bytes, Body},
    extract::{Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use beacon_datafusion_ext::listing_url_resolver::split_path_and_glob;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectStore, ObjectStoreExt, WriteMultipart};

use crate::server::{
    storage::DatasetStorageInfo,
    uploads::{FileError, UploadResult, PART_SIZE},
    Server,
};

/// The folder that Beacon keeps for its own data. No route reads or writes it.
const INTERNAL_PREFIX: &str = "__beacon__";

/// Hard cap on the body of one chunked-upload part. The handler holds one part
/// in memory, so the cap bounds the memory of one request.
const MAX_PART_BYTES: usize = 128 * 1024 * 1024;

type HttpError = (StatusCode, String);

/// Query parameters for an upload: destination key plus an optional overwrite flag.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct UploadParams {
    /// Destination key relative to the datasets root, e.g. `ctd/cruise42/a.nc`.
    path: String,
    /// Replace an existing file instead of failing with `409`. Defaults to false.
    #[serde(default)]
    overwrite: bool,
}

/// Query parameters for download/delete: the dataset key.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct PathParams {
    /// Dataset key relative to the datasets root. Delete also accepts a glob.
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
    upload_id: String,
    /// Size, in bytes, clients should slice the file into for each part.
    part_size: usize,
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

/// Streams an uploaded file into the datasets store.
///
/// The body is the raw file bytes, streamed straight into a multipart writer so
/// memory stays flat for large files. Each file format and each extension is
/// accepted. `BEACON_MAX_UPLOAD_BYTES` caps the size.
#[tracing::instrument(level = "info", skip(state, body))]
#[utoipa::path(
    tag = "admin",
    post,
    path = "/api/admin/datasets/upload",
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
pub(crate) async fn upload_dataset(
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadParams>,
    body: Body,
) -> Result<Json<UploadResult>, HttpError> {
    let store = state.store().as_ref();
    let path = parse_path(&params.path)?;
    if !params.overwrite {
        ensure_absent(store, &path).await?;
    }
    let max_bytes = state.config().server.max_upload_bytes;

    let multipart = store.put_multipart(&path).await.map_err(store_error)?;
    let mut writer = WriteMultipart::new(multipart);
    let mut body = body.into_data_stream();
    let mut size: u64 = 0;
    while let Some(chunk) = body.try_next().await.map_err(bad_request)? {
        size += chunk.len() as u64;
        // `0` means no cap.
        if max_bytes != 0 && size > max_bytes {
            let _ = writer.abort().await;
            return Err(file_error(FileError::TooLarge { limit: max_bytes }));
        }
        writer.put(chunk);
    }
    writer.finish().await.map_err(store_error)?;

    Ok(Json(UploadResult {
        path: path.to_string(),
        size,
    }))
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
    Query(params): Query<PathParams>,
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

/// Reports the disk space of the datasets store.
///
/// A local store answers with the space of the disk that holds the datasets
/// directory. An S3 bucket has no capacity, so it answers with the bucket name
/// and the total size of the objects; the free space and the used percent stay
/// `null`. The bucket listing makes this call slow on a large bucket, so poll it
/// at a low rate.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/datasets/storage",
    responses((status = 200, description = "Disk space of the datasets store", body = DatasetStorageInfo)),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn dataset_storage(State(state): State<Arc<Server>>) -> Json<DatasetStorageInfo> {
    Json(state.dataset_storage().await)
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
    path = "/api/admin/datasets/upload/initiate",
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
pub(crate) async fn initiate_upload(
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadParams>,
) -> Result<Json<InitiateResult>, HttpError> {
    let store = state.store().as_ref();
    let path = parse_path(&params.path)?;
    if !params.overwrite {
        ensure_absent(store, &path).await?;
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
    path = "/api/admin/datasets/upload/part",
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
pub(crate) async fn upload_part(
    State(state): State<Arc<Server>>,
    Query(params): Query<PartParams>,
    body: Body,
) -> Result<StatusCode, HttpError> {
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
    path = "/api/admin/datasets/upload/complete",
    params(("upload_id" = String, Query, description = "Session id from initiate")),
    responses(
        (status = 200, description = "Upload completed", body = UploadResult),
        (status = 404, description = "Unknown or expired upload session")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn complete_upload(
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadIdParams>,
) -> Result<Json<UploadResult>, HttpError> {
    let id = parse_upload_id(&params.upload_id)?;
    let result = state.uploads().complete(id).await.map_err(file_error)?;
    Ok(Json(result))
}

/// Aborts and discards an in-progress chunked upload.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    delete,
    path = "/api/admin/datasets/upload",
    params(("upload_id" = String, Query, description = "Session id from initiate")),
    responses(
        (status = 204, description = "Upload aborted"),
        (status = 404, description = "Unknown or expired upload session")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn abort_upload(
    State(state): State<Arc<Server>>,
    Query(params): Query<UploadIdParams>,
) -> Result<StatusCode, HttpError> {
    let id = parse_upload_id(&params.upload_id)?;
    state.uploads().abort(id).await.map_err(file_error)?;
    Ok(StatusCode::NO_CONTENT)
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
    Query(params): Query<PathParams>,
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
/// A file below [`INTERNAL_PREFIX`] never matches. No match is a `404`.
async fn delete_matching(
    store: &dyn ObjectStore,
    prefix: Option<&Path>,
    pattern: &str,
) -> Result<DeleteReport, HttpError> {
    let glob = glob::Pattern::new(pattern).map_err(bad_request)?;
    let mut matches: Vec<Path> = store
        .list(prefix)
        .map_ok(|object| object.location)
        .try_filter(|path| {
            futures::future::ready(!is_internal(path) && glob.matches(path.as_ref()))
        })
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

/// The object key of a caller-supplied path.
///
/// The store refuses a `.` or `..` segment and an empty segment.
fn parse_path(input: &str) -> Result<Path, HttpError> {
    // On Windows a local store reads `\` as a separator.
    if input.contains('\\') {
        return Err(bad_request("the path contains a backslash"));
    }
    let path = Path::parse(input).map_err(bad_request)?;
    if path.parts().next().is_none() {
        return Err(bad_request("the path is empty"));
    }
    if is_internal(&path) {
        return Err(bad_request(format!("'{INTERNAL_PREFIX}' is reserved")));
    }
    Ok(path)
}

/// Whether the first segment of the path is the Beacon-internal folder.
fn is_internal(path: &Path) -> bool {
    path.parts()
        .next()
        .is_some_and(|part| part.as_ref() == INTERNAL_PREFIX)
}

/// Fails with `409` when the store has a file at `path`.
async fn ensure_absent(store: &dyn ObjectStore, path: &Path) -> Result<(), HttpError> {
    match store.head(path).await {
        Ok(_) => Err(file_error(FileError::AlreadyExists(path.to_string()))),
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(store_error(error)),
    }
}

/// Parse an `upload_id` query value into a UUID, mapping a malformed id to `400`.
fn parse_upload_id(raw: &str) -> Result<uuid::Uuid, HttpError> {
    uuid::Uuid::parse_str(raw).map_err(|_| bad_request("invalid upload_id"))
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

fn bad_request(message: impl std::fmt::Display) -> HttpError {
    (StatusCode::BAD_REQUEST, message.to_string())
}

/// A missing object is `404`; each other store error is `500`.
fn store_error(error: object_store::Error) -> HttpError {
    match error {
        object_store::Error::NotFound { path, .. } => file_error(FileError::NotFound(path)),
        error => file_error(FileError::Storage(error)),
    }
}

/// Map a [`FileError`] to an HTTP status + message. The mapping is the contract
/// the web UI relies on to distinguish (e.g.) "already exists" from "too large".
fn file_error(err: FileError) -> HttpError {
    let status = match &err {
        FileError::InvalidPath(_) | FileError::Body(_) => StatusCode::BAD_REQUEST,
        FileError::AlreadyExists(_) | FileError::PartOutOfOrder { .. } => StatusCode::CONFLICT,
        FileError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        FileError::NotFound(_) | FileError::UnknownUpload(_) => StatusCode::NOT_FOUND,
        FileError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    tracing::warn!(error = %err, "dataset file operation failed");
    (status, err.to_string())
}

#[cfg(test)]
mod tests {
    #[path = "../../../../../tests/support/failing_store.rs"]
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
