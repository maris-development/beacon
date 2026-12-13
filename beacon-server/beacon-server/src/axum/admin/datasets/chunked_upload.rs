//! Upload of one file in several requests.
//!
//! A chunked upload is a multipart write held open across several HTTP requests,
//! so the session state lives here, in the process that holds the store. Sessions are
//! in memory only and deliberately so: the object store's multipart upload dies
//! with the process anyway, so persisting the bookkeeping would only let a client
//! resume into an upload that no longer exists.
//!
//! Expiry is swept lazily on every operation rather than by a background task —
//! there is no work to do while nothing is uploading.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use ::axum::{
    body::{to_bytes, Body},
    extract::{Query, State},
    http::StatusCode,
    Json,
};
use bytes::Bytes;
use object_store::{path::Path, ObjectStore, ObjectStoreExt, WriteMultipart};
use tokio::sync::Mutex;
use uuid::Uuid;

use super::upload::{UploadParams, UploadResult};
use super::{bad_request, ensure_absent, file_error, parse_path, FileError, HttpError};
use crate::server::Server;

/// The chunked uploads in flight. A multipart writer must stay alive between
/// the requests of one upload.
static UPLOADS: LazyLock<UploadSessions> = LazyLock::new(UploadSessions::default);

/// Part size advertised to clients. Large enough that a multi-gigabyte file needs
/// a sane number of round trips, small enough to retry cheaply.
const PART_SIZE: usize = 32 * 1024 * 1024;

/// Hard cap on the body of one chunked-upload part. The handler holds one part
/// in memory, so the cap bounds the memory of one request.
const MAX_PART_BYTES: usize = 128 * 1024 * 1024;

/// How long a session may sit idle before it is swept.
const SESSION_TTL: Duration = Duration::from_secs(60 * 60);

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
    let id = UPLOADS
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
#[tracing::instrument(level = "info", skip(body))]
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
    UPLOADS
        .put_part(id, params.part_number, bytes)
        .await
        .map_err(file_error)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Finalizes a chunked upload, assembling the parts into the destination object.
#[tracing::instrument(level = "info")]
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
    Query(params): Query<UploadIdParams>,
) -> Result<Json<UploadResult>, HttpError> {
    let id = parse_upload_id(&params.upload_id)?;
    let result = UPLOADS.complete(id).await.map_err(file_error)?;
    Ok(Json(result))
}

/// Aborts and discards an in-progress chunked upload.
#[tracing::instrument(level = "info")]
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
    Query(params): Query<UploadIdParams>,
) -> Result<StatusCode, HttpError> {
    let id = parse_upload_id(&params.upload_id)?;
    UPLOADS.abort(id).await.map_err(file_error)?;
    Ok(StatusCode::NO_CONTENT)
}

/// Parse an `upload_id` query value into a UUID, mapping a malformed id to `400`.
fn parse_upload_id(raw: &str) -> Result<Uuid, HttpError> {
    Uuid::parse_str(raw).map_err(|_| bad_request("invalid upload_id"))
}

struct Session {
    path: Path,
    writer: WriteMultipart,
    /// The part number expected next. Parts must arrive in order, so a gap is an
    /// error rather than a silently corrupt object.
    next_part: u32,
    total: u64,
    max_bytes: u64,
    touched: Instant,
}

/// The server's in-flight chunked uploads.
#[derive(Default)]
struct UploadSessions {
    sessions: Mutex<HashMap<Uuid, Session>>,
}

impl UploadSessions {
    /// Open a multipart write and return its session id.
    async fn initiate(
        &self,
        store: &dyn ObjectStore,
        path: Path,
        max_bytes: u64,
    ) -> Result<Uuid, FileError> {
        let writer = WriteMultipart::new(store.put_multipart(&path).await?);
        let id = Uuid::new_v4();

        let mut sessions = self.sessions.lock().await;
        sweep(&mut sessions);
        sessions.insert(
            id,
            Session {
                path,
                writer,
                next_part: 1,
                total: 0,
                max_bytes,
                touched: Instant::now(),
            },
        );
        Ok(id)
    }

    /// Append one part. Resending the part just written is not supported — a part
    /// is consumed once accepted — so `part_number` must be exactly the next one.
    async fn put_part(&self, id: Uuid, part_number: u32, bytes: Bytes) -> Result<(), FileError> {
        let mut sessions = self.sessions.lock().await;
        sweep(&mut sessions);
        let session = sessions
            .get_mut(&id)
            .ok_or_else(|| FileError::UnknownUpload(id.to_string()))?;

        if part_number != session.next_part {
            return Err(FileError::PartOutOfOrder {
                got: part_number,
                expected: session.next_part,
            });
        }

        let total = session.total + bytes.len() as u64;
        if session.max_bytes != 0 && total > session.max_bytes {
            // Drop the session and its parts: the upload can never succeed.
            let mut session = sessions.remove(&id).expect("session was just borrowed");
            let _ = session.writer.abort().await;
            return Err(FileError::TooLarge {
                limit: session.max_bytes,
            });
        }

        session.writer.put(bytes);
        session.total = total;
        session.next_part += 1;
        session.touched = Instant::now();
        Ok(())
    }

    /// Finish the upload, assembling the parts into the destination object.
    async fn complete(&self, id: Uuid) -> Result<UploadResult, FileError> {
        let session = {
            let mut sessions = self.sessions.lock().await;
            sweep(&mut sessions);
            sessions
                .remove(&id)
                .ok_or_else(|| FileError::UnknownUpload(id.to_string()))?
        };

        session.writer.finish().await?;
        Ok(UploadResult {
            path: session.path.to_string(),
            size: session.total,
        })
    }

    /// Discard an in-progress upload and the parts already written.
    async fn abort(&self, id: Uuid) -> Result<(), FileError> {
        let mut session = {
            let mut sessions = self.sessions.lock().await;
            sweep(&mut sessions);
            sessions
                .remove(&id)
                .ok_or_else(|| FileError::UnknownUpload(id.to_string()))?
        };
        session.writer.abort().await?;
        Ok(())
    }
}

/// Drop sessions idle past the TTL. Their multipart uploads are left to the
/// store's own expiry: aborting here would need an await under the lock.
fn sweep(sessions: &mut HashMap<Uuid, Session>) {
    sessions.retain(|_, session| session.touched.elapsed() < SESSION_TTL);
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    fn store() -> Arc<dyn ObjectStore> {
        Arc::new(InMemory::new())
    }

    #[tokio::test]
    async fn parts_assemble_in_order() {
        let store = store();
        let sessions = UploadSessions::default();
        let id = sessions
            .initiate(store.as_ref(), Path::from("a/b.parquet"), 0)
            .await
            .unwrap();

        sessions
            .put_part(id, 1, Bytes::from_static(b"hello "))
            .await
            .unwrap();
        sessions
            .put_part(id, 2, Bytes::from_static(b"world"))
            .await
            .unwrap();
        let result = sessions.complete(id).await.unwrap();
        assert_eq!(result.size, 11);

        let stored = store
            .get(&Path::from("a/b.parquet"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(stored.as_ref(), b"hello world");
    }

    #[tokio::test]
    async fn a_gap_in_part_numbers_is_rejected() {
        let store = store();
        let sessions = UploadSessions::default();
        let id = sessions
            .initiate(store.as_ref(), Path::from("a/b.parquet"), 0)
            .await
            .unwrap();

        assert!(matches!(
            sessions.put_part(id, 2, Bytes::from_static(b"x")).await,
            Err(FileError::PartOutOfOrder {
                got: 2,
                expected: 1
            })
        ));
    }

    /// The cap is enforced across parts, so a client cannot exceed it by slicing
    /// the file more finely.
    #[tokio::test]
    async fn the_size_cap_spans_parts() {
        let store = store();
        let sessions = UploadSessions::default();
        let id = sessions
            .initiate(store.as_ref(), Path::from("a/b.parquet"), 4)
            .await
            .unwrap();

        sessions
            .put_part(id, 1, Bytes::from_static(b"abc"))
            .await
            .unwrap();
        assert!(matches!(
            sessions.put_part(id, 2, Bytes::from_static(b"def")).await,
            Err(FileError::TooLarge { limit: 4 })
        ));
        // The session is gone: an upload that blew the cap cannot be completed.
        assert!(matches!(
            sessions.complete(id).await,
            Err(FileError::UnknownUpload(_))
        ));
    }

    #[tokio::test]
    async fn unknown_sessions_are_reported_not_ignored() {
        let sessions = UploadSessions::default();
        let id = Uuid::new_v4();
        assert!(matches!(
            sessions.complete(id).await,
            Err(FileError::UnknownUpload(_))
        ));
        assert!(matches!(
            sessions.abort(id).await,
            Err(FileError::UnknownUpload(_))
        ));
    }
}
