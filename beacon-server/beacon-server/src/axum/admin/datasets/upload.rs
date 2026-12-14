//! Upload of one file in one request.

use std::sync::Arc;

use ::axum::{
    body::Body,
    extract::{Query, State},
    Json,
};
use futures::TryStreamExt;
use object_store::{ObjectStoreExt, WriteMultipart};

use super::{
    bad_request, ensure_absent, file_error, parse_path, store_error, FileError, HttpError,
};
use crate::server::Server;

/// Query parameters for an upload: destination key plus an optional overwrite flag.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct UploadParams {
    /// Destination key relative to the datasets root, e.g. `ctd/cruise42/a.nc`.
    pub(super) path: String,
    /// Replace an existing file instead of failing with `409`. Defaults to false.
    #[serde(default)]
    pub(super) overwrite: bool,
}

/// Result of a successful upload.
#[derive(Debug, Clone, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct UploadResult {
    /// The normalized object key the file was written to.
    pub(super) path: String,
    /// The number of bytes written.
    pub(super) size: u64,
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
