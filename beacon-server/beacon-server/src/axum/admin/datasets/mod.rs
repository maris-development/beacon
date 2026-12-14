//! Authenticated dataset file-management endpoints.
//!
//! Each operation has its own file. This file holds only the code that two or
//! more operations share: the path check, the glob listing and the error mapping.
//!
//! Each handler works directly on the object store of the server. The store is
//! rooted at the datasets directory or bucket, so a key cannot leave it. All routes
//! sit behind the super-user `basic_auth` gate attached in `setup_router`.

use ::axum::http::StatusCode;
use beacon_datafusion_ext::listing_url_resolver::split_path_and_glob;
use futures::TryStreamExt;
use object_store::{path::Path, ObjectMeta, ObjectStore, ObjectStoreExt};

pub(crate) mod chunked_upload;
pub(crate) mod delete;
pub(crate) mod download;
pub(crate) mod list;
pub(crate) mod storage;
pub(crate) mod upload;

type HttpError = (StatusCode, String);

/// Failure of a dataset file operation. Each variant maps to one HTTP status.
#[derive(Debug, thiserror::Error)]
enum FileError {
    /// A file already exists at the destination and `overwrite` was not set. → 409.
    #[error("a file already exists at '{0}'; pass overwrite=true to replace it")]
    AlreadyExists(String),
    /// The streamed upload exceeded the configured size cap. → 413.
    #[error("upload exceeds the maximum allowed size of {limit} bytes")]
    TooLarge { limit: u64 },
    /// No object exists at the requested path. → 404.
    #[error("dataset not found: {0}")]
    NotFound(String),
    /// The referenced chunked-upload session does not exist (unknown id, or it
    /// already completed/expired). → 404.
    #[error("unknown or expired upload session: {0}")]
    UnknownUpload(String),
    /// A chunked-upload part arrived out of order (a gap relative to the next
    /// expected part). → 409.
    #[error("upload part {got} is out of order; expected part {expected}")]
    PartOutOfOrder { got: u32, expected: u32 },
    /// An underlying object-store failure. → 500.
    #[error(transparent)]
    Storage(#[from] object_store::Error),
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
    Ok(path)
}

/// The folder where the listing of a glob `pattern` starts.
///
/// The folder holds the literal segments before the first wildcard. `None`
/// means the root of the store.
fn pattern_prefix(pattern: &str) -> Result<Option<Path>, HttpError> {
    let (base, _) = split_path_and_glob(pattern);
    match base.to_string_lossy().as_ref() {
        "." => Ok(None),
        base => parse_path(base).map(Some),
    }
}

/// The files below `prefix` whose full path matches the glob `pattern`, in
/// sorted order. No pattern matches each file.
async fn matching_objects(
    store: &dyn ObjectStore,
    prefix: Option<&Path>,
    pattern: Option<&str>,
) -> Result<Vec<ObjectMeta>, HttpError> {
    let glob = pattern
        .map(glob::Pattern::new)
        .transpose()
        .map_err(bad_request)?;
    let mut objects: Vec<ObjectMeta> = store
        .list(prefix)
        .try_filter(|object| {
            let matches = glob
                .as_ref()
                .is_none_or(|glob| glob.matches(object.location.as_ref()));
            futures::future::ready(matches)
        })
        .try_collect()
        .await
        .map_err(store_error)?;
    objects.sort_by(|a, b| a.location.as_ref().cmp(b.location.as_ref()));
    Ok(objects)
}

/// Fails with `409` when the store has a file at `path`.
async fn ensure_absent(store: &dyn ObjectStore, path: &Path) -> Result<(), HttpError> {
    match store.head(path).await {
        Ok(_) => Err(file_error(FileError::AlreadyExists(path.to_string()))),
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(error) => Err(store_error(error)),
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
        FileError::AlreadyExists(_) | FileError::PartOutOfOrder { .. } => StatusCode::CONFLICT,
        FileError::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        FileError::NotFound(_) | FileError::UnknownUpload(_) => StatusCode::NOT_FOUND,
        FileError::Storage(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    tracing::warn!(error = %err, "dataset file operation failed");
    (status, err.to_string())
}
