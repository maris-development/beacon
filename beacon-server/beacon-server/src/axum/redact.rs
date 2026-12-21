//! Removes the server's own data paths from error responses.
//!
//! A storage error names the absolute path it failed on, for example
//! `Unable to open file C:\srv\beacon\data\datasets\grid.zarr`. That path tells an
//! anonymous client how the server is laid out. The middleware here rewrites every
//! error body so a dataset path is relative to the datasets store, as the client wrote
//! it, and any other data path is relative to the data directory.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use ::axum::{
    body::Body,
    extract::{Request, State},
    http::{
        header::{CONTENT_LENGTH, CONTENT_TYPE},
        response::Parts,
    },
    middleware::Next,
    response::Response,
};
use futures::StreamExt;

/// Rewrites the paths under the configured data directories in a text.
#[derive(Debug, Default)]
pub struct PathRedactor {
    /// `(needle, replacement)`, longest needle first.
    rules: Vec<(String, String)>,
}

/// The largest error body the middleware reads. A longer body is shortened to this size.
const MAX_ERROR_BODY_BYTES: usize = 1024 * 1024;

/// The text that ends a shortened error body.
const TRUNCATED: &str = " … (truncated)";

impl PathRedactor {
    /// A redactor for the datasets store `datasets` and the data directory `data`.
    ///
    /// A path under `datasets` loses that prefix; a path elsewhere under `data` loses the
    /// `data` prefix. The bare directories become `<datasets>` and `<data>`.
    pub fn new(datasets: &Path, data: &Path) -> Self {
        let mut rules = Vec::new();
        for (root, label) in [(datasets, "<datasets>"), (data, "<data>")] {
            for (form, separator) in spellings(root) {
                rules.push((format!("{form}{separator}"), String::new()));
                rules.push((form, label.to_string()));
            }
        }
        // The longest needle first, so the datasets store wins over the data directory
        // that holds it, and a prefix with its separator wins over the bare directory.
        rules.sort_by(|a, b| b.0.len().cmp(&a.0.len()));
        rules.dedup();
        Self { rules }
    }

    /// A redactor for the data paths of `config`.
    pub fn from_config(config: &beacon_server_config::Config) -> Self {
        let datasets = &config.data.datasets;
        let data = datasets.parent().unwrap_or(datasets);
        Self::new(datasets, data)
    }

    /// The text with every configured path rewritten.
    pub fn redact(&self, text: &str) -> String {
        let mut text = text.to_string();
        for (needle, replacement) in &self.rules {
            if text.contains(needle.as_str()) {
                text = text.replace(needle.as_str(), replacement);
            }
        }
        text
    }

    /// The length in bytes of the longest text that [`Self::redact`] rewrites.
    fn longest_needle(&self) -> usize {
        match self.rules.first() {
            Some((needle, _)) => needle.len(),
            None => 0,
        }
    }
}

/// Each spelling of `root` a message can carry, with the separator that follows it.
///
/// A message holds the path as configured or as the filesystem resolved it, with either
/// separator on Windows, and with doubled backslashes inside a JSON string.
fn spellings(root: &Path) -> Vec<(String, &'static str)> {
    let mut bases: Vec<PathBuf> = Vec::new();
    if let Ok(absolute) = std::path::absolute(root) {
        bases.push(absolute);
    }
    if let Ok(canonical) = std::fs::canonicalize(root) {
        bases.push(canonical);
    }

    let mut spellings = Vec::new();
    for base in bases {
        let base = base.to_string_lossy();
        // `canonicalize` gives a verbatim `\\?\C:\...` path on Windows.
        let base = base.strip_prefix(r"\\?\").unwrap_or(&base);
        let base = base.trim_end_matches(['/', '\\']);
        // The filesystem root trims to nothing, and an empty needle matches everywhere.
        if base.is_empty() {
            continue;
        }
        let backslashed = base.replace('/', "\\");
        spellings.push((base.replace('\\', "/"), "/"));
        spellings.push((backslashed.replace('\\', "\\\\"), "\\\\"));
        spellings.push((backslashed, "\\"));
    }
    spellings
}

/// Rewrites the data paths in the body of every 4xx and 5xx response.
pub async fn redact_error_paths(
    State(redactor): State<Arc<PathRedactor>>,
    request: Request,
    next: Next,
) -> Response {
    let response = next.run(request).await;
    let status = response.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return response;
    }

    let (mut parts, body) = response.into_parts();
    let (bytes, complete) = match read_prefix(body, MAX_ERROR_BODY_BYTES).await {
        Ok(prefix) => prefix,
        Err(error) => {
            tracing::warn!(%error, "could not read an error body to redact it");
            parts.headers.remove(CONTENT_LENGTH);
            return Response::from_parts(parts, Body::from("the error response could not be read"));
        }
    };
    if !complete {
        return shortened(&redactor, parts, &bytes);
    }
    let Ok(text) = std::str::from_utf8(&bytes) else {
        return Response::from_parts(parts, Body::from(bytes));
    };

    let redacted = redactor.redact(text);
    if redacted == text {
        return Response::from_parts(parts, Body::from(bytes));
    }
    parts.headers.remove(CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(redacted))
}

/// The first `limit` bytes of `body`, and `true` when they are the whole body.
async fn read_prefix(body: Body, limit: usize) -> Result<(Vec<u8>, bool), ::axum::Error> {
    let mut chunks = body.into_data_stream();
    let mut bytes = Vec::new();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk?;
        let room = limit - bytes.len();
        if chunk.len() > room {
            bytes.extend_from_slice(&chunk[..room]);
            return Ok((bytes, false));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok((bytes, true))
}

/// The error response with `prefix`, the start of a body over the limit, redacted and marked.
fn shortened(redactor: &PathRedactor, mut parts: Parts, prefix: &[u8]) -> Response {
    parts.headers.remove(CONTENT_LENGTH);
    // The limit can cut the last character in two; the bytes before it are text.
    let text = match std::str::from_utf8(prefix) {
        Ok(text) => text,
        Err(error) if error.error_len().is_none() => {
            std::str::from_utf8(&prefix[..error.valid_up_to()]).unwrap_or_default()
        }
        Err(_) => {
            return Response::from_parts(parts, Body::from("the error response is too long"));
        }
    };
    let redacted = redactor.redact(text);
    // The limit can also cut a data path in two, which no rule matches. Such a part
    // is shorter than the longest rule and is the end of the text, so drop that end.
    // The mark and the closing quote also take room within the limit.
    let kept = without_tail(&redacted, redactor.longest_needle() + TRUNCATED.len() + 1);

    let is_json = match parts.headers.get(CONTENT_TYPE) {
        Some(value) => value.as_bytes().starts_with(b"application/json"),
        None => false,
    };
    let body = match json_string_cut(kept) {
        Some(cut) if is_json => format!("{}{TRUNCATED}\"", &kept[..cut]),
        _ => format!("{kept}{TRUNCATED}"),
    };
    Response::from_parts(parts, Body::from(body))
}

/// `text` without its last `count` bytes, cut at a character boundary.
fn without_tail(text: &str, count: usize) -> &str {
    let mut end = text.len().saturating_sub(count);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// The end of the last whole character or escape in `text`, the start of a JSON string.
///
/// `None` when `text` does not open a JSON string, or closes it.
fn json_string_cut(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    if bytes.first() != Some(&b'"') {
        return None;
    }
    let mut index = 1;
    let mut cut = 1;
    while index < bytes.len() {
        let step = match (bytes[index], bytes.get(index + 1)) {
            (b'"', _) => return None,
            (b'\\', Some(b'u')) => 6,
            (b'\\', _) => 2,
            _ => 1,
        };
        if index + step > bytes.len() {
            break;
        }
        index += step;
        if text.is_char_boundary(index) {
            cut = index;
        }
    }
    Some(cut)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ::axum::{body::to_bytes, http::StatusCode, routing::get, Router};
    use tower::ServiceExt;

    fn redactor(data_dir: &Path) -> PathRedactor {
        PathRedactor::new(&data_dir.join("datasets"), data_dir)
    }

    #[test]
    fn a_dataset_path_becomes_relative_to_the_datasets_store() {
        let data = tempfile::tempdir().unwrap();
        let file = data.path().join("datasets").join("grid.zarr");
        let text = format!("Unable to open file {}: denied", file.display());

        assert_eq!(
            redactor(data.path()).redact(&text),
            "Unable to open file grid.zarr: denied"
        );
    }

    #[test]
    fn another_data_path_becomes_relative_to_the_data_directory() {
        let data = tempfile::tempdir().unwrap();
        let file = data.path().join("tmp").join("out.csv");
        let text = format!("cannot write {}", file.display());

        let redacted = redactor(data.path()).redact(&text);

        assert!(
            !redacted.contains(&data.path().display().to_string()),
            "{redacted}"
        );
        assert!(redacted.contains("out.csv"), "{redacted}");
    }

    #[test]
    fn a_json_escaped_path_is_rewritten() {
        let data = tempfile::tempdir().unwrap();
        let file = data.path().join("datasets").join("a").join("b.nc");
        let json = serde_json::to_string(&format!("failed on {}", file.display())).unwrap();

        let redacted = redactor(data.path()).redact(&json);

        let message: String = serde_json::from_str(&redacted).expect("still valid JSON");
        assert!(message.starts_with("failed on a"), "{message}");
        assert!(message.ends_with("b.nc"), "{message}");
    }

    #[test]
    fn the_bare_directories_get_a_label() {
        let data = tempfile::tempdir().unwrap();
        let text = format!("walk failed at {}", data.path().join("datasets").display());

        assert_eq!(
            redactor(data.path()).redact(&text),
            "walk failed at <datasets>"
        );
    }

    /// The filesystem root trims to an empty needle, which would match between every character.
    #[test]
    fn a_root_data_directory_leaves_the_text_readable() {
        let root = Path::new("/");
        let text = "Schema error: a/b is not a column";

        assert_eq!(PathRedactor::new(root, root).redact(text), text);
    }

    #[test]
    fn a_text_without_data_paths_is_unchanged() {
        let data = tempfile::tempdir().unwrap();
        let text = "Schema error: No field named nope";

        assert_eq!(redactor(data.path()).redact(text), text);
    }

    #[tokio::test]
    async fn the_middleware_rewrites_an_error_body_and_leaves_a_success_alone() {
        let data = tempfile::tempdir().unwrap();
        let path = data.path().join("datasets").join("grid.zarr");
        let error_body = format!("Unable to open file {}", path.display());
        let ok_body = error_body.clone();
        let router = Router::new()
            .route(
                "/error",
                get(move || async move { (StatusCode::BAD_REQUEST, error_body) }),
            )
            .route("/ok", get(move || async move { ok_body }))
            .layer(::axum::middleware::from_fn_with_state(
                Arc::new(redactor(data.path())),
                redact_error_paths,
            ));

        let body = |response: Response| async move {
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            String::from_utf8(bytes.to_vec()).unwrap()
        };
        let error = router
            .clone()
            .oneshot(Request::get("/error").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(error.status(), StatusCode::BAD_REQUEST);
        assert_eq!(body(error).await, "Unable to open file grid.zarr");

        let ok = router
            .oneshot(Request::get("/ok").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert!(body(ok).await.contains(&data.path().display().to_string()));
    }

    /// The status and the body text of the answer of `router` to a GET of `/error`.
    async fn error_text(router: Router) -> (StatusCode, String) {
        let response = router
            .oneshot(Request::get("/error").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8(bytes.to_vec()).unwrap())
    }

    /// A 400 with the JSON string `message`.
    async fn json_error(State(message): State<Arc<String>>) -> (StatusCode, ::axum::Json<String>) {
        (
            StatusCode::BAD_REQUEST,
            ::axum::Json(message.as_ref().clone()),
        )
    }

    /// A 500 with the text `message`.
    async fn text_error(State(message): State<Arc<String>>) -> (StatusCode, String) {
        (StatusCode::INTERNAL_SERVER_ERROR, message.as_ref().clone())
    }

    /// A router that answers `/error` with `handler`, behind the middleware for `data_dir`.
    fn error_router<H, T>(data_dir: &Path, handler: H, message: String) -> Router
    where
        H: ::axum::handler::Handler<T, Arc<String>>,
        T: 'static,
    {
        Router::new()
            .route("/error", get(handler))
            .with_state(Arc::new(message))
            .layer(::axum::middleware::from_fn_with_state(
                Arc::new(redactor(data_dir)),
                redact_error_paths,
            ))
    }

    /// A message longer than the limit, with `unit` repeated after its start.
    fn long_message(unit: &str) -> String {
        let mut message = String::from("No field named nope. Valid fields are ");
        while message.len() < 2 * MAX_ERROR_BODY_BYTES {
            message.push_str(unit);
        }
        message
    }

    /// A long JSON error keeps its start, gets the mark and stays one JSON string.
    #[tokio::test]
    async fn a_long_json_error_body_is_shortened_and_stays_valid_json() {
        let data = tempfile::tempdir().unwrap();
        // Each unit puts another JSON escape or character width at the cut.
        for unit in ["\"column_name\", ", "\\", "\u{1}", "é", "a\u{1}\\é"] {
            let router = error_router(data.path(), json_error, long_message(unit));

            let (status, body) = error_text(router).await;

            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(
                body.len() <= MAX_ERROR_BODY_BYTES,
                "{unit:?}: {}",
                body.len()
            );
            let message: String = match serde_json::from_str(&body) {
                Ok(message) => message,
                Err(error) => panic!("{unit:?}: not a JSON string: {error}"),
            };
            assert!(message.starts_with("No field named nope."), "{unit:?}");
            assert!(message.ends_with(TRUNCATED), "{unit:?}");
        }
    }

    /// A long text error keeps its start and gets the mark.
    #[tokio::test]
    async fn a_long_text_error_body_is_shortened() {
        let data = tempfile::tempdir().unwrap();
        let router = error_router(data.path(), text_error, long_message("é"));

        let (status, body) = error_text(router).await;

        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(body.len() <= MAX_ERROR_BODY_BYTES, "{}", body.len());
        assert!(body.starts_with("No field named nope."));
        assert!(body.ends_with(TRUNCATED));
    }

    /// A data path that the limit cuts in two does not show its first part.
    #[tokio::test]
    async fn a_data_path_at_the_cut_stays_private() {
        let data = tempfile::tempdir().unwrap();
        let path = data.path().join("datasets").join("grid.zarr");
        let path = path.display().to_string();
        // The path as the JSON body holds it, without the quotes.
        let escaped = serde_json::to_string(&path).unwrap();
        let escaped = &escaped[1..escaped.len() - 1];
        let half = escaped.len() / 2;
        // The opening quote is the first byte, so the limit cuts the path in its middle.
        let mut message = "x".repeat(MAX_ERROR_BODY_BYTES - 1 - half);
        message.push_str(&path);
        message.push_str(&"y".repeat(1024));

        let (_, body) = error_text(error_router(data.path(), json_error, message)).await;

        assert!(
            !body.contains(&escaped[..8]),
            "a part of the data path leaks"
        );
        assert!(body.ends_with(&format!("{TRUNCATED}\"")));
    }
}
