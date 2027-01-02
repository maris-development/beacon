//! Admin endpoint that reads the newest log lines of the server.

use std::sync::Arc;

use ::axum::{
    extract::{Query, State},
    http::StatusCode,
    Json,
};
use utoipa::IntoParams;

use crate::api::LogLineView;
use crate::server::logs::{LogFilter, MAX_LINES};
use crate::server::Server;

const DEFAULT_LIMIT: usize = 200;

/// Which log lines to return.
#[derive(Debug, serde::Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct LogParams {
    /// The least important level: `error`, `warn`, `info`, `debug` or `trace` (default).
    level: Option<String>,
    /// A text in the message, the module, a field or a span field. Case does not matter.
    search: Option<String>,
    /// `false` leaves out the lines of HTTP requests that did not fail. The default is `true`.
    requests: Option<bool>,
    /// The most lines to return. The default is 200 and the maximum is 10000.
    limit: Option<usize>,
}

/// Returns the newest log lines of the server, newest first.
///
/// The server keeps the newest 10000 lines in memory, and fewer when the lines are long. A
/// restart clears them. The requests for this endpoint are not in the list.
// No `instrument` here: a search text can be private.
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/logs",
    params(LogParams),
    responses(
        (status = 200, description = "The newest log lines, newest first", body = Vec<LogLineView>),
        (status = 400, description = "A parameter is not valid")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn list_logs(
    State(state): State<Arc<Server>>,
    Query(params): Query<LogParams>,
) -> Result<Json<Vec<LogLineView>>, (StatusCode, String)> {
    let level = match params.level.as_deref().unwrap_or("trace") {
        "error" => tracing::Level::ERROR,
        "warn" => tracing::Level::WARN,
        "info" => tracing::Level::INFO,
        "debug" => tracing::Level::DEBUG,
        "trace" => tracing::Level::TRACE,
        other => {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("invalid level `{other}`: use error, warn, info, debug or trace"),
            ))
        }
    };
    let lines = state.logs().read(&LogFilter {
        level,
        search: params.search.unwrap_or_default(),
        requests: params.requests.unwrap_or(true),
        limit: params.limit.unwrap_or(DEFAULT_LIMIT).min(MAX_LINES),
    });
    let mut views = Vec::with_capacity(lines.len());
    for line in &lines {
        views.push(LogLineView::from(line.as_ref()));
    }
    Ok(Json(views))
}
