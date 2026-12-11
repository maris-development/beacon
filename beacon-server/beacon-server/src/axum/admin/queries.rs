//! Admin endpoints that list and cancel the queries that run now.
//!
//! The handlers read the query registry of the runtime. They never run a query,
//! so they answer also when every query worker is busy.

use std::sync::Arc;

use ::axum::{
    extract::{Path, State},
    http::StatusCode,
    Json,
};

use crate::api::RunningQueryView;
use crate::server::Server;

/// Parses the `query_id` path parameter.
fn parse_query_id(query_id: &str) -> Result<uuid::Uuid, (StatusCode, String)> {
    uuid::Uuid::parse_str(query_id)
        .map_err(|_| (StatusCode::BAD_REQUEST, "Invalid UUID format".to_string()))
}

fn not_found() -> (StatusCode, String) {
    (StatusCode::NOT_FOUND, "Query ID not found".to_string())
}

/// Lists the queries that run now, oldest first.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/queries",
    responses((status = 200, description = "The queries that run now", body = Vec<RunningQueryView>)),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn list_queries(State(state): State<Arc<Server>>) -> Json<Vec<RunningQueryView>> {
    let queries = state.runtime().running_queries();
    Json(queries.into_iter().map(RunningQueryView::from).collect())
}

/// Returns one live query, or 404 when the query ended or never existed.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/queries/{query_id}",
    params(("query_id" = String, Path, description = "UUID of a live query")),
    responses(
        (status = 200, description = "The live query", body = RunningQueryView),
        (status = 400, description = "The query id is not a valid UUID"),
        (status = 404, description = "No live query has this id")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn get_query(
    State(state): State<Arc<Server>>,
    Path(query_id): Path<String>,
) -> Result<Json<RunningQueryView>, (StatusCode, String)> {
    let query_id = parse_query_id(&query_id)?;
    state
        .runtime()
        .running_query(query_id)
        .map(|query| Json(query.into()))
        .ok_or_else(not_found)
}

/// Cancels a live query. The query fails with the error "query cancelled".
///
/// The call returns at once. The query stops at its next step, so it can stay
/// in the list for a short time with the state `cancelling`.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    delete,
    path = "/api/admin/queries/{query_id}",
    params(("query_id" = String, Path, description = "UUID of a live query")),
    responses(
        (status = 204, description = "The cancel is sent to the query"),
        (status = 400, description = "The query id is not a valid UUID"),
        (status = 404, description = "No live query has this id")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn cancel_query(
    State(state): State<Arc<Server>>,
    Path(query_id): Path<String>,
) -> Result<StatusCode, (StatusCode, String)> {
    let query_id = parse_query_id(&query_id)?;
    if state.runtime().cancel_query(query_id) {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(not_found())
    }
}
