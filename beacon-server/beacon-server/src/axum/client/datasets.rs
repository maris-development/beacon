//! Dataset discovery endpoints backed by the runtime's dataset listing.

use std::sync::Arc;

use ::axum::{
    extract::{Query, State},
    http::StatusCode,
    Extension, Json,
};
use crate::api::DatasetInfo;
use beacon_auth::AuthIdentity;
use beacon_datafusion_ext::read_access::URL_SCHEME_REFUSED;
use crate::server::{catalog, Server};
use utoipa::{IntoParams, ToSchema};

/// Pagination and filter parameters shared by the dataset listing endpoints.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, ToSchema, IntoParams)]
pub struct ListDatasetsQuery {
    /// Optional glob pattern to filter dataset paths (e.g. `argo/**/*.parquet`).
    pub pattern: Option<String>,
    /// Maximum number of entries to return.
    pub limit: Option<usize>,
    /// Number of entries to skip before returning results.
    pub offset: Option<usize>,
}

/// Lists dataset file paths matching the optional glob pattern.
///
/// Deprecated in favour of [`list_datasets`], which returns full
/// [`DatasetInfo`] entries.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "datasets",
    get, 
    path = "/api/datasets", 
    params(ListDatasetsQuery),
    responses(
        (status = 200, description = "List of dataset file paths", body = Vec<String>),
        (status = 403, description = "The pattern has a URL scheme and the caller is not a super-user"),
        (status = 500, description = "Failed to list datasets"),
    ),
    security(
        (),
        ("basic-auth" = []),
        ("bearer" = [])
    )
)]
#[deprecated = "Use /api/list-datasets instead"]
pub(crate) async fn datasets(
    State(state): State<Arc<Server>>,
    Extension(identity): Extension<AuthIdentity>,
    Query(query): Query<ListDatasetsQuery>,
) -> Result<Json<Vec<String>>, (StatusCode, String)> {
    let result =
        catalog::list_datasets(&state, query.pattern, query.offset, query.limit, identity).await;

    result
        .map(|datasets| Json(datasets.into_iter().map(|d| d.file_path).collect()))
        .map_err(listing_error)
}

/// Lists dataset metadata (path plus detected file format) matching the optional glob pattern.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "datasets",
    get,
    path = "/api/list-datasets",
    params(ListDatasetsQuery),
    responses(
        (status = 200, description = "List of datasets including interpreted file format", body = Vec<DatasetInfo>),
        (status = 403, description = "The pattern has a URL scheme and the caller is not a super-user"),
        (status = 500, description = "Failed to list datasets"),
    ),
    security(
        (),
        ("basic-auth" = []),
        ("bearer" = [])
    )
)]
pub(crate) async fn list_datasets(
    State(state): State<Arc<Server>>,
    Extension(identity): Extension<AuthIdentity>,
    Query(query): Query<ListDatasetsQuery>,
) -> Result<Json<Vec<DatasetInfo>>, (StatusCode, String)> {
    let result =
        catalog::list_datasets(&state, query.pattern, query.offset, query.limit, identity).await;

    result.map(Json).map_err(listing_error)
}

/// The response for a failed listing: 403 with the gate text for a refused URL scheme, else 500.
fn listing_error(err: anyhow::Error) -> (StatusCode, String) {
    let status = super::query_error_status(&err, StatusCode::INTERNAL_SERVER_ERROR);
    if status == StatusCode::FORBIDDEN {
        return (StatusCode::FORBIDDEN, URL_SCHEME_REFUSED.to_string());
    }
    tracing::error!("Error listing datasets: {:?}", err);
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "Error listing datasets".to_string(),
    )
}

/// Query parameters for [`list_dataset_schema`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, ToSchema, IntoParams)]
pub struct ListDatasetSchemaQuery {
    /// Datasets-store-relative path of the file to inspect.
    pub file: String,
}

/// Returns the Arrow schema that would be produced when reading the given dataset file.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "datasets",
    get, 
    path = "/api/dataset-schema",
    params(ListDatasetSchemaQuery),
    responses(
        (status = 200, description = "The Arrow schema produced when reading the dataset", body = Object),
        (status = 400, description = "No reader for the file, or the reader failed on it; the body gives the reason"),
        (status = 403, description = "The file has a URL scheme and the caller is not a super-user"),
        (status = 404, description = "No dataset matches the path"),
    ),
    security(
        (),
        ("basic-auth" = []),
        ("bearer" = [])
    )
)]
pub(crate) async fn list_dataset_schema(
    State(state): State<Arc<Server>>,
    Extension(identity): Extension<AuthIdentity>,
    Query(query): Query<ListDatasetSchemaQuery>,
) -> Result<Json<arrow::datatypes::SchemaRef>, (StatusCode, String)> {
    let result = catalog::dataset_schema(&state, &query.file, identity).await;

    match result {
        Ok(schema) => Ok(Json(schema)),
        Err(err) => {
            tracing::warn!("Error listing dataset schema: {err}");
            let status = match &err {
                catalog::DatasetSchemaError::NotFound(_) => StatusCode::NOT_FOUND,
                catalog::DatasetSchemaError::NoReader(_) => StatusCode::BAD_REQUEST,
                catalog::DatasetSchemaError::Read(read) => {
                    super::query_error_status(read, StatusCode::BAD_REQUEST)
                }
            };
            Err((status, err.to_string()))
        }
    }
}

/// Returns the total number of datasets known to the runtime.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "datasets",
    get,
    path = "/api/total-datasets",
    responses(
        (status = 200, description = "Total number of datasets available", body = usize),
        (status = 500, description = "Failed to count datasets"),
    ),
    security(
        (),
        ("basic-auth" = []),
        ("bearer" = [])
    )
)]
pub(crate) async fn total_datasets(
    State(state): State<Arc<Server>>,
    Extension(identity): Extension<AuthIdentity>,
) -> Result<Json<usize>, (StatusCode, String)> {
    let result = catalog::list_datasets(&state, None, None, None, identity)
        .await
        .map(|datasets| datasets.len());

    match result {
        Ok(total_datasets) => Ok(Json(total_datasets)),
        Err(err) => {
            tracing::error!("Error reading total datasets: {:?}", err);
            Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "Error reading total datasets".to_string(),
            ))
        }
    }
}