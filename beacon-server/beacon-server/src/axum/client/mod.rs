//! Public client-facing HTTP endpoints.

use std::sync::Arc;

use ::axum::Router;
use crate::server::Server;
use utoipa::OpenApi;
use utoipa_axum::{router::OpenApiRouter, routes};

mod datasets;
mod functions;
mod info;
mod query;
mod tables;

use crate::axum::security::SecurityAddon;

/// OpenAPI document marker for the client surface.
#[derive(utoipa::OpenApi)]
#[openapi(
    modifiers(&SecurityAddon),
    tags(
        (name = "query", description = "Execute and validate queries."),
        (name = "datasets", description = "Discover dataset files in the datasets store and inspect their schemas."),
        (name = "tables", description = "List registered tables and inspect their schemas."),
        (name = "functions", description = "Browse the scalar, aggregate, and window functions available in queries."),
        (name = "system", description = "Beacon runtime version and host information.")
    )
)]
pub struct ClientApiDoc;

/// Builds the client router and returns the generated OpenAPI document alongside it.
///
/// The `resolve_identity` middleware (which resolves the caller's `AuthIdentity` into the request
/// extensions) is attached by `setup_router`, where the runtime is available as middleware state.
#[allow(deprecated)]
pub(crate) fn setup_client_router() -> (Router<Arc<Server>>, utoipa::openapi::OpenApi) {
    OpenApiRouter::with_openapi(ClientApiDoc::openapi())
        .routes(routes!(query::query))
        .routes(routes!(query::parse_query))
        .routes(routes!(query::query_metrics))
        .routes(routes!(query::explain_query))
        .routes(routes!(query::explain_analyze_query))
        .routes(routes!(query::available_columns))
        .routes(routes!(datasets::datasets))
        .routes(routes!(datasets::list_datasets))
        .routes(routes!(datasets::list_dataset_schema))
        .routes(routes!(datasets::total_datasets))
        .routes(routes!(tables::list_tables))
        .routes(routes!(tables::list_catalogs))
        .routes(routes!(tables::list_tables_with_schema))
        .routes(routes!(tables::default_table))
        .routes(routes!(tables::list_table_schema))
        .routes(routes!(tables::list_table_extensions))
        .routes(routes!(tables::default_table_schema))
        .routes(routes!(functions::list_functions))
        .routes(routes!(functions::list_table_functions))
        .routes(routes!(info::system_info))
        .split_for_parts()
}

/// The answer for an error whose chain holds a URL scheme refusal: 403 with the body
/// [`URL_SCHEME_REFUSED`](beacon_datafusion_ext::read_access::URL_SCHEME_REFUSED). `None` for
/// other errors.
pub(crate) fn url_scheme_refusal(
    err: &(dyn std::error::Error + 'static),
) -> Option<(::axum::http::StatusCode, String)> {
    beacon_datafusion_ext::read_access::is_url_scheme_refused(err).then(|| {
        (
            ::axum::http::StatusCode::FORBIDDEN,
            beacon_datafusion_ext::read_access::URL_SCHEME_REFUSED.to_string(),
        )
    })
}

/// The error answer of a query endpoint.
pub(crate) struct ClientError(::axum::response::Response);

impl ::axum::response::IntoResponse for ClientError {
    fn into_response(self) -> ::axum::response::Response {
        self.0
    }
}

impl<B: ::axum::response::IntoResponse> From<(::axum::http::StatusCode, B)> for ClientError {
    fn from(answer: (::axum::http::StatusCode, B)) -> Self {
        Self(::axum::response::IntoResponse::into_response(answer))
    }
}

/// The answer for a failed query: 403 for a URL scheme refusal, else 400. The body is the error
/// text as a JSON string in both cases.
pub(crate) fn query_error(err: &(dyn std::error::Error + 'static)) -> ClientError {
    match url_scheme_refusal(err) {
        // Query endpoints answer every error as a JSON string.
        Some((status, text)) => (status, ::axum::Json(text)).into(),
        None => (
            ::axum::http::StatusCode::BAD_REQUEST,
            ::axum::Json(err.to_string()),
        )
            .into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use ::axum::{body::to_bytes, http::StatusCode, response::IntoResponse};
    use beacon_datafusion_ext::read_access::{UrlSchemeRefused, URL_SCHEME_REFUSED};
    use datafusion::error::DataFusionError;

    async fn answer(error: ClientError) -> (StatusCode, String) {
        let response = error.into_response();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, String::from_utf8_lossy(&bytes).into_owned())
    }

    #[tokio::test]
    async fn a_refused_url_scheme_answers_403_with_the_refusal_as_json() {
        let stream_error = DataFusionError::from(UrlSchemeRefused);
        let wrapped =
            anyhow::Error::new(DataFusionError::from(UrlSchemeRefused)).context("planning");
        for (status, body) in [
            answer(query_error(&stream_error)).await,
            answer(query_error(&*wrapped)).await,
        ] {
            assert_eq!(status, StatusCode::FORBIDDEN);
            assert_eq!(body, serde_json::to_string(URL_SCHEME_REFUSED).unwrap());
        }
    }

    #[tokio::test]
    async fn another_query_error_answers_400_with_json_text() {
        let error = DataFusionError::Plan("no table".to_string());
        let (status, body) = answer(query_error(&error)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, serde_json::to_string(&error.to_string()).unwrap());
    }

    /// The client OpenAPI document assembles without panicking and surfaces the
    /// structured query schema tree (which uses untagged enums and `flatten`).
    /// This guards the `request_body = Query` wiring and the un-hidden output
    /// formats against regressions.
    #[test]
    fn client_openapi_includes_query_schema() {
        #[allow(deprecated)]
        let (_router, openapi) = setup_client_router();
        let spec: serde_json::Value =
            serde_json::to_value(&openapi).expect("openapi serializes to JSON");

        // The structured query body and its nested types are registered as
        // component schemas (not merely mentioned in a description or example).
        let schemas = spec
            .pointer("/components/schemas")
            .and_then(|s| s.as_object())
            .expect("components.schemas object");
        for schema in ["Query", "QueryBody", "Filter", "Select", "OutputFormat"] {
            assert!(
                schemas.contains_key(schema),
                "expected `{schema}` in components.schemas"
            );
        }

        // The /api/query request body references the real Query schema rather
        // than an opaque object.
        let request_ref = spec.pointer(
            "/paths/~1api~1query/post/requestBody/content/application~1json/schema/$ref",
        );
        assert_eq!(
            request_ref.and_then(|r| r.as_str()),
            Some("#/components/schemas/Query"),
            "expected /api/query requestBody to $ref the Query schema"
        );
    }
}
