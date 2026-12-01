//! Axum-specific authentication middleware backed by the runtime's auth context.
//!
//! Credential validation is delegated to the runtime; these helpers only parse the wire formats
//! (HTTP Basic, Bearer) into a [`Credential`] and resolve the caller's [`AuthIdentity`](beacon_auth::AuthIdentity).

use std::sync::Arc;

use ::axum::{
    extract::{Request, State},
    http::{HeaderMap, StatusCode},
    middleware::Next,
    response::Response,
};
use crate::server::Server;
use beacon_auth::Credential;
use beacon_core::plan_validator::PlanValidator;
use beacon_datafusion_ext::read_access::scope_url_schemes;

use crate::auth::{parse_basic_auth_credentials, parse_bearer_token};

/// Parses an `Authorization` header value into a [`Credential`].
///
/// Supports HTTP Basic (`Basic <base64>`) and bearer tokens (`Bearer <token>`, e.g. an OIDC JWT).
fn credential_from_header(value: &str) -> Result<Credential, StatusCode> {
    if value.starts_with("Basic ") {
        let (username, password) =
            parse_basic_auth_credentials(value).map_err(|_| StatusCode::UNAUTHORIZED)?;
        Ok(Credential::basic(username, password))
    } else if let Ok(token) = parse_bearer_token(value) {
        Ok(Credential::bearer(token.to_string()))
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

/// The identity of the caller of a request.
///
/// Credentials present → authenticate (401 on invalid). No credentials → the anonymous user, or a
/// 401 when anonymous access is disabled: without enforcement a role-less caller reads everything.
async fn caller_identity(
    server: &Server,
    headers: &HeaderMap,
) -> Result<beacon_auth::AuthIdentity, StatusCode> {
    match headers.get("Authorization") {
        Some(value) => {
            let auth_str = value.to_str().map_err(|_| StatusCode::UNAUTHORIZED)?;
            let credential = credential_from_header(auth_str)?;
            server
                .authenticate(&credential)
                .await
                .map_err(|_| StatusCode::UNAUTHORIZED)
        }
        None => server
            .authenticate_anonymous()
            .await
            .map_err(|_| StatusCode::UNAUTHORIZED),
    }
}

/// Resolves the caller's [`AuthIdentity`](beacon_auth::AuthIdentity) for client routes and stores it in request extensions.
///
/// It also stores the validator of the caller, as `Arc<dyn PlanValidator>`. A transport that
/// knows no identity, such as DAP, reads only the validator.
pub(super) async fn resolve_identity(
    State(server): State<Arc<Server>>,
    headers: HeaderMap,
    mut request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let identity = caller_identity(&server, &headers).await?;

    request
        .extensions_mut()
        .insert(server.validator(identity.clone()));
    request.extensions_mut().insert(identity);
    Ok(scope_url_schemes_of_caller(request, next).await)
}

/// Runs the request with the URL scheme permission of the validator in its extensions.
///
/// A request with no validator runs with schemes refused, so the server fails closed. The
/// identity middlewares call it again after they store the validator of the caller.
pub(super) async fn scope_url_schemes_of_caller(request: Request, next: Next) -> Response {
    let allowed = request
        .extensions()
        .get::<Arc<dyn PlanValidator>>()
        .is_some_and(|validator| validator.allows_url_schemes());
    scope_url_schemes(allowed, next.run(request)).await
}

/// Stores the validator of the caller for a read-only transport, such as MCP.
///
/// The validator never has super-user rights, so it refuses DDL and DML for each caller. The
/// roles of the caller stay, so the read grants still apply.
pub(super) async fn resolve_read_only_caller(
    State(server): State<Arc<Server>>,
    headers: HeaderMap,
    mut request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let mut identity = caller_identity(&server, &headers).await?;
    identity.is_super_user = false;

    request.extensions_mut().insert(server.validator(identity));
    Ok(scope_url_schemes_of_caller(request, next).await)
}

/// Axum middleware that rejects requests without valid super-user credentials (admin routes).
///
/// The runtime is the router state, so the middleware can resolve credentials against the auth
/// context. Missing/invalid credentials → 401; a valid but non-super-user principal → 403.
pub(super) async fn basic_auth(
    State(runtime): State<Arc<Server>>,
    headers: HeaderMap,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let auth_header = headers
        .get("Authorization")
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let auth_str = auth_header.to_str().map_err(|_| StatusCode::UNAUTHORIZED)?;
    let credential = credential_from_header(auth_str)?;

    let identity = runtime
        .authenticate(&credential)
        .await
        .map_err(|_| StatusCode::UNAUTHORIZED)?;

    if identity.is_super_user {
        Ok(next.run(request).await)
    } else {
        Err(StatusCode::FORBIDDEN)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{engine::general_purpose, Engine as _};

    fn basic_header(username: &str, password: &str) -> String {
        format!(
            "Basic {}",
            general_purpose::STANDARD.encode(format!("{username}:{password}"))
        )
    }

    #[test]
    fn parses_basic_credentials() {
        let credential = credential_from_header(&basic_header("alice", "secret")).unwrap();
        match credential {
            Credential::Basic { username, password } => {
                assert_eq!(username, "alice");
                assert_eq!(password, "secret");
            }
            other => panic!("expected basic credential, got {other:?}"),
        }
    }

    #[test]
    fn parses_bearer_token() {
        let credential = credential_from_header("Bearer a.b.c").unwrap();
        match credential {
            Credential::Bearer(token) => assert_eq!(token, "a.b.c"),
            other => panic!("expected bearer credential, got {other:?}"),
        }
    }

    /// What `url_schemes_allowed` gives inside a handler, for a request with `validator`.
    async fn handler_sees(validator: Option<Arc<dyn PlanValidator>>) -> bool {
        use ::axum::{body::Body, routing::get, Router};
        use beacon_datafusion_ext::read_access::url_schemes_allowed;
        use tower::ServiceExt;

        let router = Router::new()
            .route("/", get(|| async { url_schemes_allowed().to_string() }))
            .layer(::axum::middleware::from_fn(scope_url_schemes_of_caller))
            .layer(::axum::middleware::from_fn(
                move |mut request: Request, next: Next| {
                    let validator = validator.clone();
                    async move {
                        if let Some(validator) = validator {
                            request.extensions_mut().insert(validator);
                        }
                        next.run(request).await
                    }
                },
            ));
        let request = ::axum::http::Request::get("/").body(Body::empty()).unwrap();
        let response = router.oneshot(request).await.unwrap();
        let body = ::axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        body.as_ref() == b"true"
    }

    #[tokio::test]
    async fn a_request_with_no_validator_refuses_url_schemes() {
        assert!(!handler_sees(None).await);
    }

    #[tokio::test]
    async fn an_anonymous_request_refuses_url_schemes_and_a_super_user_permits_them() {
        use beacon_auth::{AuthContext, AuthIdentity, BasicAuthProvider};

        let auth = Arc::new(AuthContext::new(Arc::new(BasicAuthProvider::new())));
        let validator = |identity: AuthIdentity| -> Arc<dyn PlanValidator> {
            Arc::new(crate::auth::RoleValidator::new(
                auth.clone(),
                identity,
                false,
            ))
        };
        assert!(!handler_sees(Some(validator(AuthIdentity::empty()))).await);
        assert!(handler_sees(Some(validator(AuthIdentity::system()))).await);
    }

    #[test]
    fn rejects_unknown_scheme_and_empty_bearer() {
        assert_eq!(
            credential_from_header("Digest xyz").unwrap_err(),
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            credential_from_header("Bearer ").unwrap_err(),
            StatusCode::UNAUTHORIZED
        );
    }
}
