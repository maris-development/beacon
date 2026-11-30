//! Over HTTP, only a super-user can give a `read_*` function a path with a URL scheme.
//!
//! The gate applies with enforcement off, and a refused call opens no connection.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ::axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use beacon_server::axum::setup_router;
use common::{TestServer, basic, config, server_with, test_server, unique};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

const GATE: &str = "permission denied: only a super-user can read by URL scheme; use a path relative to the datasets store";

/// The gate text as the JSON string that the query endpoints answer.
fn gate_json() -> String {
    serde_json::to_string(GATE).unwrap()
}

/// An HTTP listener on `127.0.0.1` that counts connections and answers each request with 404.
async fn counting_listener() -> (u16, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buffer = [0u8; 4096];
                let _ = socket.read(&mut buffer).await;
                let _ = socket
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (port, accepted)
}

async fn router() -> (TestServer, Router, String) {
    router_for(test_server().await)
}

fn router_for(ts: TestServer) -> (TestServer, Router, String) {
    let config = ts.server.config().clone();
    let router = setup_router(ts.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    (ts, router, admin)
}

/// Posts `sql` to `/api/query` and returns the response body as text.
async fn query(router: &Router, sql: &str, auth: Option<&str>) -> String {
    query_with_status(router, sql, auth).await.1
}

/// Posts `sql` to `/api/query` and returns the status and the response body as text.
async fn query_with_status(router: &Router, sql: &str, auth: Option<&str>) -> (StatusCode, String) {
    let mut request = Request::builder()
        .method("POST")
        .uri("/api/query")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(auth) = auth {
        request = request.header(header::AUTHORIZATION, auth);
    }
    let body = serde_json::json!({ "sql": sql }).to_string();
    let response = router
        .clone()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_read_by_http_opens_no_connection() {
    let (_ts, router, _admin) = router().await;
    let (port, accepted) = counting_listener().await;

    let sql = format!("SELECT * FROM read_csv('http://127.0.0.1:{port}/a.csv')");
    let (status, body) = query_with_status(&router, &sql, None).await;

    assert_eq!(body, gate_json());
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_read_by_s3_is_refused() {
    let (_ts, router, _admin) = router().await;

    let (status, body) = query_with_status(
        &router,
        "SELECT * FROM read_parquet('s3://any-bucket/a.parquet')",
        None,
    )
    .await;

    assert_eq!(body, gate_json());
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_endpoints_refuse_a_read_by_scheme_with_403() {
    let (_ts, router, _admin) = router().await;
    for uri in ["/api/explain-query", "/api/explain-analyze-query"] {
        let body = serde_json::json!({
            "sql": "SELECT * FROM read_parquet('s3://any-bucket/a.parquet')"
        })
        .to_string();
        let request = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8_lossy(&bytes);
        assert_eq!(body, gate_json(), "{uri}");
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
    }
}

/// Points `s3://probe` at the counting listener, with no signature and plain HTTP.
async fn probe_secret(router: &Router, admin: &str, port: u16) {
    let sql = format!(
        "CREATE SECRET probe (TYPE S3, SCOPE 's3://probe', ENDPOINT 'http://127.0.0.1:{port}', REGION 'us-east-1', ALLOW_HTTP 'true', SKIP_SIGNATURE 'true')"
    );
    let body = query(router, &sql, Some(admin)).await;
    assert!(!body.contains("error"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_read_of_a_reachable_bucket_opens_no_connection() {
    let (_ts, router, admin) = router().await;
    let (port, accepted) = counting_listener().await;
    probe_secret(&router, &admin, port).await;

    let body = query(
        &router,
        "SELECT * FROM read_parquet('s3://probe/a.parquet')",
        None,
    )
    .await;

    assert_eq!(body, gate_json());
    assert_eq!(accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_super_user_read_by_scheme_passes_the_gate() {
    let (_ts, router, admin) = router().await;
    let (port, accepted) = counting_listener().await;
    probe_secret(&router, &admin, port).await;

    let body = query(
        &router,
        "SELECT * FROM read_parquet('s3://probe/a.parquet')",
        Some(&admin),
    )
    .await;
    assert!(!body.contains(GATE), "{body}");
    assert!(accepted.load(Ordering::SeqCst) >= 1, "{body}");

    let sql = format!("SELECT * FROM read_csv('http://127.0.0.1:{port}/a.csv')");
    let body = query(&router, &sql, Some(&admin)).await;
    assert!(!body.contains(GATE), "{body}");
}

/// Sends a GET to `uri` and returns the status and the response body as text.
async fn get(router: &Router, uri: &str, auth: Option<&str>) -> (StatusCode, String) {
    let mut request = Request::builder().method("GET").uri(uri);
    if let Some(auth) = auth {
        request = request.header(header::AUTHORIZATION, auth);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// A server with enforcement on and a user whose role has a path grant on `obs/**`.
async fn enforced_with_path_grant() -> (TestServer, Router, String, String) {
    let (ts, router, admin) = router_for(server_with(config(true)).await);
    let role = unique("obsreader");
    let user = unique("obsuser");
    for sql in [
        format!("CREATE ROLE {role}"),
        format!("CREATE USER {user} WITH PASSWORD 'pw'"),
        format!("GRANT ROLE {role} TO USER {user}"),
        format!("GRANT SELECT ON PATH 'obs/**' TO ROLE {role}"),
    ] {
        let body = query(&router, &sql, Some(&admin)).await;
        assert!(!body.contains("error"), "{sql}: {body}");
    }
    (ts, router, admin, basic(&user, "pw"))
}

#[tokio::test(flavor = "multi_thread")]
async fn catalog_endpoints_refuse_a_scheme_for_a_path_grant() {
    let (_ts, router, admin, user) = enforced_with_path_grant().await;
    let (port, accepted) = counting_listener().await;
    probe_secret(&router, &admin, port).await;

    for uri in [
        "/api/list-datasets?pattern=s3://probe/**",
        "/api/datasets?pattern=s3://probe/**",
        "/api/dataset-schema?file=s3://probe/obs/x.parquet",
    ] {
        let (status, body) = get(&router, uri, Some(&user)).await;
        assert_eq!(accepted.load(Ordering::SeqCst), 0, "{uri}: {body}");
        assert_eq!(body, GATE, "{uri}");
        assert_eq!(status, StatusCode::FORBIDDEN, "{uri}: {body}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_path_grant_does_not_reach_another_bucket() {
    let (_ts, router, admin, user) = enforced_with_path_grant().await;
    let (port, accepted) = counting_listener().await;
    probe_secret(&router, &admin, port).await;

    let (status, body) = query_with_status(
        &router,
        "SELECT * FROM read_parquet('s3://probe/obs/x.parquet')",
        Some(&user),
    )
    .await;

    assert_eq!(body, gate_json());
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_listing_by_scheme_opens_no_connection() {
    let (_ts, router, admin) = router().await;
    let (port, accepted) = counting_listener().await;
    probe_secret(&router, &admin, port).await;

    let (status, body) = get(&router, "/api/list-datasets?pattern=s3://probe/**", None).await;

    assert_eq!(accepted.load(Ordering::SeqCst), 0, "{body}");
    assert_eq!(body, GATE);
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_super_user_listing_by_scheme_passes_the_gate() {
    let (_ts, router, admin) = router().await;
    let (port, accepted) = counting_listener().await;
    probe_secret(&router, &admin, port).await;

    let (_, body) = get(
        &router,
        "/api/list-datasets?pattern=s3://probe/**",
        Some(&admin),
    )
    .await;

    assert!(!body.contains(GATE), "{body}");
    assert!(accepted.load(Ordering::SeqCst) >= 1, "{body}");
}
