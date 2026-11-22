//! Over HTTP, only a super-user can give a `read_*` function a path with a URL scheme.
//!
//! The gate applies with enforcement off, and a refused call opens no connection.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use ::axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, header},
};
use beacon_server::axum::setup_router;
use common::{TestServer, basic, test_server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

const GATE: &str = "permission denied: only a super-user can read by URL scheme; use a path relative to the datasets store";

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
    let ts = test_server().await;
    let config = ts.server.config().clone();
    let router = setup_router(ts.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    (ts, router, admin)
}

/// Posts `sql` to `/api/query` and returns the response body as text.
async fn query(router: &Router, sql: &str, auth: Option<&str>) -> String {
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
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    String::from_utf8_lossy(&bytes).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_read_by_http_opens_no_connection() {
    let (_ts, router, _admin) = router().await;
    let (port, accepted) = counting_listener().await;

    let sql = format!("SELECT * FROM read_csv('http://127.0.0.1:{port}/a.csv')");
    let body = query(&router, &sql, None).await;

    assert!(body.contains(GATE), "{body}");
    assert_eq!(accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_anonymous_read_by_s3_is_refused() {
    let (_ts, router, _admin) = router().await;

    let body = query(
        &router,
        "SELECT * FROM read_parquet('s3://any-bucket/a.parquet')",
        None,
    )
    .await;

    assert!(body.contains(GATE), "{body}");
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

    assert!(body.contains(GATE), "{body}");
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
