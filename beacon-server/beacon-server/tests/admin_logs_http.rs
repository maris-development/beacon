//! HTTP tests for the admin route that reads the server log (`/api/admin/logs`), driven
//! through the real router.

use crate::common;

use ::axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use common::{basic, config};
use serde_json::{json, Value};
use tower::ServiceExt;
use tracing_subscriber::layer::SubscriberExt;

use beacon_server::axum::setup_router;

async fn get(router: &Router, uri: &str, auth: Option<&str>) -> (StatusCode, Vec<u8>) {
    let mut request = Request::builder().uri(uri);
    if let Some(auth) = auth {
        request = request.header(header::AUTHORIZATION, auth);
    }
    let request = request.body(Body::empty()).unwrap();
    let res = router.clone().oneshot(request).await.unwrap();
    let status = res.status();
    let body = to_bytes(res.into_body(), usize::MAX).await.unwrap();
    (status, body.to_vec())
}

async fn lines(router: &Router, uri: &str, admin: &str) -> Vec<Value> {
    let (status, body) = get(router, uri, Some(admin)).await;
    assert_eq!(status, StatusCode::OK);
    serde_json::from_slice(&body).expect("a JSON array")
}

// The router runs on the thread of the test, so the subscriber of the test gets its lines.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_admin_reads_the_log() {
    let harness = common::server_with(config(false)).await;
    let cfg = harness.server.config().clone();
    let router = setup_router(harness.server.clone(), cfg.clone()).unwrap();
    let admin = basic(&cfg.admin.username, &cfg.admin.password);
    let subscriber = tracing_subscriber::registry().with(harness.server.logs().layer());
    let _guard = tracing::subscriber::set_default(subscriber);

    tracing::warn!(target: "test_log", rows = 7, "first");
    tracing::info!(target: "test_log", "second");

    let found = lines(&router, "/api/admin/logs?search=test_log", &admin).await;
    assert_eq!(found.len(), 2);
    assert_eq!(found[0]["message"], "second");
    assert_eq!(found[1]["level"], "warn");
    assert_eq!(found[1]["fields"], json!({"rows": 7}));
    let found = lines(
        &router,
        "/api/admin/logs?search=test_log&level=warn",
        &admin,
    )
    .await;
    assert_eq!(found.len(), 1);
    let found = lines(
        &router,
        "/admin/api/admin/logs?search=test_log&limit=1",
        &admin,
    )
    .await;
    assert_eq!(found[0]["message"], "second");

    // The router logs other requests, but not the requests for the log.
    let (status, _) = get(&router, "/api/info", Some(&admin)).await;
    assert_eq!(status, StatusCode::OK);
    let found = lines(&router, "/api/admin/logs?search=api/", &admin).await;
    assert_eq!(found.len(), 2, "{found:?}");
    assert_eq!(found[0]["message"], "Response completed");
    assert_eq!(found[1]["fields"]["path"], "/api/info");
    let quiet = "/api/admin/logs?search=api/&requests=false";
    assert!(lines(&router, quiet, &admin).await.is_empty());

    let (status, _) = get(&router, "/api/admin/logs?level=loud", Some(&admin)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_an_admin_reads_the_log() {
    let harness = common::server_with(config(false)).await;
    let cfg = harness.server.config().clone();
    let router = setup_router(harness.server.clone(), cfg).unwrap();
    for auth in [None, Some(basic("nobody", "wrong"))] {
        let (status, _) = get(&router, "/api/admin/logs", auth.as_deref()).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
}
