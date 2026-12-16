//! HTTP tests for the admin routes that list and cancel live queries
//! (`/api/admin/queries`), driven through the real router.

use crate::common;

use std::time::{Duration, Instant};

use ::axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use common::{basic, config};
use serde_json::{json, Value};
use tower::ServiceExt;

use beacon_server::axum::setup_router;

/// About 2e10 join matches: runs for minutes and the join never yields.
const SLOW_COUNT: &str = "SELECT count(*) FROM \
    (SELECT value % 2 AS k FROM generate_series(1, 200000)) a JOIN \
    (SELECT value % 2 AS k FROM generate_series(1, 200000)) b USING (k)";

const DEADLINE: Duration = Duration::from_secs(10);

async fn app() -> (Router, common::TestServer, String) {
    let harness = common::server_with(config(false)).await;
    let cfg = harness.server.config().clone();
    let router = setup_router(harness.server.clone(), cfg.clone()).unwrap();
    let admin = basic(&cfg.admin.username, &cfg.admin.password);
    (router, harness, admin)
}

fn req(method: &str, uri: &str, auth: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(Body::empty()).unwrap()
}

async fn send(router: &Router, request: Request<Body>) -> (StatusCode, Vec<u8>) {
    let res = router.clone().oneshot(request).await.unwrap();
    let status = res.status();
    let body = to_bytes(res.into_body(), usize::MAX).await.unwrap().to_vec();
    (status, body)
}

/// The list of live queries, as the admin gets it.
async fn list(router: &Router, admin: &str) -> Vec<Value> {
    let (status, body) = send(router, req("GET", "/api/admin/queries", Some(admin))).await;
    assert_eq!(status, StatusCode::OK);
    serde_json::from_slice(&body).expect("a JSON array")
}

/// Polls the list until it has `count` queries.
async fn list_of(router: &Router, admin: &str, count: usize) -> Vec<Value> {
    let start = Instant::now();
    loop {
        let queries = list(router, admin).await;
        if queries.len() == count {
            return queries;
        }
        assert!(
            start.elapsed() < DEADLINE,
            "timeout: {count} live queries, got {queries:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_admin_lists_and_cancels_a_live_query() {
    let (router, _harness, admin) = app().await;
    assert!(list(&router, &admin).await.is_empty());

    let query = tokio::spawn({
        let router = router.clone();
        let request = Request::builder()
            .method("POST")
            .uri("/api/query")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, &admin)
            .body(Body::from(json!({ "sql": SLOW_COUNT }).to_string()))
            .unwrap();
        async move { send(&router, request).await }
    });

    let queries = list_of(&router, &admin, 1).await;
    let live = &queries[0];
    let state = live["state"].as_str().unwrap();
    assert!(matches!(state, "planning" | "running"), "{state}");
    assert_eq!(live["username"], common::ADMIN_USERNAME);
    assert_eq!(live["query"]["sql"], SLOW_COUNT);
    let query_id = live["query_id"].as_str().unwrap().to_string();
    assert!(uuid::Uuid::parse_str(&query_id).is_ok(), "{query_id}");
    assert!(live["started_at"].as_str().unwrap().ends_with('Z'));

    let one = format!("/api/admin/queries/{query_id}");
    let (status, body) = send(&router, req("GET", &one, Some(&admin))).await;
    assert_eq!(status, StatusCode::OK);
    let found: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(found["query_id"], query_id.as_str());

    let (status, _) = send(&router, req("DELETE", &one, Some(&admin))).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, body) = tokio::time::timeout(DEADLINE, query)
        .await
        .expect("the cancel ends the query")
        .unwrap();
    // A cancel is not an error of the client, so the status is not 400.
    assert_eq!(status, StatusCode::CONFLICT);
    let message: String = serde_json::from_slice(&body).expect("a JSON string");
    assert_eq!(message, "query cancelled");

    list_of(&router, &admin, 0).await;
    let (status, _) = send(&router, req("DELETE", &one, Some(&admin))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send(&router, req("GET", &one, Some(&admin))).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_id_is_a_400() {
    let (router, _harness, admin) = app().await;
    for method in ["GET", "DELETE"] {
        let request = req(method, "/api/admin/queries/not-a-uuid", Some(&admin));
        let (status, _) = send(&router, request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{method}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_routes_need_the_super_user() {
    let (router, _harness, _admin) = app().await;
    let (status, _) = send(&router, req("GET", "/api/admin/queries", None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let one = format!("/api/admin/queries/{}", uuid::Uuid::new_v4());
    let (status, _) = send(&router, req("DELETE", &one, None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

fn post_query(sql: &str, auth: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/api/query")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, auth)
        .body(Body::from(json!({ "sql": sql }).to_string()))
        .unwrap()
}

/// A stored user that is not the super-user gets no part of the list.
#[tokio::test(flavor = "multi_thread")]
async fn a_user_that_is_not_the_super_user_sees_no_queries() {
    let (router, _harness, admin) = app().await;
    let create = post_query("CREATE USER alice WITH PASSWORD 'pw'", &admin);
    assert_eq!(send(&router, create).await.0, StatusCode::OK);
    let alice = basic("alice", "pw");

    let (status, _) = send(&router, req("GET", "/api/admin/queries", Some(&alice))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let one = format!("/api/admin/queries/{}", uuid::Uuid::new_v4());
    let (status, _) = send(&router, req("GET", &one, Some(&alice))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(&router, req("DELETE", &one, Some(&alice))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let read = post_query("SELECT * FROM beacon.system.running_queries", &alice);
    let (status, body) = send(&router, read).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let message = String::from_utf8_lossy(&body);
    assert!(!message.contains("alice"), "no row reaches the user: {message}");
    let same_read = post_query("SELECT * FROM beacon.system.running_queries", &admin);
    assert_eq!(send(&router, same_read).await.0, StatusCode::OK);
}
