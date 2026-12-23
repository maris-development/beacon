//! HTTP integration tests for the admin endpoints that manage runtime objects
//! (as opposed to dataset files, which `admin_datasets_http` covers), driven
//! through the real router with `tower::ServiceExt::oneshot`:
//! - crawlers (`create` / `list` / `get` / `run` / `drop`),
//! - external tables (`/api/admin/external-tables`),
//! - table definitions (`/api/admin/table-definition`),
//! - table comments (`GET`/`PUT`/`DELETE /api/admin/table-comments/{table}`),
//! - the chunked-upload abort path.
//!
//! Every one of these is super-user-only; the gate is spot-checked here and
//! exhaustively in `auth_http`/`rbac_http`.

use crate::common;

use std::sync::Arc;

use ::axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use common::{basic, config};
use serde_json::{json, Value};
use tower::ServiceExt;

use beacon_server::axum::setup_router;

async fn app(
    config: beacon_server_config::Config,
) -> (Router, common::TestServer, Arc<beacon_server_config::Config>) {
    let harness = common::server_with(config).await;
    let cfg = harness.server.config().clone();
    let router = setup_router(harness.server.clone(), cfg.clone()).unwrap();
    (router, harness, cfg)
}

fn req(method: &str, uri: &str, auth: Option<&str>, body: Body) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(body).unwrap()
}

fn json_req(method: &str, uri: &str, body: Value, auth: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(Body::from(body.to_string())).unwrap()
}

struct Res {
    status: StatusCode,
    body: Vec<u8>,
}

async fn send(router: &Router, request: Request<Body>) -> Res {
    let res = router.clone().oneshot(request).await.unwrap();
    let status = res.status();
    let body = to_bytes(res.into_body(), usize::MAX).await.unwrap().to_vec();
    Res { status, body }
}

fn json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("response should be JSON")
}

fn place_dataset(cfg: &beacon_server_config::Config, rel: &str, contents: &str) {
    let path = cfg.data.datasets.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
}

fn admin(cfg: &beacon_server_config::Config) -> String {
    basic(&cfg.admin.username, &cfg.admin.password)
}

/// Runs a SELECT count over `table` through the public query endpoint and returns
/// the row count reported by decoding the CSV output (avoids parsing Arrow IPC).
async fn count_rows(router: &Router, admin_auth: &str, table: &str) -> i64 {
    let res = send(
        router,
        json_req(
            "POST",
            "/api/query",
            json!({ "sql": format!("SELECT count(*) AS c FROM {table}"), "output": { "format": "csv" } }),
            Some(admin_auth),
        ),
    )
    .await;
    assert_eq!(res.status, StatusCode::OK, "count query should succeed");
    let text = String::from_utf8(res.body).expect("csv");
    // `c\n<n>\n`
    text.lines()
        .nth(1)
        .and_then(|l| l.trim().parse().ok())
        .unwrap_or_else(|| panic!("could not parse count from CSV: {text:?}"))
}

// --------------------------------------------------------------------------
// Crawlers
// --------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn crawler_lifecycle_create_list_get_run_drop() {
    let (router, _lake, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    place_dataset(&cfg, "obs/a.csv", "v,name\n1,a\n2,b\n");
    place_dataset(&cfg, "obs/b.csv", "v,name\n3,c\n");

    // Create.
    let created = send(
        &router,
        json_req(
            "POST",
            "/api/admin/crawlers",
            json!({ "name": "obsc", "target_prefix": "obs/" }),
            Some(&admin),
        ),
    )
    .await;
    assert_eq!(created.status, StatusCode::OK, "crawler should be created");

    // List reflects it, with the bare (unquoted) name.
    let list = json(&send(&router, req("GET", "/api/admin/crawlers", Some(&admin), Body::empty())).await.body);
    let names: Vec<&str> = list
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["obsc"], "the crawler should be listed by its bare name");

    // Get by name.
    let one = send(&router, req("GET", "/api/admin/crawlers/obsc", Some(&admin), Body::empty())).await;
    assert_eq!(one.status, StatusCode::OK);
    assert_eq!(json(&one.body)["target_prefix"], "obs/");

    // Get unknown → 404.
    let missing = send(&router, req("GET", "/api/admin/crawlers/nope", Some(&admin), Body::empty())).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);

    // Run → report.
    let run = send(&router, req("POST", "/api/admin/crawlers/obsc/run", Some(&admin), Body::empty())).await;
    assert_eq!(run.status, StatusCode::OK);
    let report = json(&run.body);
    assert_eq!(report["crawler"], "obsc");
    assert!(
        report["discovered"].as_u64().unwrap() >= 1,
        "the run should discover at least one table, got: {report}"
    );
    let created_tables = report["created"].as_array().unwrap();
    assert!(!created_tables.is_empty(), "the crawl should create a table");
    let table = created_tables[0].as_str().unwrap().to_string();

    // The discovered table is queryable and has all three rows.
    assert_eq!(count_rows(&router, &admin, &table).await, 3);

    // Drop, then it is gone from the listing and running it fails.
    let dropped = send(&router, req("DELETE", "/api/admin/crawlers/obsc", Some(&admin), Body::empty())).await;
    assert_eq!(dropped.status, StatusCode::OK);
    let list = json(&send(&router, req("GET", "/api/admin/crawlers", Some(&admin), Body::empty())).await.body);
    assert!(list.as_array().unwrap().is_empty(), "the crawler should be gone");
    let run_missing = send(&router, req("POST", "/api/admin/crawlers/obsc/run", Some(&admin), Body::empty())).await;
    assert_eq!(run_missing.status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn crawler_endpoints_are_super_user_only() {
    let (router, _lake, _cfg) = app(config(false)).await;

    // No credentials → 401 on both a read and a write.
    assert_eq!(
        send(&router, req("GET", "/api/admin/crawlers", None, Body::empty())).await.status,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send(
            &router,
            json_req(
                "POST",
                "/api/admin/crawlers",
                json!({ "name": "x", "target_prefix": "obs/" }),
                None,
            ),
        )
        .await
        .status,
        StatusCode::UNAUTHORIZED
    );
}

// --------------------------------------------------------------------------
// External tables
// --------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn create_external_table_from_fields() {
    let (router, _lake, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    place_dataset(&cfg, "ext/a.csv", "v\n1\n2\n");
    place_dataset(&cfg, "ext/b.csv", "v\n3\n");

    let created = send(
        &router,
        json_req(
            "POST",
            "/api/admin/external-tables",
            json!({ "name": "ext_obs", "location": "ext/", "file_type": "CSV" }),
            Some(&admin),
        ),
    )
    .await;
    assert_eq!(created.status, StatusCode::OK, "external table should be created");

    // It appears in the catalog and is queryable.
    let tables = json(&send(&router, req("GET", "/api/tables", Some(&admin), Body::empty())).await.body);
    assert!(
        tables.as_array().unwrap().iter().any(|t| t == "ext_obs"),
        "the external table should be listed, got: {tables}"
    );
    assert_eq!(count_rows(&router, &admin, "ext_obs").await, 3);
}

/// The operator cycle over HTTP: drop the startup stand-in, then create an
/// external table under the default-table name. The endpoint that reports the
/// default table then answers with the real one.
#[tokio::test(flavor = "multi_thread")]
async fn an_external_table_takes_the_default_table_name_after_a_drop() {
    let (router, _lake, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    let default_table = cfg.sql.default_table.clone();
    place_dataset(&cfg, "obs/a.csv", "v\n1\n2\n3\n");

    // The stand-in holds the name, and it is empty.
    assert_eq!(count_rows(&router, &admin, r#""default""#).await, 0);
    let dropped = send(
        &router,
        json_req(
            "POST",
            "/api/query",
            json!({ "sql": r#"DROP TABLE "default""# }),
            Some(&admin),
        ),
    )
    .await;
    assert_eq!(
        dropped.status,
        StatusCode::OK,
        "the drop should succeed, got: {}",
        String::from_utf8_lossy(&dropped.body)
    );

    let created = send(
        &router,
        json_req(
            "POST",
            "/api/admin/external-tables",
            json!({ "name": default_table, "location": "obs/", "file_type": "CSV" }),
            Some(&admin),
        ),
    )
    .await;

    assert_eq!(
        created.status,
        StatusCode::OK,
        "the freed name should accept the external table, got: {}",
        String::from_utf8_lossy(&created.body)
    );
    assert_eq!(count_rows(&router, &admin, r#""default""#).await, 3);

    let schema = send(
        &router,
        req(
            "GET",
            "/api/default-table-schema",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(schema.status, StatusCode::OK);
    let body = String::from_utf8_lossy(&schema.body).to_string();
    assert!(
        body.contains("\"v\""),
        "the default-table schema should report the external table's column, got: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn create_external_table_rejects_an_unknown_format() {
    let (router, _lake, cfg) = app(config(false)).await;
    let admin = admin(&cfg);

    // An unknown `STORED AS` format fails registration → 400. (A merely-empty
    // location is accepted lazily, so it is the format, not the path, that is
    // rejected up front.)
    let res = send(
        &router,
        json_req(
            "POST",
            "/api/admin/external-tables",
            json!({ "name": "broken", "location": "ext/", "file_type": "BOGUSFORMAT" }),
            Some(&admin),
        ),
    )
    .await;
    assert_eq!(res.status, StatusCode::BAD_REQUEST);
}

// --------------------------------------------------------------------------
// Table definitions
// --------------------------------------------------------------------------

/// The admin panel reads the statement that created a table. The endpoint is
/// super-user only and answers 404 for an unknown table.
#[tokio::test(flavor = "multi_thread")]
async fn table_definition_returns_the_create_statement() {
    let (router, _lake, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    place_dataset(&cfg, "ext/a.csv", "v\n1\n");

    let created = send(
        &router,
        json_req(
            "POST",
            "/api/admin/external-tables",
            json!({ "name": "defined", "location": "ext/", "file_type": "CSV" }),
            Some(&admin),
        ),
    )
    .await;
    assert_eq!(created.status, StatusCode::OK, "external table should be created");

    let uri = "/api/admin/table-definition?table_name=defined";
    let res = send(&router, req("GET", uri, Some(&admin), Body::empty())).await;
    assert_eq!(res.status, StatusCode::OK);
    let body = json(&res.body);
    assert_eq!(body["table_name"], "defined");
    assert_eq!(
        body["definition"],
        r#"CREATE EXTERNAL TABLE "defined" STORED AS CSV LOCATION 'ext/'"#
    );

    let missing = "/api/admin/table-definition?table_name=nope";
    let res = send(&router, req("GET", missing, Some(&admin), Body::empty())).await;
    assert_eq!(res.status, StatusCode::NOT_FOUND);

    let res = send(&router, req("GET", uri, None, Body::empty())).await;
    assert_eq!(res.status, StatusCode::UNAUTHORIZED);
}

// --------------------------------------------------------------------------
// Table comments
// --------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn table_comments_get_put_and_delete() {
    let (router, harness, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    harness.server
        .run_query(
            beacon_core::query::Query::sql("CREATE TABLE obs (id BIGINT, name VARCHAR)".to_string()),
            beacon_auth::AuthIdentity::system(),
        )
        .await
        .expect("create table");
    let uri = "/api/admin/table-comments/obs";

    let empty = json(&send(&router, req("GET", uri, Some(&admin), Body::empty())).await.body);
    let first = send(
        &router,
        json_req("PUT", uri, json!({ "table": "observations", "columns": { "id": "row id", "name": "o'brien" } }), Some(&admin)),
    )
    .await;
    let replaced = send(
        &router,
        json_req("PUT", uri, json!({ "columns": { "name": "platform" } }), Some(&admin)),
    )
    .await;
    let got = json(&send(&router, req("GET", uri, Some(&admin), Body::empty())).await.body);
    let deleted = send(&router, req("DELETE", uri, Some(&admin), Body::empty())).await;
    let after = json(&send(&router, req("GET", uri, Some(&admin), Body::empty())).await.body);

    assert_eq!(empty, json!({}));
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(replaced.status, StatusCode::OK);
    assert_eq!(
        got,
        json!({ "columns": { "name": "platform" } }),
        "PUT replaces the whole document"
    );
    assert_eq!(deleted.status, StatusCode::OK);
    assert_eq!(after, json!({}));
}

#[tokio::test(flavor = "multi_thread")]
async fn table_comments_reject_an_unknown_column_or_table() {
    let (router, harness, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    harness.server
        .run_query(
            beacon_core::query::Query::sql("CREATE TABLE obs (id BIGINT)".to_string()),
            beacon_auth::AuthIdentity::system(),
        )
        .await
        .expect("create table");

    let ghost = send(
        &router,
        json_req(
            "PUT",
            "/api/admin/table-comments/obs",
            json!({ "table": "kept out", "columns": { "ghost": "x" } }),
            Some(&admin),
        ),
    )
    .await;
    let got = json(&send(&router, req("GET", "/api/admin/table-comments/obs", Some(&admin), Body::empty())).await.body);
    let missing = send(&router, req("GET", "/api/admin/table-comments/nope", Some(&admin), Body::empty())).await;
    let anonymous = send(&router, req("GET", "/api/admin/table-comments/obs", None, Body::empty())).await;

    assert_eq!(ghost.status, StatusCode::BAD_REQUEST);
    assert_eq!(got, json!({}), "a rejected PUT changes nothing");
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert_eq!(anonymous.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_comments_take_a_full_table_name() {
    let (router, harness, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    harness.server
        .run_query(
            beacon_core::query::Query::sql("CREATE TABLE obs (id BIGINT)".to_string()),
            beacon_auth::AuthIdentity::system(),
        )
        .await
        .expect("create table");
    let body = json!({ "table": "observations", "columns": { "id": "row id" } });

    let put = send(
        &router,
        json_req("PUT", "/api/admin/table-comments/beacon.public.obs", body.clone(), Some(&admin)),
    )
    .await;
    assert_eq!(put.status, StatusCode::OK);
    for name in ["obs", "public.obs", "beacon.public.obs", "%22beacon%22.%22public%22.%22obs%22"] {
        let uri = format!("/api/admin/table-comments/{name}");
        let got = send(&router, req("GET", &uri, Some(&admin), Body::empty())).await;
        assert_eq!(json(&got.body), body, "{name}");
    }
    for name in ["lake.public.obs", "a.b.c.d"] {
        let uri = format!("/api/admin/table-comments/{name}");
        let got = send(&router, req("GET", &uri, Some(&admin), Body::empty())).await;
        assert_eq!(got.status, StatusCode::NOT_FOUND, "{name}");
        let deleted = send(&router, req("DELETE", &uri, Some(&admin), Body::empty())).await;
        assert_eq!(deleted.status, StatusCode::BAD_REQUEST, "{name}");
    }
}

// --------------------------------------------------------------------------
// Chunked-upload abort
// --------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn aborting_a_chunked_upload_invalidates_the_session() {
    let (router, _lake, cfg) = app(config(false)).await;
    let admin = admin(&cfg);

    // Initiate.
    let initiated = send(
        &router,
        req(
            "POST",
            "/api/admin/datasets/upload/initiate?path=big/multi.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(initiated.status, StatusCode::OK);
    let upload_id = json(&initiated.body)["upload_id"].as_str().unwrap().to_string();

    // Abort → 204.
    let aborted = send(
        &router,
        req(
            "DELETE",
            &format!("/api/admin/datasets/upload?upload_id={upload_id}"),
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(aborted.status, StatusCode::NO_CONTENT);

    // A part against the aborted session is rejected as an unknown session.
    let part = send(
        &router,
        req(
            "PUT",
            &format!("/api/admin/datasets/upload/part?upload_id={upload_id}&part_number=1"),
            Some(&admin),
            Body::from("some bytes"),
        ),
    )
    .await;
    assert_eq!(
        part.status,
        StatusCode::NOT_FOUND,
        "a part for an aborted upload should be rejected"
    );
}

/// A second POST with a taken name is a 409 and keeps the first definition. `replace: true`
/// replaces it on purpose.
#[tokio::test(flavor = "multi_thread")]
async fn crawler_create_refuses_a_taken_name_unless_it_replaces() {
    let (router, _lake, cfg) = app(config(false)).await;
    let admin = admin(&cfg);
    let create = |body: serde_json::Value| json_req("POST", "/api/admin/crawlers", body, Some(&admin));

    let first = send(&router, create(json!({ "name": "dupc", "target_prefix": "first/" }))).await;
    assert_eq!(first.status, StatusCode::OK);
    let second = send(&router, create(json!({ "name": "dupc", "target_prefix": "second/" }))).await;
    assert_eq!(second.status, StatusCode::CONFLICT);
    let one = json(&send(&router, req("GET", "/api/admin/crawlers/dupc", Some(&admin), Body::empty())).await.body);
    assert_eq!(one["target_prefix"], "first/", "the first definition stays");

    let replaced = send(
        &router,
        create(json!({ "name": "dupc", "target_prefix": "second/", "replace": true })),
    )
    .await;
    assert_eq!(replaced.status, StatusCode::OK);
    let one = json(&send(&router, req("GET", "/api/admin/crawlers/dupc", Some(&admin), Body::empty())).await.body);
    assert_eq!(one["target_prefix"], "second/");
}
