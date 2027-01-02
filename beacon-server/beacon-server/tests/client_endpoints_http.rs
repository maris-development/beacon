//! HTTP integration tests for the client (non-admin) API surface, driven through
//! the real router with `tower::ServiceExt::oneshot`:
//! - `/api/info` (system info, anonymous),
//! - `/api/query` (SQL + JSON, stream and file output, the `sql.enable` gate),
//! - `/api/parse-query`, `/api/query/available-columns`,
//! - the table-discovery endpoints (`/api/tables`, `/api/catalogs`,
//!   `/api/tables-with-schema`, `/api/table-schema`,
//!   `/api/default-table[-schema]`),
//! - the dataset-discovery endpoints (`/api/datasets`, `/api/list-datasets`,
//!   `/api/dataset-schema`, `/api/total-datasets`).

use crate::common;

use std::sync::Arc;

use ::axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use beacon_server::Server;
use common::{basic, config, ADMIN_PASSWORD, ADMIN_USERNAME};
use futures::TryStreamExt;
use serde_json::{json, Value};
use tower::ServiceExt;

use beacon_server::axum::setup_router;

/// Opens an ephemeral server from `config` and returns the router plus the server
/// (held so its temp root outlives the router) and the resolved `Arc<Config>`.
async fn app(
    config: beacon_server_config::Config,
) -> (Router, common::TestServer, Arc<beacon_server_config::Config>) {
    let harness = common::server_with(config).await;
    let cfg = harness.server.config().clone();
    let router = setup_router(harness.server.clone(), cfg.clone()).unwrap();
    (router, harness, cfg)
}

/// Runs setup SQL directly against the runtime as the system identity.
async fn seed(runtime: &Server, sql: &str) {
    runtime
        .run_query(
            beacon_core::query::Query::sql(sql.to_string()),
            beacon_auth::AuthIdentity::system(),
        )
        .await
        .unwrap_or_else(|e| panic!("seed failed: {sql}: {e}"))
        .into_record_stream()
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_or_else(|e| panic!("seed drain failed: {sql}: {e}"));
}

fn get(uri: &str, auth: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().method("GET").uri(uri);
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(Body::empty()).unwrap()
}

fn post_json(uri: &str, body: Value, auth: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(Body::from(body.to_string())).unwrap()
}

struct Res {
    status: StatusCode,
    headers: ::axum::http::HeaderMap,
    body: Vec<u8>,
}

async fn send(router: &Router, req: Request<Body>) -> Res {
    let res = router.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let headers = res.headers().clone();
    let body = to_bytes(res.into_body(), usize::MAX).await.unwrap().to_vec();
    Res { status, headers, body }
}

fn json(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("response should be JSON")
}

// --------------------------------------------------------------------------
// /api/info
// --------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn info_is_public_and_reports_a_version() {
    let (router, _lake, _cfg) = app(config(false)).await;

    // `/api/info` is unauthenticated.
    let res = send(&router, get("/api/info", None)).await;
    assert_eq!(res.status, StatusCode::OK);
    let info = json(&res.body);
    assert!(
        info.get("beacon_version").and_then(Value::as_str).is_some(),
        "info should carry a beacon_version string, got: {info}"
    );
}

// --------------------------------------------------------------------------
// /api/query — SQL + JSON, stream + file, the sql.enable gate
// --------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn query_sql_select_streams_arrow_with_a_query_id() {
    let (router, _lake, _cfg) = app(config(false)).await;

    let res = send(
        &router,
        post_json("/api/query", json!({ "sql": "SELECT 1 AS v" }), None),
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    assert!(
        res.headers.contains_key("x-beacon-query-id"),
        "a successful query should return its id in the x-beacon-query-id header"
    );
    assert!(!res.body.is_empty(), "the Arrow IPC stream should be non-empty");
}

/// A result with no rows still carries its schema.
///
/// The IPC writer prepends the schema to the first batch it writes, so a stream that
/// yields no batch used to emit the end-of-stream marker alone: eight bytes that no
/// Arrow reader accepts, and the column types of the answer lost. Every query whose
/// predicate matched nothing reached a client that way, and the embedded engine
/// returned the schema for the same query, so the two interfaces disagreed.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_result_still_carries_its_schema() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(
        &harness.server,
        "CREATE TABLE e (a BIGINT, s VARCHAR)",
    )
    .await;
    seed(&harness.server, "INSERT INTO e VALUES (1, 'x')").await;

    // Each of these returns zero rows, by a different route through the planner.
    for sql in [
        "SELECT 1 AS a WHERE 1 = 0",
        "SELECT a, s FROM e WHERE a < 0",
        "SELECT a FROM e LIMIT 0",
        "SELECT a, count(*) AS n FROM e WHERE a < 0 GROUP BY a",
    ] {
        let res = send(
            &router,
            post_json("/api/query", json!({ "sql": sql }), None),
        )
        .await;
        assert_eq!(res.status, StatusCode::OK, "{sql}");

        let reader =
            arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(&res.body), None)
                .unwrap_or_else(|e| {
                    panic!("an empty result must be a readable Arrow stream: {sql}: {e}")
                });
        let schema = reader.schema();
        let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();

        assert_eq!(rows, 0, "{sql} returns no row");
        assert!(
            !schema.fields().is_empty(),
            "{sql} must report its columns, got an empty schema"
        );
    }

    // The column types are the real payload: assert them, not just their presence.
    let res = send(
        &router,
        post_json(
            "/api/query",
            json!({ "sql": "SELECT a, s FROM e WHERE a < 0" }),
            None,
        ),
    )
    .await;
    let reader =
        arrow::ipc::reader::StreamReader::try_new(std::io::Cursor::new(&res.body), None).unwrap();
    let fields: Vec<(String, String)> = reader
        .schema()
        .fields()
        .iter()
        .map(|f| (f.name().clone(), f.data_type().to_string()))
        .collect();
    assert_eq!(
        fields,
        vec![
            ("a".to_string(), "Int64".to_string()),
            ("s".to_string(), "Utf8".to_string()),
        ],
        "an empty result reports the same types a non-empty one would"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn query_json_body_runs() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE jq (a BIGINT)").await;
    seed(&harness.server, "INSERT INTO jq VALUES (1), (2), (3)").await;

    let res = send(
        &router,
        post_json(
            "/api/query",
            json!({ "select": ["a"], "from": "jq", "filter": { "column": "a", "gt_eq": 2 } }),
            None,
        ),
    )
    .await;
    assert_eq!(res.status, StatusCode::OK, "a JSON query body should run");
    assert!(res.headers.contains_key("x-beacon-query-id"));
}

#[tokio::test(flavor = "multi_thread")]
async fn query_with_csv_output_is_a_file_download() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE t (a BIGINT)").await;
    seed(&harness.server, "INSERT INTO t VALUES (10), (20)").await;

    let res = send(
        &router,
        post_json(
            "/api/query",
            json!({ "sql": "SELECT a FROM t ORDER BY a", "output": { "format": "csv" } }),
            None,
        ),
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    let disposition = res
        .headers
        .get(header::CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        disposition.contains("attachment"),
        "a file output format should be returned as an attachment, got: {disposition:?}"
    );
    let text = String::from_utf8(res.body).expect("CSV output is UTF-8");
    assert!(
        text.contains("10") && text.contains("20"),
        "the CSV download should contain the exported rows, got: {text:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn query_rejects_malformed_body() {
    let (router, _lake, _cfg) = app(config(false)).await;

    // Neither a `sql` key nor a valid JSON-query shape.
    let res = send(
        &router,
        post_json("/api/query", json!({ "not_a_query": true }), None),
    )
    .await;
    assert_eq!(res.status, StatusCode::BAD_REQUEST);
}

/// A statement that fails on the first poll of its stream must still answer with
/// a status and a message.
///
/// The Arrow output is lazy, so this class of failure used to arrive after the
/// 200 was already sent. The server could then only drop the connection, and
/// every client — the admin UI included — saw a broken socket carrying no
/// reason. `ANALYZE FILES` against a runtime with no file statistics is exactly
/// that shape.
#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_fails_before_its_first_batch_is_a_400_with_a_message() {
    // File statistics are on by default. This test needs the refusal from a
    // runtime without them, so it sets the flag.
    let mut cfg = config(false);
    cfg.file_stats.enable = false;
    let (router, _lake, _cfg) = app(cfg).await;
    // The statement is super-user only, so anonymous stops at the privilege gate
    // long before the stream this test is about.
    let admin = basic(ADMIN_USERNAME, ADMIN_PASSWORD);

    let res = send(
        &router,
        post_json("/api/query", json!({ "sql": "ANALYZE FILES" }), Some(&admin)),
    )
    .await;

    assert_eq!(res.status, StatusCode::BAD_REQUEST);
    let body = String::from_utf8_lossy(&res.body);
    assert!(
        body.contains("BEACON_FILE_STATS_ENABLE"),
        "the response must carry the reason, got: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn sql_over_http_is_gated_by_sql_enable() {
    let mut cfg = config(false);
    cfg.sql.enable = false; // JSON stays allowed; SQL is turned off.
    let (router, _lake, _cfg) = app(cfg).await;

    // SQL → 400.
    let sql = send(
        &router,
        post_json("/api/query", json!({ "sql": "SELECT 1" }), None),
    )
    .await;
    assert_eq!(sql.status, StatusCode::BAD_REQUEST, "SQL should be disabled");

    // JSON is always allowed, even with SQL off.
    let json_query = send(
        &router,
        post_json("/api/query", json!({ "select": [{ "value": 1 }] }), None),
    )
    .await;
    assert_eq!(json_query.status, StatusCode::OK, "JSON queries stay enabled");
}

#[tokio::test(flavor = "multi_thread")]
async fn parse_query_validates_without_executing() {
    let (router, _lake, _cfg) = app(config(false)).await;

    // A well-formed body over a table that does not exist: parse-query does not
    // execute, so it is still 200.
    let ok = send(
        &router,
        post_json("/api/parse-query", json!({ "sql": "SELECT * FROM missing" }), None),
    )
    .await;
    assert_eq!(ok.status, StatusCode::OK);

    // A body that is not even a query object (a bare JSON string) fails to
    // deserialize into the request type → a client error.
    let bad = send(
        &router,
        post_json("/api/parse-query", json!("not a query object"), None),
    )
    .await;
    assert!(
        bad.status.is_client_error(),
        "a non-object body should be rejected, got: {}",
        bad.status
    );
}

// --------------------------------------------------------------------------
// /api/explain-query, /api/explain-analyze-query, /api/query/metrics/{id}
//
// The admin UI's Explain/Analyze buttons and its metrics panel are the only
// consumers of these three. They were dropped from the router once already,
// which 404'd the whole workbench panel with nothing failing in CI — so each
// one is pinned here.
// --------------------------------------------------------------------------

/// The pgjson shape plan visualizers (and `PlanTree` in the web UI) consume:
/// `[{ "Plan": { "Node Type": ..., "Plans": [...] } }]`.
fn assert_pg_json_plan(body: &[u8]) {
    let plan = json(body);
    let root = plan
        .as_array()
        .and_then(|a| a.first())
        .unwrap_or_else(|| panic!("plan should be a non-empty array, got: {plan}"));
    let node = root
        .get("Plan")
        .unwrap_or_else(|| panic!("plan[0] should have a `Plan` key, got: {root}"));
    assert!(
        node.get("Node Type").and_then(Value::as_str).is_some(),
        "the root plan node should carry a `Node Type`, got: {node}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_query_returns_a_pg_json_plan_without_executing() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE ex (a BIGINT)").await;
    seed(&harness.server, "INSERT INTO ex VALUES (1), (2)").await;

    let res = send(
        &router,
        post_json("/api/explain-query", json!({ "sql": "SELECT a FROM ex" }), None),
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    assert_pg_json_plan(&res.body);

    // EXPLAIN does not run the query, so an unresolvable table is a plan error.
    let bad = send(
        &router,
        post_json("/api/explain-query", json!({ "sql": "SELECT * FROM missing" }), None),
    )
    .await;
    assert!(
        bad.status.is_client_error(),
        "explaining an unplannable query should be a client error, got: {}",
        bad.status
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_analyze_query_returns_a_plan_with_execution_metrics() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE an (a BIGINT)").await;
    seed(&harness.server, "INSERT INTO an VALUES (1), (2), (3)").await;

    let res = send(
        &router,
        post_json(
            "/api/explain-analyze-query",
            json!({ "sql": "SELECT a FROM an" }),
            None,
        ),
    )
    .await;
    assert_eq!(res.status, StatusCode::OK);
    assert_pg_json_plan(&res.body);

    // ANALYZE executes the plan, so the nodes carry actual row counts — that is
    // the whole difference from `/api/explain-query`.
    let text = String::from_utf8(res.body).expect("plan should be UTF-8");
    assert!(
        text.contains("Actual Rows"),
        "an analyzed plan should carry per-node `Actual Rows`, got: {text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn explain_analyze_respects_the_sql_enable_gate() {
    // ANALYZE executes the query, so it must honour `sql.enable` exactly like
    // `/api/query` — otherwise it is a hole around the setting.
    let mut cfg = config(false);
    cfg.sql.enable = false;
    let (router, _lake, _cfg) = app(cfg).await;

    let res = send(
        &router,
        post_json(
            "/api/explain-analyze-query",
            json!({ "sql": "SELECT 1 AS v" }),
            None,
        ),
    )
    .await;
    assert_eq!(
        res.status,
        StatusCode::BAD_REQUEST,
        "SQL analyze must be refused while sql.enable is false"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn query_metrics_are_retrievable_by_query_id() {
    let (router, _lake, _cfg) = app(config(false)).await;

    let query = send(
        &router,
        post_json("/api/query", json!({ "sql": "SELECT 1 AS v" }), None),
    )
    .await;
    assert_eq!(query.status, StatusCode::OK);
    let query_id = query
        .headers
        .get("x-beacon-query-id")
        .and_then(|v| v.to_str().ok())
        .expect("a successful query returns its id")
        .to_string();

    let res = send(&router, get(&format!("/api/query/metrics/{query_id}"), None)).await;
    assert_eq!(res.status, StatusCode::OK);
    let metrics = json(&res.body);
    assert!(
        metrics.get("result_num_rows").is_some(),
        "metrics should report result_num_rows, got: {metrics}"
    );

    // A well-formed but unknown id is a 404; a malformed one is a 400.
    let missing = send(
        &router,
        get(
            "/api/query/metrics/00000000-0000-0000-0000-000000000000",
            None,
        ),
    )
    .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);

    let malformed = send(&router, get("/api/query/metrics/not-a-uuid", None)).await;
    assert_eq!(malformed.status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn query_metrics_go_only_to_the_owner_and_the_super_user() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE USER alice WITH PASSWORD 'pw'").await;
    seed(&harness.server, "CREATE USER bob WITH PASSWORD 'pw'").await;
    let alice = basic("alice", "pw");
    let bob = basic("bob", "pw");
    let admin = basic(ADMIN_USERNAME, ADMIN_PASSWORD);

    let query = send(
        &router,
        post_json("/api/query", json!({ "sql": "SELECT 1 AS v" }), Some(&alice)),
    )
    .await;
    assert_eq!(query.status, StatusCode::OK);
    let query_id = query
        .headers
        .get("x-beacon-query-id")
        .and_then(|v| v.to_str().ok())
        .expect("a successful query returns its id")
        .to_string();
    let uri = format!("/api/query/metrics/{query_id}");

    assert_eq!(send(&router, get(&uri, Some(&alice))).await.status, StatusCode::OK);
    assert_eq!(send(&router, get(&uri, Some(&admin))).await.status, StatusCode::OK);
    // Another user and an anonymous caller see the same 404 as for an unknown id.
    assert_eq!(send(&router, get(&uri, Some(&bob))).await.status, StatusCode::NOT_FOUND);
    assert_eq!(send(&router, get(&uri, None)).await.status, StatusCode::NOT_FOUND);
}

// --------------------------------------------------------------------------
// Table discovery
// --------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn table_discovery_endpoints_reflect_a_created_table() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE obs (id BIGINT, name VARCHAR)").await;

    // /api/tables lists it.
    let tables = json(&send(&router, get("/api/tables", None)).await.body);
    assert!(
        tables.as_array().unwrap().iter().any(|t| t == "obs"),
        "the created table should be listed, got: {tables}"
    );

    // /api/table-schema returns its two fields.
    let schema = send(&router, get("/api/table-schema?table_name=obs", None)).await;
    assert_eq!(schema.status, StatusCode::OK);
    let fields = json(&schema.body);
    let names: Vec<&str> = fields["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["id", "name"]);

    // /api/tables-with-schema carries the columns.
    let with_schema = json(&send(&router, get("/api/tables-with-schema", None)).await.body);
    let obs = with_schema
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["table_name"] == "obs")
        .expect("obs present in tables-with-schema");
    assert_eq!(obs["columns"].as_array().unwrap().len(), 2);

    // Unknown table → 404.
    let missing = send(&router, get("/api/table-schema?table_name=nope", None)).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
}

/// `/api/table-schema` sends gzip, but only to a client that accepts it.
#[tokio::test(flavor = "multi_thread")]
async fn table_schema_is_compressed_on_request() {
    let (router, harness, _cfg) = app(config(false)).await;
    let mut columns = Vec::new();
    for i in 0..200 {
        columns.push(format!("column_{i} BIGINT"));
    }
    let sql = format!("CREATE TABLE wide ({})", columns.join(", "));
    seed(&harness.server, &sql).await;

    let uri = "/api/table-schema?table_name=wide";
    let plain = send(&router, get(uri, None)).await;
    assert_eq!(plain.headers.get(header::CONTENT_ENCODING), None);
    assert_eq!(json(&plain.body)["fields"].as_array().unwrap().len(), 200);

    let mut request = get(uri, None);
    request
        .headers_mut()
        .insert(header::ACCEPT_ENCODING, "gzip".parse().unwrap());
    let packed = send(&router, request).await;
    assert_eq!(packed.status, StatusCode::OK);
    assert_eq!(packed.headers[header::CONTENT_ENCODING], "gzip");
    assert!(
        packed.body.len() * 5 < plain.body.len(),
        "{} bytes of {}",
        packed.body.len(),
        plain.body.len()
    );
}

/// `/api/table-schema` carries the comments as Arrow schema and field metadata.
#[tokio::test(flavor = "multi_thread")]
async fn table_schema_carries_the_comments() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE obs (id BIGINT, name VARCHAR)").await;
    seed(&harness.server, "COMMENT ON TABLE obs IS 'observations'").await;
    seed(&harness.server, "COMMENT ON COLUMN obs.name IS 'platform name'").await;

    let schema = json(&send(&router, get("/api/table-schema?table_name=obs", None)).await.body);

    assert_eq!(schema["metadata"]["comment"], "observations", "{schema}");
    let name = schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["name"] == "name")
        .expect("name field");
    assert_eq!(name["metadata"]["comment"], "platform name", "{schema}");
}

/// `/api/tables-with-schema` carries the same metadata as `/api/table-schema`.
#[tokio::test(flavor = "multi_thread")]
async fn tables_with_schema_carries_the_table_metadata() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE obs (id BIGINT, name VARCHAR)").await;
    seed(&harness.server, "COMMENT ON TABLE obs IS 'observations'").await;
    seed(&harness.server, "COMMENT ON COLUMN obs.name IS 'platform name'").await;

    let schema = json(&send(&router, get("/api/table-schema?table_name=obs", None)).await.body);
    let with_schema = json(&send(&router, get("/api/tables-with-schema", None)).await.body);
    let obs = with_schema
        .as_array()
        .unwrap()
        .iter()
        .find(|table| table["table_name"] == "obs")
        .expect("obs present in tables-with-schema");

    assert_eq!(obs["metadata"]["comment"], "observations", "{obs}");
    assert_eq!(obs["metadata"], schema["metadata"], "{obs}");
    assert_eq!(obs["columns"], schema["fields"], "{obs}");
}

/// The catalog listing is per-caller: the super-user browses the whole
/// namespace, everyone else sees the default schema and nothing else. (The
/// role-level filtering underneath is covered in `rbac_http`.)
#[tokio::test(flavor = "multi_thread")]
async fn catalogs_endpoint_covers_every_schema_for_the_super_user_only() {
    let (router, harness, _cfg) = app(config(false)).await;
    seed(&harness.server, "CREATE TABLE obs (id BIGINT, name VARCHAR)").await;
    let admin = basic(ADMIN_USERNAME, ADMIN_PASSWORD);

    let body = json(&send(&router, get("/api/catalogs", Some(&admin))).await.body);
    assert_eq!(body["default_catalog"], "beacon");
    assert_eq!(body["default_schema"], "public");

    let beacon_catalog = |body: &Value| -> Value {
        body["catalogs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == "beacon")
            .expect("the beacon catalog is listed")
            .clone()
    };
    let schema_names = |catalog: &Value| -> Vec<String> {
        catalog["schemas"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["name"].as_str().unwrap().to_string())
            .collect()
    };
    let table_names = |catalog: &Value, schema: &str| -> Vec<String> {
        catalog["schemas"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == schema)
            .unwrap_or_else(|| panic!("schema {schema} is listed, got: {catalog}"))["tables"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap().to_string())
            .collect()
    };

    // For the super-user: the created table, plus the metadata schemas that
    // `/api/tables` hides.
    let catalog = beacon_catalog(&body);
    assert!(table_names(&catalog, "public").contains(&"obs".to_string()));
    assert!(table_names(&catalog, "information_schema").contains(&"tables".to_string()));
    assert!(table_names(&catalog, "system").contains(&"users".to_string()));

    // A table outside the default schema resolves when its catalog + schema are named.
    let qualified = send(
        &router,
        get(
            "/api/table-schema?table_name=users&catalog=beacon&schema=system",
            Some(&admin),
        ),
    )
    .await;
    assert_eq!(qualified.status, StatusCode::OK);
    let schema_view = json(&qualified.body);
    let names: Vec<&str> = schema_view["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"username"), "got fields: {names:?}");

    // …and does not resolve without them (it is not in the default schema).
    let unqualified = send(
        &router,
        get("/api/table-schema?table_name=users", Some(&admin)),
    )
    .await;
    assert_eq!(unqualified.status, StatusCode::NOT_FOUND);

    // An unauthenticated caller is not a super-user: the metadata schemas are
    // absent from their listing entirely, and unreachable by name.
    let anonymous = json(&send(&router, get("/api/catalogs", None)).await.body);
    let catalog = beacon_catalog(&anonymous);
    assert_eq!(
        schema_names(&catalog),
        vec!["public".to_string()],
        "a non-super caller sees only the default schema, got: {catalog}"
    );
    let denied = send(
        &router,
        get(
            "/api/table-schema?table_name=users&catalog=beacon&schema=system",
            None,
        ),
    )
    .await;
    assert_eq!(denied.status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn default_table_endpoints_answer() {
    let (router, _lake, _cfg) = app(config(false)).await;

    // The default table name is a string (its schema may be empty when the table
    // does not exist — the endpoint tolerates that rather than 500ing).
    let name = send(&router, get("/api/default-table", None)).await;
    assert_eq!(name.status, StatusCode::OK);
    assert!(json(&name.body).is_string());

    let schema = send(&router, get("/api/default-table-schema", None)).await;
    assert_eq!(schema.status, StatusCode::OK);
    assert!(json(&schema.body).get("fields").is_some());
}

// --------------------------------------------------------------------------
// Dataset discovery
// --------------------------------------------------------------------------

/// Writes bytes directly into the server's datasets store so the listing endpoints
/// have something to discover.
fn place_dataset(cfg: &beacon_server_config::Config, rel: &str, contents: &str) {
    let path = cfg.data.datasets.join(rel);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
}

/// Copies the parquet fixture into the datasets store at `rel`.
fn place_parquet(cfg: &beacon_server_config::Config, rel: &str) {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("workspace root")
        .join("test-datasets/test_file.parquet");
    let dst = cfg.data.datasets.join(rel);
    std::fs::create_dir_all(dst.parent().unwrap()).unwrap();
    std::fs::copy(src, dst).expect("copy parquet fixture");
}

#[tokio::test(flavor = "multi_thread")]
async fn dataset_discovery_endpoints_reflect_stored_files() {
    let (router, _lake, cfg) = app(config(false)).await;
    place_parquet(&cfg, "obs/a.parquet");
    place_parquet(&cfg, "obs/b.parquet");

    // /api/total-datasets counts them.
    let total = send(&router, get("/api/total-datasets", None)).await;
    assert_eq!(total.status, StatusCode::OK);
    assert_eq!(json(&total.body).as_u64().unwrap(), 2, "two datasets stored");

    // /api/list-datasets returns metadata entries (path + detected format).
    let listed = json(&send(&router, get("/api/list-datasets", None)).await.body);
    let paths: Vec<&str> = listed
        .as_array()
        .unwrap()
        .iter()
        .map(|d| d["file_path"].as_str().unwrap())
        .collect();
    assert!(paths.contains(&"obs/a.parquet") && paths.contains(&"obs/b.parquet"));
    assert!(
        listed.as_array().unwrap().iter().all(|d| d["format"] == "parquet"),
        "the detected format should be parquet, got: {listed}"
    );

    // The deprecated /api/datasets returns bare path strings.
    let bare = json(&send(&router, get("/api/datasets", None)).await.body);
    assert_eq!(bare.as_array().unwrap().len(), 2);

    // A pattern narrows the listing.
    let filtered = json(
        &send(&router, get("/api/list-datasets?pattern=obs/a.parquet", None))
            .await
            .body,
    );
    assert_eq!(filtered.as_array().unwrap().len(), 1);

    // /api/dataset-schema returns the file's real (non-empty) Arrow schema.
    let schema = send(&router, get("/api/dataset-schema?file=obs/a.parquet", None)).await;
    assert_eq!(schema.status, StatusCode::OK);
    let schema_json = json(&schema.body);
    assert!(
        !schema_json["fields"].as_array().unwrap().is_empty(),
        "the parquet schema should have fields"
    );
}

/// The response body of a failed dataset-schema request, as text.
fn error_text(res: &Res) -> String {
    String::from_utf8_lossy(&res.body).into_owned()
}

#[tokio::test(flavor = "multi_thread")]
async fn dataset_schema_of_an_unknown_extension_is_a_400_with_the_reason() {
    let (router, _lake, cfg) = app(config(false)).await;
    place_dataset(&cfg, "notes/readme.xyz", "text");

    let res = send(&router, get("/api/dataset-schema?file=notes/readme.xyz", None)).await;

    assert_eq!(res.status, StatusCode::BAD_REQUEST);
    assert!(error_text(&res).contains("cannot infer a reader"), "{}", error_text(&res));
}

#[tokio::test(flavor = "multi_thread")]
async fn dataset_schema_of_a_missing_file_is_a_404() {
    let (router, _lake, _cfg) = app(config(false)).await;

    let res = send(&router, get("/api/dataset-schema?file=obs/missing.parquet", None)).await;

    assert_eq!(res.status, StatusCode::NOT_FOUND);
    assert!(error_text(&res).contains("obs/missing.parquet"), "{}", error_text(&res));
}

#[tokio::test(flavor = "multi_thread")]
async fn dataset_schema_of_a_corrupt_file_is_a_400_with_the_reader_error() {
    let (router, _lake, cfg) = app(config(false)).await;
    place_dataset(&cfg, "obs/bad.parquet", "not a parquet file");

    let res = send(&router, get("/api/dataset-schema?file=obs/bad.parquet", None)).await;

    assert_eq!(res.status, StatusCode::BAD_REQUEST);
    assert!(error_text(&res).contains("Parquet"), "{}", error_text(&res));
}
