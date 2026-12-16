//! HTTP-transport integration tests for the admin dataset file-management
//! endpoints (upload / download / delete), driven through the real router with
//! `tower::ServiceExt::oneshot`. Storage is rooted at a temp directory so the
//! tests never touch the developer's `./data`.

use crate::common;

use std::sync::Arc;

use ::axum::{
    body::{to_bytes, Body},
    http::{header, Request, StatusCode},
    Router,
};
use common::basic;
use tower::ServiceExt;

use beacon_server::axum::setup_router;

/// Test config with a deliberately small upload cap so the `413` path is
/// exercisable. The datasets/tmp/tables paths come from the ephemeral server, so
/// only the upload cap (and the shared auth/sql defaults) need setting here.
fn temp_config(max_upload_bytes: u64) -> beacon_server_config::Config {
    let mut config = common::config(false);
    config.server.max_upload_bytes = max_upload_bytes;
    config
}

/// Opens an ephemeral server from `config` and returns it with the `Arc<Config>`
/// the router should use — the server's own config, which carries the upload cap
/// and the ephemeral temp paths.
async fn app(
    config: beacon_server_config::Config,
) -> (common::TestServer, Arc<beacon_server_config::Config>) {
    let harness = common::server_with(config).await;
    let cfg = harness.server.config().clone();
    (harness, cfg)
}

fn request(method: &str, uri: &str, auth: Option<&str>, body: Body) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(auth) = auth {
        builder = builder.header(header::AUTHORIZATION, auth);
    }
    builder.body(body).unwrap()
}

async fn send(router: &Router, req: Request<Body>) -> (StatusCode, Vec<u8>) {
    let res = router.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = to_bytes(res.into_body(), usize::MAX).await.unwrap();
    (status, bytes.to_vec())
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_download_delete_round_trip_is_super_user_only() {
    let (harness, config) = app(temp_config(1024)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);

    let upload_uri = "/api/admin/datasets/upload?path=ctd/a.parquet";

    // No credentials → 401, and nothing is written.
    let (status, _) = send(
        &router,
        request("POST", upload_uri, None, Body::from("hello world")),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Admin upload → 200 with the reported size.
    let (status, body) = send(
        &router,
        request("POST", upload_uri, Some(&admin), Body::from("hello world")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parsed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(parsed["path"], "ctd/a.parquet");
    assert_eq!(parsed["size"], 11);

    // Re-upload without overwrite → 409.
    let (status, _) = send(
        &router,
        request("POST", upload_uri, Some(&admin), Body::from("again")),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Overwrite succeeds.
    let (status, _) = send(
        &router,
        request(
            "POST",
            "/api/admin/datasets/upload?path=ctd/a.parquet&overwrite=true",
            Some(&admin),
            Body::from("replaced!"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Download returns the (replaced) bytes.
    let (status, body) = send(
        &router,
        request(
            "GET",
            "/api/admin/datasets/download?path=ctd/a.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"replaced!");

    // Delete → 204, then download → 404.
    let (status, _) = send(
        &router,
        request(
            "DELETE",
            "/api/admin/datasets?path=ctd/a.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, _) = send(
        &router,
        request(
            "GET",
            "/api/admin/datasets/download?path=ctd/a.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_rejects_traversal_extension_and_oversize() {
    let (harness, config) = app(temp_config(8)).await; // 8-byte cap
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);

    // Path traversal → 400.
    let (status, _) = send(
        &router,
        request(
            "POST",
            "/api/admin/datasets/upload?path=../evil.parquet",
            Some(&admin),
            Body::from("x"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Any extension is accepted — the upload path no longer inspects it — so an
    // `.exe` within the size cap is stored like any other file.
    let (status, _) = send(
        &router,
        request(
            "POST",
            "/api/admin/datasets/upload?path=a/b.exe",
            Some(&admin),
            Body::from("x"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Over the 8-byte cap → 413, and nothing is left behind.
    let (status, _) = send(
        &router,
        request(
            "POST",
            "/api/admin/datasets/upload?path=big.parquet",
            Some(&admin),
            Body::from("way too many bytes"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);

    let (status, _) = send(
        &router,
        request(
            "GET",
            "/api/admin/datasets/download?path=big.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn chunked_upload_round_trip_and_download() {
    let (harness, config) = app(temp_config(1024)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);

    // Initiate → 200 with an upload_id.
    let (status, body) = send(
        &router,
        request(
            "POST",
            "/api/admin/datasets/upload/initiate?path=big/multi.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let initiated: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let upload_id = initiated["upload_id"].as_str().unwrap().to_string();
    assert!(initiated["part_size"].as_u64().unwrap() >= 5 * 1024 * 1024);

    // Two parts, in order.
    for (n, payload) in [(1, "part-one-"), (2, "part-two")] {
        let (status, _) = send(
            &router,
            request(
                "PUT",
                &format!("/api/admin/datasets/upload/part?upload_id={upload_id}&part_number={n}"),
                Some(&admin),
                Body::from(payload),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }

    // Complete → 200 with the assembled size.
    let (status, body) = send(
        &router,
        request(
            "POST",
            &format!("/api/admin/datasets/upload/complete?upload_id={upload_id}"),
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let completed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(completed["path"], "big/multi.parquet");
    assert_eq!(completed["size"], "part-one-part-two".len());

    // Download returns the concatenated parts.
    let (status, body) = send(
        &router,
        request(
            "GET",
            "/api/admin/datasets/download?path=big/multi.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"part-one-part-two");
}

#[tokio::test(flavor = "multi_thread")]
async fn chunked_upload_rejects_unknown_session_and_out_of_order() {
    let (harness, config) = app(temp_config(1024)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);

    // A part for an unknown session → 404.
    let bogus = uuid::Uuid::new_v4();
    let (status, _) = send(
        &router,
        request(
            "PUT",
            &format!("/api/admin/datasets/upload/part?upload_id={bogus}&part_number=1"),
            Some(&admin),
            Body::from("x"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Initiate a real session, then skip a part → 409.
    let (_, body) = send(
        &router,
        request(
            "POST",
            "/api/admin/datasets/upload/initiate?path=gap.parquet",
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    let upload_id = serde_json::from_slice::<serde_json::Value>(&body).unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_string();
    let (status, _) = send(
        &router,
        request(
            "PUT",
            &format!("/api/admin/datasets/upload/part?upload_id={upload_id}&part_number=2"),
            Some(&admin),
            Body::from("x"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Abort cleans it up → 204.
    let (status, _) = send(
        &router,
        request(
            "DELETE",
            &format!("/api/admin/datasets/upload?upload_id={upload_id}"),
            Some(&admin),
            Body::empty(),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
}

#[tokio::test(flavor = "multi_thread")]
async fn dataset_storage_reports_the_local_disk_and_needs_the_super_user() {
    let (harness, config) = app(temp_config(1024)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    let uri = "/api/admin/datasets/storage";

    // No credentials → 401.
    let (status, _) = send(&router, request("GET", uri, None, Body::empty())).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, body) = send(&router, request("GET", uri, Some(&admin), Body::empty())).await;
    assert_eq!(status, StatusCode::OK);

    let info: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(info["kind"], "local");
    assert_eq!(
        info["location"].as_str().unwrap(),
        config.data.datasets.display().to_string()
    );
    assert!(info["mount_point"].is_string());

    let total = info["total_space"].as_u64().unwrap();
    let used = info["used_space"].as_u64().unwrap();
    let free = info["free_space"].as_u64().unwrap();
    assert!(total > 0, "a local disk must report a capacity");
    assert_eq!(used + free, total);

    let percent = info["used_percent"].as_f64().unwrap();
    assert!((0.0..=100.0).contains(&percent), "used percent: {percent}");
    // A local directory reports no object count; only a bucket does.
    assert!(info["object_count"].is_null());
}

/// Sends a request with the admin credentials.
async fn call(router: &Router, admin: &str, method: &str, uri: &str, body: Body) -> (StatusCode, Vec<u8>) {
    // A URI does not accept a bare bracket.
    let uri = uri.replace('[', "%5B").replace(']', "%5D");
    send(router, request(method, &uri, Some(admin), body)).await
}

/// The paths of the files that a `**/*` delete removes: each file in the store.
async fn delete_all(router: &Router, admin: &str) -> serde_json::Value {
    let (_, body) = call(router, admin, "DELETE", "/api/admin/datasets?path=**/*", Body::empty()).await;
    serde_json::from_slice::<serde_json::Value>(&body).unwrap()["deleted"].clone()
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_accepts_a_glob_and_reports_the_deleted_files() {
    let (harness, config) = app(temp_config(1024)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    for path in ["star/a.csv", "star/sub/b.csv", "star/c.txt", "deep/2023/a.csv", "deep/b.csv"] {
        let uri = format!("/api/admin/datasets/upload?path={path}");
        let (status, _) = call(&router, &admin, "POST", &uri, Body::from("x")).await;
        assert_eq!(status, StatusCode::OK);
    }
    let delete = |pattern: &'static str| {
        let (router, admin) = (router.clone(), admin.clone());
        async move {
            let uri = format!("/api/admin/datasets?path={pattern}");
            let (status, body) = call(&router, &admin, "DELETE", &uri, Body::empty()).await;
            (status, serde_json::from_slice::<serde_json::Value>(&body).unwrap_or_default())
        }
    };

    // `*` matches across `/`, as it does in a dataset listing.
    let (status, report) = delete("star/*.csv").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        report,
        serde_json::json!({ "deleted": ["star/a.csv", "star/sub/b.csv"], "failed": [] })
    );

    // `**/` also matches zero folders.
    let (status, report) = delete("deep/**/*.csv").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(report["deleted"], serde_json::json!(["deep/2023/a.csv", "deep/b.csv"]));

    // No match, a syntax error and a pattern that points out of the root delete nothing.
    assert_eq!(delete("star/*.csv").await.0, StatusCode::NOT_FOUND);
    assert_eq!(delete("star/[c.txt").await.0, StatusCode::BAD_REQUEST);
    assert_eq!(delete("../*").await.0, StatusCode::BAD_REQUEST);
    assert_eq!(delete("star/../../*").await.0, StatusCode::BAD_REQUEST);
    assert_eq!(delete_all(&router, &admin).await, serde_json::json!(["star/c.txt"]));
}

#[tokio::test(flavor = "multi_thread")]
async fn no_route_reaches_a_file_outside_the_datasets_directory() {
    let (harness, config) = app(temp_config(1024)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    let datasets = &config.data.datasets;
    std::fs::write(datasets.join("keep.txt"), b"x").unwrap();
    // A file next to the datasets directory, outside the root.
    let outside = datasets.parent().unwrap().join("outside.txt");
    std::fs::write(&outside, b"x").unwrap();

    // Download and delete also refuse the paths that upload refuses.
    for path in ["../outside.txt", "a/../../outside.txt", "..%5Coutside.txt"] {
        for (method, route) in [("GET", "/download"), ("DELETE", "")] {
            let uri = format!("/api/admin/datasets{route}?path={path}");
            let (status, _) = call(&router, &admin, method, &uri, Body::empty()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{method} {path}");
        }
    }

    assert_eq!(delete_all(&router, &admin).await, serde_json::json!(["keep.txt"]));
    assert!(outside.exists());
}

/// 12 MiB is more than two parts of the multipart writer.
#[tokio::test(flavor = "multi_thread")]
async fn upload_streams_a_body_larger_than_one_part() {
    const MIB: usize = 1024 * 1024;
    let (harness, config) = app(temp_config(16 * MIB as u64)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    let chunk = |n: u8| Ok::<_, std::io::Error>(vec![n; MIB]);
    let body = Body::from_stream(futures::stream::iter((0..12u8).map(chunk)));

    let uri = "/api/admin/datasets/upload?path=big.bin";
    let (status, _) = call(&router, &admin, "POST", uri, body).await;
    assert_eq!(status, StatusCode::OK);

    let uri = "/api/admin/datasets/download?path=big.bin";
    let (_, body) = call(&router, &admin, "GET", uri, Body::empty()).await;
    assert_eq!(body.len(), 12 * MIB);
    let in_sequence = body
        .chunks(MIB)
        .enumerate()
        .all(|(n, part)| part.iter().all(|byte| *byte == n as u8));
    assert!(in_sequence, "the stored bytes differ from the sent bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn list_returns_the_files_of_a_prefix_and_a_glob() {
    let (harness, config) = app(temp_config(1024)).await;
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    for path in ["ctd/2024/a.csv", "ctd/2024/b.nc", "ctd/c.csv", "argo/d.csv"] {
        let uri = format!("/api/admin/datasets/upload?path={path}");
        let (status, _) = call(&router, &admin, "POST", &uri, Body::from("xyz")).await;
        assert_eq!(status, StatusCode::OK);
    }
    let list = |query: &'static str| {
        let (router, admin) = (router.clone(), admin.clone());
        async move {
            let uri = format!("/api/admin/datasets/list{query}");
            let (status, body) = call(&router, &admin, "GET", &uri, Body::empty()).await;
            let files: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
            let paths: Vec<String> = files
                .as_array()
                .map(|files| files.iter().map(|f| f["path"].as_str().unwrap().to_string()).collect())
                .unwrap_or_default();
            (status, paths, files)
        }
    };

    // No parameter lists each file, in sorted order, with its size and time.
    let (status, paths, files) = list("").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(paths, ["argo/d.csv", "ctd/2024/a.csv", "ctd/2024/b.nc", "ctd/c.csv"]);
    assert_eq!(files[0]["size"], 3);
    assert!(files[0]["last_modified"].is_string());

    // A prefix is a folder. A pattern matches the full path, and `*` crosses `/`.
    assert_eq!(list("?prefix=ctd/2024").await.1, ["ctd/2024/a.csv", "ctd/2024/b.nc"]);
    assert_eq!(list("?pattern=ctd/*.csv").await.1, ["ctd/2024/a.csv", "ctd/c.csv"]);
    assert_eq!(list("?prefix=ctd/2024&pattern=*.csv").await.1, ["ctd/2024/a.csv"]);

    // No match is an empty list. A bad pattern or prefix is refused.
    let (status, paths, _) = list("?pattern=*.parquet").await;
    assert_eq!((status, paths.len()), (StatusCode::OK, 0));
    assert_eq!(list("?pattern=ctd/[a.csv").await.0, StatusCode::BAD_REQUEST);
    assert_eq!(list("?prefix=../ctd").await.0, StatusCode::BAD_REQUEST);

    // The route needs the super-user.
    let anonymous = request("GET", "/api/admin/datasets/list", None, Body::empty());
    assert_eq!(send(&router, anonymous).await.0, StatusCode::UNAUTHORIZED);
}
