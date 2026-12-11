//! Tests for the `/api/admin/files` routes: upload, download, delete, chunked
//! upload and storage.
//!
//! The tests drive the real router over a temp datasets directory.

mod common;
#[path = "support/http.rs"]
mod http;

use ::axum::{body::Body, http::StatusCode, Router};
use beacon_server::axum::setup_router;
use common::basic;
use http::{files_below, request, seed_files, send};

/// A router over a server with an upload cap of `max_upload_bytes`.
async fn app(max_upload_bytes: u64) -> (common::TestServer, Router, String) {
    let mut config = common::config(false);
    config.server.max_upload_bytes = max_upload_bytes;
    let harness = common::server_with(config).await;
    let config = harness.server.config().clone();
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    (harness, router, admin)
}

const MIB: u64 = 1024 * 1024;

async fn call(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Option<&str>,
    body: impl Into<Body>,
) -> (StatusCode, Vec<u8>) {
    send(router, request(method, uri, auth, body.into())).await
}

async fn upload(router: &Router, admin: &str, query: &str, body: impl Into<Body>) -> StatusCode {
    let uri = format!("/api/admin/files/upload?{query}");
    call(router, "POST", &uri, Some(admin), body).await.0
}

async fn download(router: &Router, admin: &str, path: &str) -> (StatusCode, Vec<u8>) {
    let uri = format!("/api/admin/files/download?path={path}");
    call(router, "GET", &uri, Some(admin), Body::empty()).await
}

async fn delete(router: &Router, admin: &str, path: &str) -> (StatusCode, Vec<u8>) {
    let uri = format!("/api/admin/files?path={path}");
    call(router, "DELETE", &uri, Some(admin), Body::empty()).await
}

fn json(body: &[u8]) -> serde_json::Value {
    serde_json::from_slice(body).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_accepts_an_unknown_extension() {
    let (_harness, router, admin) = app(MIB).await;

    let uri = "/api/admin/files/upload?path=misc/blob.xyz123";
    let (status, body) = call(&router, "POST", uri, Some(&admin), "\u{0}\u{1}random").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["path"], "misc/blob.xyz123");
    assert_eq!(json(&body)["size"], 8);
    let (status, body) = download(&router, &admin, "misc/blob.xyz123").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"\0\x01random");
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_accepts_a_file_with_no_extension() {
    let (harness, router, admin) = app(MIB).await;

    let status = upload(&router, &admin, "path=notes/README", "plain text").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(files_below(harness.datasets_dir()), ["notes/README"]);
}

/// 12 MiB is more than two parts of the multipart writer.
#[tokio::test(flavor = "multi_thread")]
async fn upload_streams_a_body_larger_than_one_part() {
    let (_harness, router, admin) = app(64 * MIB).await;
    let chunk = |n: u8| Ok::<_, std::io::Error>(vec![n; MIB as usize]);
    let stream = futures::stream::iter((0..12u8).map(chunk));

    let status = upload(&router, &admin, "path=big.bin", Body::from_stream(stream)).await;

    assert_eq!(status, StatusCode::OK);
    let (status, body) = download(&router, &admin, "big.bin").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.len() as u64, 12 * MIB);
    let in_order = body
        .chunks(MIB as usize)
        .enumerate()
        .all(|(n, part)| part.iter().all(|byte| *byte == n as u8));
    assert!(in_order, "the stored bytes differ from the sent bytes");
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_refuses_a_body_above_the_size_cap() {
    let (harness, router, admin) = app(8).await;

    let status = upload(&router, &admin, "path=big.bin", "way too many bytes").await;

    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(files_below(harness.datasets_dir()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_replaces_a_file_only_with_overwrite() {
    let (_harness, router, admin) = app(MIB).await;
    assert_eq!(
        upload(&router, &admin, "path=a.txt", "one").await,
        StatusCode::OK
    );

    let status = upload(&router, &admin, "path=a.txt", "two").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(download(&router, &admin, "a.txt").await.1, b"one");

    let status = upload(&router, &admin, "path=a.txt&overwrite=true", "two").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(download(&router, &admin, "a.txt").await.1, b"two");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_path_deletes_one_file_with_no_body() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(harness.datasets_dir(), &["docs/a.pdf", "docs/b.pdf"]);

    let (status, body) = delete(&router, &admin, "docs/a.pdf").await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
    assert_eq!(files_below(harness.datasets_dir()), ["docs/b.pdf"]);
    let (status, _) = delete(&router, &admin, "docs/a.pdf").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_glob_deletes_each_match_and_lists_it() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(
        harness.datasets_dir(),
        &["docs/a.pdf", "docs/sub/b.pdf", "docs/c.txt", "other/d.pdf"],
    );

    let (status, body) = delete(&router, &admin, "docs/*.pdf").await;

    assert_eq!(status, StatusCode::OK);
    let report = json(&body);
    assert_eq!(
        report["deleted"],
        serde_json::json!(["docs/a.pdf", "docs/sub/b.pdf"])
    );
    assert_eq!(report["failed"], serde_json::json!([]));
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["docs/c.txt", "other/d.pdf"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_glob_with_no_match_answers_not_found() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(harness.datasets_dir(), &["docs/c.txt"]);

    let (status, _) = delete(&router, &admin, "docs/*.pdf").await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(files_below(harness.datasets_dir()), ["docs/c.txt"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_route_refuses_a_path_that_leaves_the_root() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(harness.datasets_dir(), &["keep.txt"]);

    for path in ["../evil.txt", "a/../../evil.txt", "/etc/passwd"] {
        let query = format!("path={path}");
        assert_eq!(
            upload(&router, &admin, &query, "x").await,
            StatusCode::BAD_REQUEST,
            "upload {path}"
        );
        assert_eq!(
            download(&router, &admin, path).await.0,
            StatusCode::BAD_REQUEST,
            "download {path}"
        );
        assert_eq!(
            delete(&router, &admin, path).await.0,
            StatusCode::BAD_REQUEST,
            "delete {path}"
        );
        let uri = format!("/api/admin/files/upload/initiate?path={path}");
        let (status, _) = call(&router, "POST", &uri, Some(&admin), Body::empty()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "initiate {path}");
    }
    assert_eq!(
        delete(&router, &admin, "../*").await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(files_below(harness.datasets_dir()), ["keep.txt"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_route_refuses_the_internal_folder() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(
        harness.datasets_dir(),
        &["__beacon__/state.json", "keep.txt"],
    );
    let path = "__beacon__/state.json";

    let status = upload(&router, &admin, "path=__beacon__/x.bin&overwrite=true", "x").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        download(&router, &admin, path).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        delete(&router, &admin, path).await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        delete(&router, &admin, "__beacon__/*").await.0,
        StatusCode::BAD_REQUEST
    );

    // A glob over the root does not reach the internal folder.
    let (status, body) = delete(&router, &admin, "**/*").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["deleted"], serde_json::json!(["keep.txt"]));
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["__beacon__/state.json"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunked_upload_stores_the_parts_in_order() {
    let (_harness, router, admin) = app(MIB).await;

    let uri = "/api/admin/files/upload/initiate?path=big/archive.tar.zst";
    let (status, body) = call(&router, "POST", uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    let upload_id = json(&body)["upload_id"].as_str().unwrap().to_string();
    assert!(json(&body)["part_size"].as_u64().unwrap() > 0);

    for (number, part) in [(1, "part-one-"), (2, "part-two")] {
        let uri =
            format!("/api/admin/files/upload/part?upload_id={upload_id}&part_number={number}");
        let (status, _) = call(&router, "PUT", &uri, Some(&admin), part).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
    }

    let uri = format!("/api/admin/files/upload/complete?upload_id={upload_id}");
    let (status, body) = call(&router, "POST", &uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["path"], "big/archive.tar.zst");
    assert_eq!(json(&body)["size"], 17);
    let (_, body) = download(&router, &admin, "big/archive.tar.zst").await;
    assert_eq!(body, b"part-one-part-two");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_aborted_chunked_upload_stores_no_file() {
    let (harness, router, admin) = app(MIB).await;
    let uri = "/api/admin/files/upload/initiate?path=gap.bin";
    let (_, body) = call(&router, "POST", uri, Some(&admin), Body::empty()).await;
    let upload_id = json(&body)["upload_id"].as_str().unwrap().to_string();

    // Part 2 before part 1 is out of order.
    let uri = format!("/api/admin/files/upload/part?upload_id={upload_id}&part_number=2");
    let (status, _) = call(&router, "PUT", &uri, Some(&admin), "x").await;
    assert_eq!(status, StatusCode::CONFLICT);

    let uri = format!("/api/admin/files/upload?upload_id={upload_id}");
    let (status, _) = call(&router, "DELETE", &uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = call(&router, "DELETE", &uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(files_below(harness.datasets_dir()).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_reports_the_datasets_store() {
    let (harness, router, admin) = app(MIB).await;

    let uri = "/api/admin/files/storage";
    let (status, body) = call(&router, "GET", uri, Some(&admin), Body::empty()).await;

    assert_eq!(status, StatusCode::OK);
    let info = json(&body);
    assert_eq!(info["kind"], "local");
    assert_eq!(
        info["location"].as_str().unwrap(),
        harness.datasets_dir().display().to_string()
    );
}

/// The two route families read and write the same store.
#[tokio::test(flavor = "multi_thread")]
async fn the_dataset_routes_see_a_file_from_the_file_routes() {
    let (_harness, router, admin) = app(MIB).await;
    assert_eq!(
        upload(&router, &admin, "path=shared/a.bin", "abc").await,
        StatusCode::OK
    );

    let uri = "/api/admin/datasets/download?path=shared/a.bin";
    let (status, body) = call(&router, "GET", uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"abc");

    let uri = "/api/admin/datasets?path=shared/a.bin";
    let (status, _) = call(&router, "DELETE", uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(
        download(&router, &admin, "shared/a.bin").await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_route_needs_the_super_user() {
    let (harness, router, _admin) = app(MIB).await;
    seed_files(harness.datasets_dir(), &["keep.txt"]);
    let id = uuid::Uuid::new_v4();
    let routes = [
        ("POST", "/api/admin/files/upload?path=a.txt".to_string()),
        ("GET", "/api/admin/files/download?path=keep.txt".to_string()),
        ("DELETE", "/api/admin/files?path=keep.txt".to_string()),
        ("DELETE", "/api/admin/files?path=*".to_string()),
        (
            "POST",
            "/api/admin/files/upload/initiate?path=a.txt".to_string(),
        ),
        (
            "PUT",
            format!("/api/admin/files/upload/part?upload_id={id}&part_number=1"),
        ),
        (
            "POST",
            format!("/api/admin/files/upload/complete?upload_id={id}"),
        ),
        ("DELETE", format!("/api/admin/files/upload?upload_id={id}")),
        ("GET", "/api/admin/files/storage".to_string()),
    ];

    for (method, uri) in &routes {
        let (status, _) = call(&router, method, uri, None, "x").await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {uri} with no credentials"
        );
        let wrong = basic("nobody", "wrong");
        let (status, _) = call(&router, method, uri, Some(&wrong), "x").await;
        assert_eq!(
            status,
            StatusCode::UNAUTHORIZED,
            "{method} {uri} with wrong credentials"
        );
    }
    assert_eq!(files_below(harness.datasets_dir()), ["keep.txt"]);
}

/// OpenAPI lists the two route families and marks only the dataset routes deprecated.
#[tokio::test(flavor = "multi_thread")]
async fn openapi_marks_only_the_dataset_routes_deprecated() {
    let (_harness, router, _admin) = app(MIB).await;
    let (status, body) = call(&router, "GET", "/openapi.json", None, Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    let spec = json(&body);
    let operations = [
        ("post", "/upload"),
        ("get", "/download"),
        ("delete", ""),
        ("post", "/upload/initiate"),
        ("put", "/upload/part"),
        ("post", "/upload/complete"),
        ("delete", "/upload"),
        ("get", "/storage"),
    ];

    for (method, tail) in operations {
        let pointer = |family: &str| {
            let path = format!("/api/admin/{family}{tail}").replace('/', "~1");
            format!("/paths/{path}/{method}")
        };
        let old = spec
            .pointer(&pointer("datasets"))
            .expect("the dataset route stays");
        assert_eq!(old["deprecated"], true, "{method} datasets{tail}");
        let new = spec
            .pointer(&pointer("files"))
            .expect("the file route exists");
        assert_ne!(new["deprecated"], true, "{method} files{tail}");
    }
}
