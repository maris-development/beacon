//! Tests for the `/api/admin/files` routes: upload, download, delete, chunked
//! upload and storage.
//!
//! The HTTP tests drive the real router over a temp datasets directory.

mod common;
#[path = "support/failing_store.rs"]
mod failing_store;
#[path = "support/http.rs"]
mod http;

use std::sync::Arc;

use ::axum::{body::Body, http::StatusCode, Router};
use beacon_server::axum::setup_router;
use beacon_server::server::files;
use common::basic;
use http::{files_below, request, seed_files, send};
use object_store::{path::Path as StorePath, ObjectStore, ObjectStoreExt};
use serde_json::json;

const MIB: u64 = 1024 * 1024;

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

async fn call(
    router: &Router,
    method: &str,
    uri: &str,
    auth: Option<&str>,
    body: impl Into<Body>,
) -> (StatusCode, Vec<u8>) {
    // A URI does not accept a bare bracket.
    let uri = uri.replace('[', "%5B").replace(']', "%5D");
    send(router, request(method, &uri, auth, body.into())).await
}

async fn upload(router: &Router, admin: &str, query: &str, body: impl Into<Body>) -> StatusCode {
    let uri = format!("/api/admin/files/upload?{query}");
    call(router, "POST", &uri, Some(admin), body).await.0
}

async fn download(router: &Router, admin: &str, path: &str) -> (StatusCode, Vec<u8>) {
    let uri = format!("/api/admin/files/download?path={path}");
    call(router, "GET", &uri, Some(admin), Body::empty()).await
}

async fn delete(router: &Router, admin: &str, path: &str) -> (StatusCode, serde_json::Value) {
    let uri = format!("/api/admin/files?path={path}");
    let (status, body) = call(router, "DELETE", &uri, Some(admin), Body::empty()).await;
    (status, parse(&body))
}

/// The JSON of `body`, or null for a body that is not JSON.
fn parse(body: &[u8]) -> serde_json::Value {
    serde_json::from_slice(body).unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread")]
async fn upload_and_download_keep_a_file_of_each_format() {
    let (harness, router, admin) = app(MIB).await;

    // An unknown extension and no extension are valid.
    let uri = "/api/admin/files/upload?path=misc/blob.xyz123";
    let (status, body) = call(&router, "POST", uri, Some(&admin), "\u{0}\u{1}random").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        parse(&body),
        json!({ "path": "misc/blob.xyz123", "size": 8 })
    );
    assert_eq!(
        upload(&router, &admin, "path=notes/README", "one").await,
        StatusCode::OK
    );
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["misc/blob.xyz123", "notes/README"]
    );
    let (status, body) = download(&router, &admin, "misc/blob.xyz123").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, b"\0\x01random");
    assert_eq!(
        download(&router, &admin, "misc/absent").await.0,
        StatusCode::NOT_FOUND
    );

    // A second upload needs `overwrite`.
    let status = upload(&router, &admin, "path=notes/README", "two").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(download(&router, &admin, "notes/README").await.1, b"one");
    let status = upload(&router, &admin, "path=notes/README&overwrite=true", "two").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(download(&router, &admin, "notes/README").await.1, b"two");
}

/// 12 MiB is more than two parts of the multipart writer.
#[tokio::test(flavor = "multi_thread")]
async fn upload_streams_a_large_body_and_enforces_the_size_cap() {
    let (harness, router, admin) = app(16 * MIB).await;
    let stream = |chunks: u8| {
        let chunk = |n: u8| Ok::<_, std::io::Error>(vec![n; MIB as usize]);
        Body::from_stream(futures::stream::iter((0..chunks).map(chunk)))
    };

    assert_eq!(
        upload(&router, &admin, "path=big.bin", stream(12)).await,
        StatusCode::OK
    );
    let (_, body) = download(&router, &admin, "big.bin").await;
    assert_eq!(body.len() as u64, 12 * MIB);
    let in_sequence = body
        .chunks(MIB as usize)
        .enumerate()
        .all(|(n, part)| part.iter().all(|byte| *byte == n as u8));
    assert!(in_sequence, "the stored bytes differ from the sent bytes");

    let status = upload(&router, &admin, "path=huge.bin", stream(20)).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(files_below(harness.datasets_dir()), ["big.bin"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_removes_a_plain_path_or_each_glob_match() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(
        harness.datasets_dir(),
        &[
            "plain/a.csv",
            "star/a.csv",
            "star/sub/b.csv",
            "star/c.txt",
            "deep/2023/a.csv",
            "deep/b.csv",
            "deep/c.txt",
        ],
    );

    // A plain path answers 204 with no body.
    assert_eq!(
        delete(&router, &admin, "plain/a.csv").await,
        (StatusCode::NO_CONTENT, json!(null))
    );
    assert_eq!(
        delete(&router, &admin, "plain/a.csv").await.0,
        StatusCode::NOT_FOUND
    );

    // `*` matches across `/`, as it does in a dataset listing.
    let (status, report) = delete(&router, &admin, "star/*.csv").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        report,
        json!({ "deleted": ["star/a.csv", "star/sub/b.csv"], "failed": [] })
    );

    // `**/` also matches zero folders.
    let (status, report) = delete(&router, &admin, "deep/**/*.csv").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(report["deleted"], json!(["deep/2023/a.csv", "deep/b.csv"]));
    assert!(
        harness.datasets_dir().join("deep/2023").is_dir(),
        "the empty folder stays"
    );

    // No match and a syntax error delete nothing.
    assert_eq!(
        delete(&router, &admin, "star/*.csv").await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        delete(&router, &admin, "star/[c.txt").await.0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["deep/c.txt", "star/c.txt"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn each_route_refuses_a_path_outside_the_root_or_in_the_internal_folder() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(
        harness.datasets_dir(),
        &["__beacon__/state.json", "keep.txt"],
    );
    // A file next to the datasets directory, outside the root.
    let outside = harness.datasets_dir().parent().unwrap().join("outside.txt");
    std::fs::write(&outside, b"x").unwrap();

    for path in [
        "../outside.txt",
        "a/../../outside.txt",
        "/etc/passwd",
        "__beacon__/state.json",
    ] {
        let query = format!("path={path}&overwrite=true");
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
        let uri = format!("/api/admin/files/upload/initiate?{query}");
        let (status, _) = call(&router, "POST", &uri, Some(&admin), Body::empty()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "initiate {path}");
    }
    for pattern in [
        "../*.txt",
        "a/*/../../../*.txt",
        "/*.txt",
        "..%5C*.txt",
        "file:///*.txt",
        "__beacon__/*",
    ] {
        assert_eq!(
            delete(&router, &admin, pattern).await.0,
            StatusCode::BAD_REQUEST,
            "{pattern}"
        );
    }

    // A glob over the root does not reach the internal folder.
    let (status, report) = delete(&router, &admin, "**/*").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(report["deleted"], json!(["keep.txt"]));
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["__beacon__/state.json"]
    );
    assert!(outside.exists());
}

/// One failed delete does not stop the other deletes, and the report names it.
#[tokio::test]
async fn a_failed_delete_is_reported_next_to_the_deleted_files() {
    let store: Arc<dyn ObjectStore> =
        Arc::new(failing_store::FailingDeleteStore::new("folder/b.csv"));
    for path in ["folder/a.csv", "folder/b.csv", "folder/c.csv"] {
        store.put(&StorePath::from(path), "x".into()).await.unwrap();
    }

    let report = files::delete_datasets_matching(&store, "folder/*.csv")
        .await
        .expect("the pattern resolves");

    assert_eq!(report.deleted, ["folder/a.csv", "folder/c.csv"]);
    assert_eq!(report.failed.len(), 1);
    assert_eq!(report.failed[0].path, "folder/b.csv");
    assert!(report.failed[0].error.contains("delete refused"));
    assert!(store.head(&StorePath::from("folder/b.csv")).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunked_upload_stores_the_parts_or_stops_on_abort() {
    let (harness, router, admin) = app(MIB).await;
    let initiate = |path: &'static str| {
        let (router, admin) = (router.clone(), admin.clone());
        async move {
            let uri = format!("/api/admin/files/upload/initiate?path={path}");
            let (status, body) = call(&router, "POST", &uri, Some(&admin), Body::empty()).await;
            assert_eq!(status, StatusCode::OK);
            assert!(parse(&body)["part_size"].as_u64().unwrap() > 0);
            parse(&body)["upload_id"].as_str().unwrap().to_string()
        }
    };
    let part = |id: String, number: u32, bytes: &'static str| {
        let (router, admin) = (router.clone(), admin.clone());
        async move {
            let uri = format!("/api/admin/files/upload/part?upload_id={id}&part_number={number}");
            call(&router, "PUT", &uri, Some(&admin), bytes).await.0
        }
    };

    // Parts in sequence, then complete.
    let id = initiate("big/archive.tar.zst").await;
    assert_eq!(
        part(id.clone(), 1, "part-one-").await,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        part(id.clone(), 2, "part-two").await,
        StatusCode::NO_CONTENT
    );
    let uri = format!("/api/admin/files/upload/complete?upload_id={id}");
    let (status, body) = call(&router, "POST", &uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        parse(&body),
        json!({ "path": "big/archive.tar.zst", "size": 17 })
    );
    let (_, body) = download(&router, &admin, "big/archive.tar.zst").await;
    assert_eq!(body, b"part-one-part-two");

    // A part out of sequence is refused; an abort ends the session.
    let id = initiate("gap.bin").await;
    assert_eq!(part(id.clone(), 2, "x").await, StatusCode::CONFLICT);
    let uri = format!("/api/admin/files/upload?upload_id={id}");
    let (status, _) = call(&router, "DELETE", &uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(part(id, 1, "x").await, StatusCode::NOT_FOUND);
    assert_eq!(files_below(harness.datasets_dir()), ["big/archive.tar.zst"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_route_needs_the_super_user() {
    let (harness, router, admin) = app(MIB).await;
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

    let wrong = basic("nobody", "wrong");
    for (method, uri) in &routes {
        for auth in [None, Some(wrong.as_str())] {
            let (status, _) = call(&router, method, uri, auth, "x").await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "{method} {uri} as {auth:?}"
            );
        }
    }
    assert_eq!(files_below(harness.datasets_dir()), ["keep.txt"]);

    // The super-user reads the storage of the datasets store.
    let uri = "/api/admin/files/storage";
    let (status, body) = call(&router, "GET", uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(parse(&body)["kind"], "local");
    assert_eq!(
        parse(&body)["location"].as_str().unwrap(),
        harness.datasets_dir().display().to_string()
    );
}

/// The dataset routes still answer; OpenAPI marks only them deprecated.
#[tokio::test(flavor = "multi_thread")]
async fn the_dataset_routes_stay_and_are_deprecated() {
    let (harness, router, admin) = app(MIB).await;
    seed_files(
        harness.datasets_dir(),
        &["ctd/a.csv", "ctd/b.csv", "ctd/c.csv"],
    );

    let uri = "/api/admin/datasets?path=ctd/a.csv";
    let (status, _) = call(&router, "DELETE", uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let uri = "/api/admin/datasets?path=ctd/[bc].csv";
    let (status, body) = call(&router, "DELETE", uri, Some(&admin), Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(parse(&body)["deleted"], json!(["ctd/b.csv", "ctd/c.csv"]));

    let (status, body) = call(&router, "GET", "/openapi.json", None, Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    let spec = parse(&body);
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
