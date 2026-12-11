//! Tests for `DELETE /api/admin/datasets` with a plain path and with a glob pattern.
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
use beacon_server::server::files::{self, FileError};
use common::basic;
use http::{files_below, request, seed_files, send};
use object_store::{path::Path as StorePath, ObjectStore, ObjectStoreExt};

/// A router over a server whose datasets directory holds `paths`.
async fn app_with(paths: &[&str]) -> (common::TestServer, Router, String) {
    let harness = common::test_server().await;
    seed_files(harness.datasets_dir(), paths);
    let config = harness.server.config().clone();
    let router = setup_router(harness.server.clone(), config.clone()).unwrap();
    let admin = basic(&config.admin.username, &config.admin.password);
    (harness, router, admin)
}

async fn delete(router: &Router, admin: Option<&str>, path: &str) -> (StatusCode, Vec<u8>) {
    // A URI does not accept a bare bracket.
    let path = path.replace('[', "%5B").replace(']', "%5D");
    let uri = format!("/api/admin/datasets?path={path}");
    send(router, request("DELETE", &uri, admin, Body::empty())).await
}

/// The `deleted` list of a pattern response.
fn deleted(body: &[u8]) -> Vec<String> {
    let parsed: serde_json::Value = serde_json::from_slice(body).unwrap();
    parsed["deleted"]
        .as_array()
        .expect("the body has a `deleted` list")
        .iter()
        .map(|path| path.as_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_path_deletes_one_file_with_no_body() {
    let (harness, router, admin) = app_with(&["ctd/a.nc", "ctd/b.nc"]).await;

    let (status, body) = delete(&router, Some(&admin), "ctd/a.nc").await;

    assert_eq!(status, StatusCode::NO_CONTENT);
    assert!(body.is_empty());
    assert_eq!(files_below(harness.datasets_dir()), ["ctd/b.nc"]);

    let (status, _) = delete(&router, Some(&admin), "ctd/a.nc").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// `*` matches across `/`, as it does in a dataset listing.
#[tokio::test(flavor = "multi_thread")]
async fn a_star_pattern_deletes_each_match_and_lists_it() {
    let (harness, router, admin) = app_with(&[
        "folder/a.nc",
        "folder/b.nc",
        "folder/sub/c.nc",
        "folder/d.parquet",
        "other/e.nc",
    ])
    .await;

    let (status, body) = delete(&router, Some(&admin), "folder/*.nc").await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        deleted(&body),
        ["folder/a.nc", "folder/b.nc", "folder/sub/c.nc"]
    );
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["folder/d.parquet", "other/e.nc"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pattern_across_folders_deletes_each_match() {
    let (harness, router, admin) = app_with(&[
        "data/2023/a.parquet",
        "data/2024/q1/b.parquet",
        "data/2024/q1/b.nc",
        "data/c.parquet",
        "elsewhere/d.parquet",
    ])
    .await;

    let (status, body) = delete(&router, Some(&admin), "data/**/*.parquet").await;

    assert_eq!(status, StatusCode::OK);
    // `**/` also matches zero folders, as it does in a dataset listing.
    assert_eq!(
        deleted(&body),
        [
            "data/2023/a.parquet",
            "data/2024/q1/b.parquet",
            "data/c.parquet"
        ]
    );
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["data/2024/q1/b.nc", "elsewhere/d.parquet"]
    );
    // The empty folder stays.
    assert!(harness.datasets_dir().join("data/2023").is_dir());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pattern_with_no_match_is_not_found() {
    let (harness, router, admin) = app_with(&["folder/a.nc"]).await;

    let (status, _) = delete(&router, Some(&admin), "folder/*.parquet").await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(files_below(harness.datasets_dir()), ["folder/a.nc"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pattern_cannot_leave_the_datasets_root() {
    let (harness, router, admin) = app_with(&["folder/a.nc"]).await;
    // A file next to the datasets directory, outside the root.
    let outside = harness.datasets_dir().parent().unwrap().join("outside.nc");
    std::fs::write(&outside, b"x").unwrap();

    for pattern in [
        "../*.nc",
        "folder/../../*.nc",
        "folder/*/../../../*.nc",
        "/*.nc",
        "..%5C*.nc",
        "file:///*.nc",
    ] {
        let (status, _) = delete(&router, Some(&admin), pattern).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "pattern `{pattern}`");
    }

    assert!(outside.exists());
    assert_eq!(files_below(harness.datasets_dir()), ["folder/a.nc"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pattern_never_deletes_internal_files() {
    let (harness, router, admin) = app_with(&["a.nc", "__beacon__/state.bin"]).await;

    let (status, _) = delete(&router, Some(&admin), "__beacon__/*").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, body) = delete(&router, Some(&admin), "**/*").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted(&body), ["a.nc"]);
    assert_eq!(
        files_below(harness.datasets_dir()),
        ["__beacon__/state.bin"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pattern_needs_the_admin_credentials() {
    let (harness, router, _admin) = app_with(&["folder/a.nc"]).await;

    let (status, _) = delete(&router, None, "folder/*.nc").await;

    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(files_below(harness.datasets_dir()), ["folder/a.nc"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_invalid_pattern_is_a_bad_request() {
    let (harness, router, admin) = app_with(&["folder/a.nc"]).await;

    let (status, _) = delete(&router, Some(&admin), "folder/[a.nc").await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(files_below(harness.datasets_dir()), ["folder/a.nc"]);
}

/// One failed delete does not stop the other deletes, and the report names it.
#[tokio::test]
async fn a_failed_delete_is_reported_next_to_the_deleted_files() {
    let store: Arc<dyn ObjectStore> =
        Arc::new(failing_store::FailingDeleteStore::new("folder/b.nc"));
    for path in ["folder/a.nc", "folder/b.nc", "folder/c.nc"] {
        store.put(&StorePath::from(path), "x".into()).await.unwrap();
    }

    let report = files::delete_datasets_matching(&store, "folder/*.nc")
        .await
        .expect("the pattern resolves");

    assert_eq!(report.deleted, ["folder/a.nc", "folder/c.nc"]);
    assert_eq!(report.failed.len(), 1);
    assert_eq!(report.failed[0].path, "folder/b.nc");
    assert!(report.failed[0].error.contains("delete refused"));
    assert!(store.head(&StorePath::from("folder/b.nc")).await.is_ok());
    assert!(store.head(&StorePath::from("folder/a.nc")).await.is_err());
}

#[tokio::test]
async fn a_pattern_with_no_match_deletes_nothing_in_the_store() {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    store
        .put(&StorePath::from("folder/a.nc"), "x".into())
        .await
        .unwrap();

    let result = files::delete_datasets_matching(&store, "folder/*.csv").await;

    assert!(matches!(result, Err(FileError::NotFound(_))));
}
