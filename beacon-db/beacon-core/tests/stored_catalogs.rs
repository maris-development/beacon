//! An attached catalog is stored in `__beacon_catalogs`, and the next start attaches it again.
//!
//! These tests need no remote. The tests with a live remote are in `beacon-server`.

use crate::common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use beacon_core::attach::ConnectLimits;
use beacon_core::runtime_builder::RuntimeBuilder;
use common::{column_strings, restartable_runtime, scalar_i64, unprivileged, TestRuntime};

const CONNECTION_FAILED: &str =
    "the catalog 'lake' is not available: the connection to the remote failed";

/// A URL that no server listens on.
fn closed_url() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    format!(
        "beacon://127.0.0.1:{}",
        listener.local_addr().unwrap().port()
    )
}

/// A server that accepts each connection and never answers. The counter holds the connections.
async fn silent_remote() -> (String, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "beacon://127.0.0.1:{}",
        listener.local_addr().unwrap().port()
    );
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = accepted.clone();
    tokio::spawn(async move {
        let mut open = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            open.push(socket);
        }
    });
    (url, accepted)
}

fn short_limits(builder: RuntimeBuilder) -> RuntimeBuilder {
    builder.with_connect_limits(ConnectLimits {
        start: Duration::from_millis(500),
        attempt: Duration::from_millis(500),
        retry: Duration::ZERO,
    })
}

/// Adds a row to `__beacon_catalogs`, as an earlier run of Beacon does.
async fn add_row(rt: &TestRuntime, name: &str, catalog_type: &str, definition: &str) {
    rt.sql(&format!(
        "INSERT INTO __beacon_catalogs VALUES ('{name}', '{catalog_type}', '{definition}')"
    ))
    .await;
}

/// A runtime with the stored catalog `lake` for `url`, after a restart.
async fn restarted_with(tag: &str, url: &str) -> TestRuntime {
    let rt = restartable_runtime(tag, short_limits).await;
    add_row(&rt, "lake", "beacon", &format!(r#"{{"url":"{url}"}}"#)).await;
    rt.restart().await
}

async fn stored_names(rt: &TestRuntime) -> Vec<String> {
    let rows = rt
        .sql("SELECT name FROM __beacon_catalogs ORDER BY name")
        .await;
    column_strings(&rows, 0)
}

async fn catalogs(rt: &TestRuntime) -> Vec<String> {
    column_strings(&rt.sql("SHOW CATALOGS").await, 0)
}

async fn error_of(rt: &TestRuntime, sql: &str) -> String {
    match rt.try_sql(sql).await {
        Ok(_) => panic!("`{sql}` should fail"),
        Err(error) => format!("{error:#}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_catalogs_table_exists_and_is_internal() {
    let rt = common::runtime("catalogs-table").await;
    assert!(stored_names(&rt).await.is_empty());
    assert!(rt
        .try_sql_as("SELECT * FROM __beacon_catalogs", unprivileged())
        .await
        .is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_attach_stores_no_row() {
    let rt = common::runtime("failed-attach").await;
    rt.try_sql(&format!("ATTACH '{}' AS lake", closed_url()))
        .await
        .unwrap_err();
    assert!(stored_names(&rt).await.is_empty());
    assert_eq!(catalogs(&rt).await, ["beacon"]);
}

/// Each form of the URL is valid, so the closed port is the only problem.
#[tokio::test(flavor = "multi_thread")]
async fn no_error_shows_the_credentials_of_the_url() {
    let rt = common::runtime("attach-url").await;
    let with_password = closed_url().replace("beacon://", "beacon://user:hidden@");
    for url in [
        with_password.clone(),
        format!("{with_password}/path"),
        format!("{with_password}?key=hidden"),
    ] {
        let error = error_of(&rt, &format!("ATTACH '{url}' AS lake")).await;
        assert!(error.contains("failed to connect"), "{error}");
        assert!(!error.contains("hidden"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_attach_takes_its_credentials_from_one_place() {
    let (url, accepted) = silent_remote().await;
    let rt = common::runtime("attach-url-options").await;
    let with_password = url.replace("beacon://", "beacon://user:hidden@");
    let sql = format!("ATTACH '{with_password}' AS lake WITH ('token' 'hidden')");
    let error = error_of(&rt, &sql).await;
    assert!(
        error.contains("credentials in its URL and in its options"),
        "{error}"
    );
    assert!(!error.contains("hidden"), "{error}");
    assert_eq!(accepted.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn detach_of_an_unknown_name_fails() {
    let rt = common::runtime("detach-unknown").await;
    let error = error_of(&rt, "DETACH nope").await;
    assert!(
        error.contains("no catalog named 'nope' is attached"),
        "{error}"
    );

    rt.sql("DROP TABLE __beacon_catalogs").await;
    let error = error_of(&rt, "DETACH nope").await;
    assert!(
        error.contains("no catalog named 'nope' is attached"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remote_that_is_down_does_not_stop_the_start() {
    let url = closed_url();
    let rt = restarted_with("remote-down", &url).await;
    assert_eq!(catalogs(&rt).await, ["beacon", "lake"]);

    let error = error_of(&rt, "SELECT * FROM lake.public.t").await;
    assert!(error.contains(CONNECTION_FAILED), "{error}");
    assert!(
        !error.contains("127.0.0.1"),
        "the error shows the address: {error}"
    );

    // The name is in use, so another catalog cannot take it.
    let error = error_of(&rt, &format!("ATTACH '{}' AS lake", closed_url())).await;
    assert!(
        error.contains("a catalog named 'lake' is attached already"),
        "{error}"
    );

    rt.sql("DETACH lake").await;
    let rt = rt.restart().await;
    assert_eq!(catalogs(&rt).await, ["beacon"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn each_statement_on_a_catalog_without_connection_gives_the_reason() {
    let rt = restarted_with("statements-down", &closed_url()).await;
    for sql in [
        "SELECT * FROM lake.public.t",
        "DESCRIBE lake.public.t",
        "INSERT INTO lake.public.t VALUES (1)",
        "DROP TABLE lake.public.t",
        "DROP TABLE IF EXISTS lake.public.t",
        "DROP VIEW lake.public.t",
        "DROP VIEW IF EXISTS lake.public.t",
        "COMMENT ON TABLE lake.public.t IS 'x'",
        "COMPACT TABLE lake.public.t",
        "SHOW TABLES FROM lake",
        "SHOW TABLES FROM lake.public",
    ] {
        let error = error_of(&rt, sql).await;
        assert!(error.contains(CONNECTION_FAILED), "`{sql}`: {error}");
    }
    let tables = "SELECT count(*) FROM information_schema.tables \
                  WHERE table_catalog = 'lake' AND table_schema = 'public'";
    assert_eq!(scalar_i64(&rt.sql(tables).await), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn comments_of_a_catalog_without_connection_can_go() {
    let rt = restarted_with("comments-down", &closed_url()).await;
    rt.sql(
        "INSERT INTO __beacon_comments (table_catalog, table_schema, table_name, comment) \
         VALUES ('lake', 'public', 't', 'old')",
    )
    .await;
    rt.sql("COMMENT ON TABLE lake.public.t IS NULL").await;
    let comments = "SELECT count(*) FROM __beacon_comments";
    assert_eq!(scalar_i64(&rt.sql(comments).await), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_listing_starts_no_connection() {
    let (url, accepted) = silent_remote().await;
    let rt = restarted_with("listing-refused", &url).await;
    let before = accepted.load(Ordering::SeqCst);
    let error = rt
        .try_sql_as("SHOW TABLES FROM lake", unprivileged())
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("permission denied"), "{error}");
    assert_eq!(accepted.load(Ordering::SeqCst), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_beacon_cannot_use_does_not_stop_the_start() {
    let rt = restartable_runtime("bad-rows", short_limits).await;
    let url = closed_url();
    let rows = [
        (
            "a",
            "glue",
            format!(r#"{{"url":"{url}"}}"#),
            "its type is unknown",
        ),
        (
            "b",
            "beacon",
            "{".to_string(),
            "its stored definition is not readable",
        ),
        (
            "c",
            "beacon",
            format!(r#"{{"url":"{url}","later":1}}"#),
            "its stored definition is not readable",
        ),
        (
            "d",
            "beacon",
            format!(r#"{{"url":"{url}","options":{{"later":"x"}}}}"#),
            "its stored definition is not readable",
        ),
    ];
    for (name, catalog_type, definition, _) in &rows {
        add_row(&rt, name, catalog_type, definition).await;
    }
    let rt = rt.restart().await;
    assert_eq!(catalogs(&rt).await, ["beacon", "a", "b", "c", "d"]);
    for (name, _, _, reason) in &rows {
        let error = error_of(&rt, &format!("SELECT * FROM {name}.public.t")).await;
        let expected = format!("the catalog '{name}' is not available: {reason}");
        assert!(error.contains(&expected), "{error}");
        rt.sql(&format!("DETACH {name}")).await;
    }
    let rt = rt.restart().await;
    assert_eq!(catalogs(&rt).await, ["beacon"]);
    assert!(stored_names(&rt).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_with_a_reserved_name_is_skipped() {
    let rt = restartable_runtime("reserved-row", short_limits).await;
    rt.sql("CREATE TABLE obs AS SELECT 1 AS id").await;
    let definition = format!(r#"{{"url":"{}"}}"#, closed_url());
    add_row(&rt, "beacon", "beacon", &definition).await;
    let rt = rt.restart().await;
    assert_eq!(catalogs(&rt).await, ["beacon"]);
    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM obs").await), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_waits_for_its_secret() {
    let rt = restartable_runtime("missing-secret", |builder| {
        builder.with_connect_limits(ConnectLimits {
            start: Duration::from_millis(500),
            attempt: Duration::from_millis(500),
            // A long wait shows that a missing secret does not start one.
            retry: Duration::from_secs(600),
        })
    })
    .await;
    let definition = format!(
        r#"{{"url":"{}","credential":{{"secret":"wod"}}}}"#,
        closed_url()
    );
    add_row(&rt, "lake", "beacon", &definition).await;
    let rt = rt.restart().await;

    let error = error_of(&rt, "SELECT * FROM lake.public.t").await;
    assert!(
        error.contains("the catalog 'lake' is not available: its secret does not exist"),
        "{error}"
    );
    rt.sql("CREATE SECRET wod (TYPE BEACON, TOKEN 'invented')")
        .await;
    let error = error_of(&rt, "SELECT * FROM lake.public.t").await;
    assert!(error.contains(CONNECTION_FAILED), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_remote_delays_the_start_by_its_limit_only() {
    let limits = |builder: RuntimeBuilder| {
        builder.with_connect_limits(ConnectLimits {
            start: Duration::from_secs(4),
            attempt: Duration::from_secs(120),
            retry: Duration::ZERO,
        })
    };
    let rt = restartable_runtime("silent-remote", limits).await;
    let mut counters = Vec::new();
    for name in ["a", "b", "c"] {
        let (url, accepted) = silent_remote().await;
        add_row(&rt, name, "beacon", &format!(r#"{{"url":"{url}"}}"#)).await;
        counters.push(accepted);
    }
    let started = Instant::now();
    let rt = rt.restart().await;
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "{:?}",
        started.elapsed()
    );
    for accepted in &counters {
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
    }
    // The connects still run here. They must not keep the lock on the database file.
    let rt = rt.restart().await;
    assert_eq!(catalogs(&rt).await, ["beacon", "a", "b", "c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_connection_waits_before_the_next_try() {
    let (url, accepted) = silent_remote().await;
    let rt = restartable_runtime("retry-wait", |builder| {
        builder.with_connect_limits(ConnectLimits {
            start: Duration::from_secs(10),
            attempt: Duration::from_millis(500),
            retry: Duration::from_secs(600),
        })
    })
    .await;
    add_row(&rt, "lake", "beacon", &format!(r#"{{"url":"{url}"}}"#)).await;
    let rt = rt.restart().await;
    for _ in 0..3 {
        let error = error_of(&rt, "SELECT * FROM lake.public.t").await;
        assert!(error.contains(CONNECTION_FAILED), "{error}");
    }
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detach_finds_its_row_with_another_default_schema() {
    let rt = restarted_with("other-schema", &closed_url()).await;
    rt.sql("SET datafusion.catalog.default_schema = 'system'")
        .await;
    rt.sql("DETACH lake").await;
    let rt = rt.restart().await;
    assert_eq!(catalogs(&rt).await, ["beacon"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_query_does_not_stop_the_try() {
    let (url, accepted) = silent_remote().await;
    let rt = restartable_runtime("cancelled-try", |builder| {
        builder.with_connect_limits(ConnectLimits {
            start: Duration::from_secs(10),
            attempt: Duration::from_secs(2),
            retry: Duration::from_secs(600),
        })
    })
    .await;
    let definition = format!(r#"{{"url":"{url}","credential":{{"secret":"wod"}}}}"#);
    add_row(&rt, "lake", "beacon", &definition).await;
    let rt = rt.restart().await;
    rt.sql("CREATE SECRET wod (TYPE BEACON, TOKEN 'invented')")
        .await;

    let query = rt.try_sql("SELECT * FROM lake.public.t");
    let cancelled = tokio::time::timeout(Duration::from_millis(500), query).await;
    assert!(cancelled.is_err());
    tokio::time::sleep(Duration::from_secs(3)).await;
    let error = error_of(&rt, "SELECT * FROM lake.public.t").await;
    assert!(error.contains(CONNECTION_FAILED), "{error}");
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
}
