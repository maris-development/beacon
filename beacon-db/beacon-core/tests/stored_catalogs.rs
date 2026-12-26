//! `ATTACH` stores a catalog in `__beacon_catalogs`, and the next start attaches it again.
//!
//! The tests use the catalog type `shelf`, which needs no remote.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use beacon_catalog::stored_catalog::ConnectLimits;
use common::shelf::{Gate, ShelfType};
use common::{restartable_runtime, TestRuntime};

const ATTACH: &str = "ATTACH 'https://h:1/a' AS lib WITH ('type' 'shelf', 'token' 'open')";
const READ: &str = "SELECT * FROM lib.public.t";
const CATALOGS: &str = "SHOW CATALOGS";
const DEFINITIONS: &str = "SELECT definition FROM __beacon_catalogs ORDER BY name";
const NO_CONNECTION: &str =
    "the catalog 'lib' is not available: the connection to the remote failed";

const LONG: Duration = Duration::from_secs(600);
const LIMITS: ConnectLimits = ConnectLimits {
    start: Duration::from_millis(500),
    attempt: Duration::from_secs(3),
    retry: Duration::ZERO,
};

/// A runtime with a master key and the type `shelf`.
async fn shelf_runtime(limits: ConnectLimits) -> (TestRuntime, Arc<ShelfType>) {
    let shelf = ShelfType::new();
    let catalog_type = shelf.clone();
    let rt = restartable_runtime("shelf", move |builder| {
        builder
            .with_catalog_type(catalog_type.clone())
            .with_connect_limits(limits)
            .with_secrets_encryption([7; 32])
    })
    .await;
    (rt, shelf)
}

/// Adds a row to `__beacon_catalogs`, as an earlier run of Beacon does.
async fn add_row(rt: &TestRuntime, name: &str, definition: &str) {
    let sql = format!("INSERT INTO __beacon_catalogs VALUES ('{name}', '{definition}')");
    rt.sql(&sql).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_is_back_after_a_restart() {
    let (rt, _) = shelf_runtime(LIMITS).await;
    for sql in [
        "CREATE SECRET one (TYPE BEACON, TOKEN 'open')",
        "CREATE PERSISTENT SECRET two (TYPE BEACON, TOKEN 'open')",
        "ATTACH 'https://h:1/a' AS a WITH ('type' 'Shelf', 'token' 'open')",
        "ATTACH 'https://h:1/a' AS b WITH ('type' 'shelf', 'secret' 'one')",
        "ATTACH 'https://h:1/a' AS c WITH ('type' 'shelf', 'secret' 'two')",
    ] {
        rt.sql(sql).await;
    }
    // A session secret is gone after a restart, so its value is stored and not its name.
    let stored = rt.strings(DEFINITIONS).await;
    assert!(stored[0].contains("encrypted"), "{stored:?}");
    assert!(stored[1].contains("encrypted"), "{stored:?}");
    assert!(stored[2].contains(r#"{"secret":"two"}"#), "{stored:?}");

    let rt = rt.restart().await;
    for name in ["a", "b", "c"] {
        rt.sql(&format!("SELECT * FROM {name}.public.t")).await;
    }
    let expected = "COMPACT TABLE is not supported in the catalog 'a'";
    rt.assert_error("COMPACT TABLE a.public.t", expected).await;

    rt.sql("DETACH a").await;
    let rt = rt.restart().await;
    assert_eq!(rt.strings(CATALOGS).await, ["beacon", "b", "c"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_attach_gives_the_reason_and_stores_nothing() {
    let (rt, _) = shelf_runtime(LIMITS).await;
    for (sql, reason) in [
        (
            "ATTACH 'x://a' AS lib WITH ('type' 'glue')",
            "no catalog type 'glue'; the known types are beacon, shelf",
        ),
        (
            "ATTACH 'shelf://a' AS lib",
            "is not one of beacon, grpc, https, http; for another catalog, add the option 'type'",
        ),
        (
            "ATTACH 'x://a' AS lib WITH ('type' 'shelf', 'token' 'hidden')",
            "the shelf refuses the token",
        ),
        // Port 1 refuses each connection.
        (
            "ATTACH 'beacon://user:hidden@127.0.0.1:1/path?key=hidden' AS lib",
            "failed to connect",
        ),
    ] {
        let error = rt.assert_error(sql, reason).await;
        assert!(!error.contains("hidden"), "{error}");
    }
    assert_eq!(rt.strings(CATALOGS).await, ["beacon"]);
    assert!(rt.strings(DEFINITIONS).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn each_statement_on_a_catalog_without_connection_gives_the_reason() {
    let (rt, shelf) = shelf_runtime(LIMITS).await;
    rt.sql(ATTACH).await;
    shelf.set(Gate::Closed);
    let rt = rt.restart().await;
    for sql in [
        READ,
        "DESCRIBE lib.public.t",
        "INSERT INTO lib.public.t VALUES (1)",
        "DROP TABLE lib.public.t",
        "DROP TABLE IF EXISTS lib.public.t",
        "DROP VIEW lib.public.t",
        "DROP VIEW IF EXISTS lib.public.t",
        "COMMENT ON TABLE lib.public.t IS 'x'",
        "COMPACT TABLE lib.public.t",
        "SHOW TABLES FROM lib",
        "SHOW TABLES FROM lib.public",
    ] {
        let error = rt.assert_error(sql, NO_CONNECTION).await;
        // The full reason can hold an address, so it is only in the log.
        assert!(!error.contains("the shelf is closed"), "{error}");
    }
    rt.sql("SELECT * FROM information_schema.columns").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_without_connection_keeps_its_name_until_its_detach() {
    let (rt, shelf) = shelf_runtime(LIMITS).await;
    rt.sql(ATTACH).await;
    rt.sql("COMMENT ON TABLE lib.public.t IS 'old'").await;
    shelf.set(Gate::Closed);
    let rt = rt.restart().await;
    assert_eq!(rt.strings(CATALOGS).await, ["beacon", "lib"]);
    let other = "ATTACH 'https://other' AS lib WITH ('type' 'shelf', 'token' 'open')";
    let expected = "a catalog named 'lib' is attached already";
    rt.assert_error(other, expected).await;

    rt.sql("COMMENT ON TABLE lib.public.t IS NULL").await;
    let comments = rt.strings("SELECT comment FROM __beacon_comments").await;
    assert!(comments.is_empty(), "{comments:?}");

    // The row does not depend on the default schema.
    rt.sql("SET datafusion.catalog.default_schema = 'system'")
        .await;
    rt.sql("DETACH lib").await;
    let rt = rt.restart().await;
    assert_eq!(rt.strings(CATALOGS).await, ["beacon"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_that_beacon_cannot_use_does_not_stop_the_start() {
    let (rt, _) = shelf_runtime(LIMITS).await;
    let not_readable = "its stored definition is not readable";
    let rows = [
        ("a", r#"{"type":"glue","url":"x"}"#, "its type is unknown"),
        ("b", "{", not_readable),
        ("c", r#"{"type":"shelf","url":"x","later":1}"#, not_readable),
        (
            "d",
            r#"{"type":"shelf","url":"x","options":{"later":"x"}}"#,
            not_readable,
        ),
        (
            "e",
            r#"{"type":"shelf","url":"x","credential":{"encrypted":{"ciphertext":"","nonce":""}}}"#,
            "its credential is not usable; run the same ATTACH again",
        ),
    ];
    for (name, definition, _) in rows {
        add_row(&rt, name, definition).await;
    }
    // This name is reserved, so the start skips the row.
    add_row(&rt, "beacon", r#"{"type":"shelf","url":"x"}"#).await;

    let rt = rt.restart().await;
    let expected = ["beacon", "a", "b", "c", "d", "e"];
    assert_eq!(rt.strings(CATALOGS).await, expected);
    for (name, _, reason) in rows {
        let expected = format!("the catalog '{name}' is not available: {reason}");
        rt.assert_error(&format!("SELECT * FROM {name}.public.t"), &expected)
            .await;
        rt.sql(&format!("DETACH {name}")).await;
    }
    assert_eq!(rt.strings(DEFINITIONS).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_same_attach_replaces_the_credential() {
    let (rt, _) = shelf_runtime(LIMITS).await;
    let old =
        r#"{"type":"shelf","url":"https://h:1/a","credential":{"clear_text":{"token":"old"}}}"#;
    add_row(&rt, "lib", old).await;
    let rt = rt.restart().await;
    rt.assert_error(READ, NO_CONNECTION).await;

    rt.sql(ATTACH).await;
    rt.sql(READ).await;
    let stored = rt.strings(DEFINITIONS).await;
    assert_eq!(stored.len(), 1);
    assert!(stored[0].contains("encrypted"), "{stored:?}");

    // A failed one keeps the catalog and its row.
    let wrong = ATTACH.replace("open", "wrong");
    rt.assert_error(&wrong, "the shelf refuses the token").await;
    assert_eq!(rt.strings(DEFINITIONS).await, stored);
    rt.sql(READ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_remote_does_not_stop_the_start() {
    let limits = ConnectLimits {
        attempt: LONG,
        retry: LONG,
        ..LIMITS
    };
    let (rt, shelf) = shelf_runtime(limits).await;
    rt.sql(ATTACH).await;
    shelf.set(Gate::Hold);
    let rt = rt.restart().await;
    // The connect still runs here. It must not keep the lock on the database file.
    let rt = rt.restart().await;
    // The start did not wait for the end of the try, so the try can still succeed.
    shelf.set(Gate::Open);
    rt.sql(READ).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_try_ends_also_without_its_query() {
    let limits = ConnectLimits {
        retry: LONG,
        ..LIMITS
    };
    let (rt, shelf) = shelf_runtime(limits).await;
    let definition = r#"{"type":"shelf","url":"x","credential":{"secret":"later"}}"#;
    add_row(&rt, "lib", definition).await;
    let rt = rt.restart().await;
    rt.assert_error(READ, "its secret does not exist").await;

    // A missing secret starts no wait, so this query connects at once.
    rt.sql("CREATE SECRET later (TYPE BEACON, TOKEN 'open')")
        .await;
    shelf.set(Gate::Hold);
    tokio::select! {
        _ = rt.try_sql(READ) => panic!("the shelf is silent"),
        () = shelf.opened(1) => {}
    }
    // The `select!` dropped the query. Its try fails at the time limit, and then the wait starts.
    rt.assert_error(READ, NO_CONNECTION).await;
    shelf.set(Gate::Open);
    rt.assert_error(READ, NO_CONNECTION).await;
    assert_eq!(shelf.opens(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn detach_works_without_the_internal_table() {
    let (rt, _) = shelf_runtime(LIMITS).await;
    rt.sql(ATTACH).await;
    rt.sql("DROP TABLE __beacon_catalogs").await;
    rt.sql("DETACH lib").await;
    let expected = "no catalog named 'lib' is attached";
    rt.assert_error("DETACH lib", expected).await;
    rt.sql(ATTACH).await;
    assert_eq!(rt.strings(DEFINITIONS).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detach_during_the_same_attach_wins() {
    let (rt, shelf) = shelf_runtime(LIMITS).await;
    rt.sql(ATTACH).await;
    shelf.set(Gate::Hold);
    let detach = async {
        shelf.opened(2).await;
        rt.sql("DETACH lib").await;
        shelf.set(Gate::Open);
    };
    let expected = "the catalog 'lib' changed during the ATTACH";
    tokio::join!(rt.assert_error(ATTACH, expected), detach);
    assert_eq!(rt.strings(CATALOGS).await, ["beacon"]);
    assert!(rt.strings(DEFINITIONS).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_attach_leaves_nothing() {
    let (rt, shelf) = shelf_runtime(LIMITS).await;
    shelf.set(Gate::Hold);
    let cancel = async {
        shelf.opened(1).await;
        for running in rt.runtime.running_queries() {
            assert!(rt.runtime.cancel_query(running.query_id));
        }
    };
    let (attach, ()) = tokio::join!(rt.try_sql(ATTACH), cancel);
    assert!(attach.is_err());
    shelf.set(Gate::Open);
    assert_eq!(rt.strings(CATALOGS).await, ["beacon"]);
    assert!(rt.strings(DEFINITIONS).await.is_empty());
}

/// The internal table gets other columns during the open, so the row does not store.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_save_detaches_the_catalog() {
    let (rt, shelf) = shelf_runtime(LIMITS).await;
    shelf.set(Gate::Hold);
    let change = async {
        shelf.opened(1).await;
        rt.sql("DROP TABLE __beacon_catalogs").await;
        rt.sql("CREATE TABLE __beacon_catalogs (other BIGINT)")
            .await;
        shelf.set(Gate::Open);
    };
    let expected = "failed to store the catalog 'lib'";
    tokio::join!(rt.assert_error(ATTACH, expected), change);
    assert_eq!(rt.strings(CATALOGS).await, ["beacon"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_loads_after_its_catalog() {
    let (rt, shelf) = shelf_runtime(LIMITS).await;
    rt.sql(ATTACH).await;
    rt.sql("CREATE VIEW v AS SELECT id FROM lib.public.t").await;
    let rt = rt.restart().await;
    let listed = "SELECT table_name FROM information_schema.tables WHERE table_name = 'v'";
    assert_eq!(rt.strings(listed).await, ["v"]);

    shelf.set(Gate::Closed);
    let rt = rt.restart().await;
    rt.assert_error("SELECT * FROM v", NO_CONNECTION).await;
    shelf.set(Gate::Open);
    rt.sql("SELECT * FROM v").await;
}
