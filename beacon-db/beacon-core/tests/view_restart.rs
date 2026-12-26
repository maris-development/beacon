//! A view that does not load at the start keeps its name, and loads at a later query.

use crate::common;

use common::{restartable_runtime, scalar_i64, TestRuntime};

async fn runtime(tag: &str) -> TestRuntime {
    restartable_runtime(tag, |builder| builder).await
}

/// Whether the listing of the tables has `name`.
async fn is_listed(rt: &TestRuntime, name: &str) -> bool {
    let tables = rt.strings("SELECT table_name FROM information_schema.tables");
    tables.await.contains(&name.to_string())
}

/// A runtime after a restart, with the view `v` over the table `t`, which does not exist.
async fn view_without_its_table(tag: &str) -> TestRuntime {
    let rt = runtime(tag).await;
    rt.sql("CREATE TABLE t AS SELECT 1 AS id").await;
    rt.sql("CREATE VIEW v AS SELECT id FROM t").await;
    rt.sql("DROP TABLE t").await;
    rt.restart().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_loads_when_its_table_is_back() {
    let rt = view_without_its_table("view-later").await;
    rt.assert_error("SELECT count(*) FROM v", "the view 'v' does not load")
        .await;
    assert!(!is_listed(&rt, "v").await);
    for sql in [
        "SHOW TABLES",
        "SELECT * FROM information_schema.columns",
        "SELECT * FROM information_schema.views",
    ] {
        rt.sql(sql).await;
    }

    rt.sql("CREATE TABLE t AS SELECT 1 AS id").await;
    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM v").await), 1);
    assert!(is_listed(&rt, "v").await);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_that_does_not_load_can_go() {
    let rt = view_without_its_table("view-drop").await;
    rt.assert_error("CREATE VIEW v AS SELECT 1 AS id", "already exists")
        .await;
    rt.sql("DROP VIEW v").await;
    rt.assert_error("DROP VIEW v", "does not exist").await;

    let rt = rt.restart().await;
    rt.sql("CREATE TABLE t AS SELECT 1 AS id").await;
    rt.assert_error("SELECT * FROM v", "not found").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_that_does_not_load_can_be_replaced() {
    let rt = view_without_its_table("view-replace").await;
    rt.sql("CREATE OR REPLACE VIEW v AS SELECT 7 AS id").await;
    assert_eq!(scalar_i64(&rt.sql("SELECT id FROM v").await), 7);
}

/// The name `a_top` comes before the name of the view that it reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_over_a_view_loads_in_each_name_order() {
    let rt = runtime("view-over-view").await;
    rt.sql("CREATE TABLE t AS SELECT 1 AS id").await;
    rt.sql("CREATE VIEW z_base AS SELECT id FROM t").await;
    rt.sql("CREATE VIEW a_top AS SELECT id FROM z_base").await;
    let rt = rt.restart().await;
    assert!(is_listed(&rt, "a_top").await);
    assert_eq!(scalar_i64(&rt.sql("SELECT id FROM a_top").await), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn views_that_read_each_other_give_an_error() {
    let rt = runtime("view-cycle").await;
    rt.sql("CREATE VIEW a AS SELECT 1 AS id").await;
    rt.sql("CREATE VIEW b AS SELECT id FROM a").await;
    rt.sql("CREATE OR REPLACE VIEW a AS SELECT id FROM b").await;
    let rt = rt.restart().await;
    rt.assert_error("SELECT * FROM a", "the view 'a' reads itself")
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_crawler_keeps_a_view_that_does_not_load() {
    let rt = view_without_its_table("view-crawler").await;
    common::write_file(&rt.datasets_dir().join("v/a.csv"), "x\n5\n");
    rt.sql("CREATE CRAWLER c ON 'v/'").await;
    rt.sql("RUN CRAWLER c").await;
    rt.sql("CREATE TABLE t AS SELECT 1 AS id").await;
    rt.sql("SELECT id FROM v").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_over_the_system_schema_loads_at_the_start() {
    let rt = runtime("view-system").await;
    rt.sql("CREATE VIEW v AS SELECT * FROM beacon.system.comments")
        .await;
    let rt = rt.restart().await;
    assert!(is_listed(&rt, "v").await);
}
