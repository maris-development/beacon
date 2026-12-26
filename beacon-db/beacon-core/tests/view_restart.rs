//! A view that does not load at the start keeps its name, and loads at a later query.

use crate::common;

use common::{column_strings, restartable_runtime, scalar_i64, TestRuntime};

async fn runtime(tag: &str) -> TestRuntime {
    restartable_runtime(tag, |builder| builder).await
}

async fn error_of(rt: &TestRuntime, sql: &str) -> String {
    match rt.try_sql(sql).await {
        Ok(_) => panic!("`{sql}` should fail"),
        Err(error) => format!("{error:#}"),
    }
}

async fn tables(rt: &TestRuntime) -> Vec<String> {
    let rows = rt
        .sql(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'public' ORDER BY table_name",
        )
        .await;
    column_strings(&rows, 0)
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
    let error = error_of(&rt, "SELECT count(*) FROM v").await;
    assert!(error.contains("the view 'v' does not load"), "{error}");
    assert!(!tables(&rt).await.contains(&"v".to_string()));

    rt.sql("CREATE TABLE t AS SELECT 1 AS id").await;
    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM v").await), 1);
    assert!(tables(&rt).await.contains(&"v".to_string()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_that_does_not_load_breaks_no_listing() {
    let rt = view_without_its_table("view-listing").await;
    for sql in [
        "SHOW TABLES",
        "SELECT * FROM information_schema.columns",
        "SELECT * FROM information_schema.views",
    ] {
        rt.sql(sql).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_that_does_not_load_can_go() {
    let rt = view_without_its_table("view-drop").await;
    let error = error_of(&rt, "CREATE VIEW v AS SELECT 1 AS id").await;
    assert!(error.contains("already exists"), "{error}");
    rt.sql("DROP VIEW v").await;
    let error = error_of(&rt, "DROP VIEW v").await;
    assert!(error.contains("does not exist"), "{error}");

    let rt = rt.restart().await;
    rt.sql("CREATE TABLE t AS SELECT 1 AS id").await;
    let error = error_of(&rt, "SELECT * FROM v").await;
    assert!(error.contains("not found"), "{error}");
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
    assert!(tables(&rt).await.contains(&"a_top".to_string()));
    assert_eq!(scalar_i64(&rt.sql("SELECT id FROM a_top").await), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn views_that_read_each_other_give_an_error() {
    let rt = runtime("view-cycle").await;
    rt.sql("CREATE VIEW a AS SELECT 1 AS id").await;
    rt.sql("CREATE VIEW b AS SELECT id FROM a").await;
    rt.sql("CREATE OR REPLACE VIEW a AS SELECT id FROM b").await;
    let rt = rt.restart().await;
    let error = error_of(&rt, "SELECT * FROM a").await;
    assert!(error.contains("the view 'a' reads itself"), "{error}");
}
