//! The crawler DDL surface itself — `CREATE`/`RUN`/`SHOW`/`DROP CRAWLER` as
//! statements — as opposed to the discovery behaviour the `crawler_*` tests
//! cover.
//!
//! `RUN CRAWLER` returns its crawl report as a result set, and `SHOW CRAWLERS`
//! renders the full definition (options as JSON), so this is API surface the
//! admin endpoints translate straight to JSON.

use crate::common;

use common::{column_strings, restartable_runtime, runtime, scalar_i64, total_rows, write_file};
use datafusion::arrow::array::UInt64Array;

#[tokio::test(flavor = "multi_thread")]
async fn run_crawler_returns_the_crawl_report() {
    let rt = runtime("crawler-report").await;
    write_file(&rt.datasets_dir().join("rpt_src/a.csv"), "v\n1\n");

    rt.sql("CREATE CRAWLER rptc ON 'rpt_src/'").await;
    let report = rt.sql("RUN CRAWLER rptc").await;

    assert_eq!(total_rows(&report), 1, "one report row per run");
    let schema = report[0].schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        vec![
            "crawler",
            "discovered",
            "created",
            "updated",
            "skipped",
            "failed",
            "skipped_files"
        ]
    );

    assert_eq!(column_strings(&report, 0), vec!["rptc"]);
    let discovered = report[0]
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("discovered is UInt64")
        .value(0);
    assert_eq!(discovered, 1, "the single CSV table should be discovered");

    let created: Vec<String> =
        serde_json::from_str(&column_strings(&report, 2)[0]).expect("created is a JSON list");
    assert_eq!(created, vec!["rpt_src"], "the discovered table is reported");

    // And the discovered table is really there.
    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM rpt_src").await), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn show_crawlers_renders_the_definition() {
    let rt = runtime("crawler-show").await;

    rt.sql("CREATE CRAWLER showc ON 'show_src/'").await;
    let rows = rt.sql("SHOW CRAWLERS").await;

    assert_eq!(total_rows(&rows), 1);
    let schema = rows[0].schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(
        names,
        vec![
            "name",
            "target_prefix",
            "format_filter",
            "detect_partitions",
            "schedule_secs",
            "event_driven",
            "table_naming",
            "options"
        ]
    );
    assert_eq!(column_strings(&rows, 0), vec!["showc"]);
    assert_eq!(column_strings(&rows, 1), vec!["show_src/"]);

    // Options render as a JSON object (empty here), not a debug string.
    let options: serde_json::Value =
        serde_json::from_str(&column_strings(&rows, 7)[0]).expect("options should be JSON");
    assert!(options.is_object(), "options should be a JSON object");
}

/// A quoted crawler name must be stored (and looked up) by its bare value.
/// Regression: the parsed identifier used to be lowered via `Display`, which
/// re-adds the SQL quotes, so `SHOW CRAWLERS` reported `"qc1"` and the
/// unquoted name did not resolve.
#[tokio::test(flavor = "multi_thread")]
async fn quoted_crawler_name_round_trips_unquoted() {
    let rt = runtime("crawler-quoted-name").await;
    write_file(&rt.datasets_dir().join("q_src/a.csv"), "v\n1\n");

    rt.sql("CREATE CRAWLER \"qc1\" ON 'q_src/'").await;

    assert_eq!(
        column_strings(&rt.sql("SHOW CRAWLERS").await, 0),
        vec!["qc1"],
        "the stored name must be the bare identifier value, not `\"qc1\"`"
    );

    // Quoted and unquoted references resolve to the same crawler.
    rt.sql("RUN CRAWLER qc1").await;
    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM q_src").await), 1);

    rt.sql("DROP CRAWLER \"qc1\"").await;
    assert_eq!(
        total_rows(&rt.sql("SHOW CRAWLERS").await),
        0,
        "the quoted DROP should remove the crawler"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_crawler_removes_it_and_unknown_names_error() {
    let rt = runtime("crawler-drop").await;

    rt.sql("CREATE CRAWLER dropc ON 'drop_src/'").await;
    assert_eq!(total_rows(&rt.sql("SHOW CRAWLERS").await), 1);

    rt.sql("DROP CRAWLER dropc").await;
    assert_eq!(total_rows(&rt.sql("SHOW CRAWLERS").await), 0);

    assert!(
        rt.try_sql("RUN CRAWLER dropc").await.is_err(),
        "running a dropped crawler should fail"
    );
    assert!(
        rt.try_sql("DROP CRAWLER never_existed").await.is_err(),
        "dropping an unknown crawler should fail"
    );
}

/// `CREATE CRAWLER` refuses a name that exists, as `CREATE VIEW` does, so a second definition
/// does not silently replace the first. `CREATE OR REPLACE CRAWLER` replaces on purpose.
#[tokio::test(flavor = "multi_thread")]
async fn create_crawler_refuses_a_taken_name_unless_it_replaces() {
    let rt = runtime("crawler-replace").await;
    rt.sql("CREATE CRAWLER dupc ON 'first/'").await;

    let error = rt
        .try_sql("CREATE CRAWLER dupc ON 'second/'")
        .await
        .expect_err("a second CREATE CRAWLER must fail");
    assert!(error.to_string().contains("already exists"), "{error}");
    let shown = rt.sql("SHOW CRAWLERS").await;
    assert!(column_strings(&shown, 1).contains(&"first/".to_string()), "the first definition stays");

    rt.sql("CREATE OR REPLACE CRAWLER dupc ON 'second/'").await;
    let shown = rt.sql("SHOW CRAWLERS").await;
    assert!(column_strings(&shown, 1).contains(&"second/".to_string()), "OR REPLACE swaps it");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_crawler_has_one_stored_row() {
    let rt = restartable_runtime("crawler-replace", |b| b).await;
    rt.sql("CREATE CRAWLER c ON 'one/' WITH (null_value 'it''s \\N \"x\"')")
        .await;
    rt.sql("CREATE CRAWLER other ON 'other/'").await;
    rt.sql("CREATE OR REPLACE CRAWLER c ON 'two/' WITH (null_value 'it''s \\N \"y\"')")
        .await;
    let count = "SELECT count(*) FROM __beacon_crawlers WHERE name = 'c'";
    assert_eq!(scalar_i64(&rt.sql(count).await), 1);

    let rt = rt.restart().await;
    let shown = rt.sql("SHOW CRAWLERS").await;
    assert_eq!(column_strings(&shown, 0), ["c", "other"]);
    assert_eq!(column_strings(&shown, 1), ["two/", "other/"]);
    let options: serde_json::Value = serde_json::from_str(&column_strings(&shown, 7)[0]).unwrap();
    assert_eq!(options["null_value"], "it's \\N \"y\"");

    rt.sql("DROP CRAWLER c").await;
    let rt = rt.restart().await;
    assert_eq!(column_strings(&rt.sql("SHOW CRAWLERS").await, 0), ["other"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn crawlers_made_at_the_same_time_all_stay() {
    let rt = restartable_runtime("crawler-parallel", |b| b).await;
    let mut statements = Vec::new();
    for index in 0..8 {
        statements.push(format!("CREATE OR REPLACE CRAWLER c{} ON 'p/'", index % 4));
    }
    let mut runs = Vec::new();
    for statement in &statements {
        runs.push(rt.sql(statement));
    }
    futures::future::join_all(runs).await;

    let count = "SELECT count(*) FROM __beacon_crawlers";
    assert_eq!(scalar_i64(&rt.sql(count).await), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_crawlers_table_always_exists() {
    let rt = restartable_runtime("crawler-table", |b| {
        let crawler = beacon_core::crawler::CrawlerConfig {
            enable: false,
            ..Default::default()
        };
        b.with_read_only(true).with_crawler(crawler)
    })
    .await;
    let count = "SELECT count(*) FROM __beacon_crawlers";
    assert_eq!(scalar_i64(&rt.sql(count).await), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn another_default_schema_keeps_the_crawlers() {
    let rt = restartable_runtime("crawler-schema", |b| b).await;
    rt.sql("CREATE CRAWLER first ON 'first/'").await;
    rt.sql("SET datafusion.catalog.default_schema = 'system'")
        .await;
    rt.sql("DROP CRAWLER first").await;
    rt.sql("CREATE CRAWLER second ON 'second/'").await;
    let rt = rt.restart().await;
    assert_eq!(column_strings(&rt.sql("SHOW CRAWLERS").await, 0), ["second"]);
}
