//! `CREATE EXTERNAL TABLE`: registering datasets-store locations as named
//! tables. Locations are relative to the default (datasets) store, resolved
//! through the same root-store machinery as the `read_*` functions.
//!
//! The NetCDF variant has its own test (`explain_analyze_external_netcdf`); this
//! file covers the listing-based formats and the drop/re-register lifecycle.

use crate::common;

use common::{runtime, scalar_i64, total_rows, write_file};

fn parquet_fixture() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("workspace root")
        .join("test-datasets/test_file.parquet")
}

#[tokio::test(flavor = "multi_thread")]
async fn csv_external_table_over_a_directory() {
    let rt = runtime("ext-csv-dir").await;
    write_file(&rt.datasets_dir().join("obs/one.csv"), "v,name\n1,a\n2,b\n");
    write_file(&rt.datasets_dir().join("obs/two.csv"), "v,name\n3,c\n");

    rt.sql("CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION 'obs/'")
        .await;

    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM obs").await),
        3,
        "the directory location should scan both files"
    );
    assert_eq!(
        scalar_i64(&rt.sql("SELECT v FROM obs WHERE name = 'c'").await),
        3,
        "predicates should work over the external table"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn csv_external_table_over_a_single_file() {
    let rt = runtime("ext-csv-file").await;
    write_file(&rt.datasets_dir().join("solo.csv"), "v,name\n7,x\n");

    rt.sql("CREATE EXTERNAL TABLE solo STORED AS CSV LOCATION 'solo.csv'")
        .await;

    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM solo").await), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn csv_external_table_over_several_locations() {
    let rt = runtime("ext-csv-locations").await;
    write_file(&rt.datasets_dir().join("north/a.csv"), "v,name
1,a
2,b
");
    write_file(&rt.datasets_dir().join("south/b.csv"), "v,name
3,c
");
    write_file(&rt.datasets_dir().join("west/c.csv"), "v,name
4,d
");

    rt.sql("CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION ('north/', 'south/b.csv')")
        .await;

    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM obs").await),
        3,
        "the table should read the folder and the file, and not the other folder"
    );
    assert_eq!(
        scalar_i64(&rt.sql("SELECT v FROM obs WHERE name = 'c'").await),
        3
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn overlapping_locations_read_each_file_once() {
    let rt = runtime("ext-csv-overlap").await;
    write_file(&rt.datasets_dir().join("obs/a.csv"), "v,name
1,a
2,b
");

    rt.sql("CREATE EXTERNAL TABLE obs STORED AS CSV LOCATION ('obs/', 'obs/a.csv')")
        .await;

    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM obs").await), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delta_table_refuses_several_locations() {
    let rt = runtime("ext-delta-locations").await;

    let error = rt
        .try_sql("CREATE EXTERNAL TABLE lake STORED AS DELTA LOCATION ('a/', 'b/')")
        .await
        .expect_err("a Delta table has one location");
    assert!(
        format!("{error:#}").contains("accepts one LOCATION"),
        "{error:#}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_external_table_reads_the_fixture() {
    let rt = runtime("ext-parquet").await;
    std::fs::create_dir_all(rt.datasets_dir().join("pq")).unwrap();
    std::fs::copy(parquet_fixture(), rt.datasets_dir().join("pq/data.parquet"))
        .expect("copy parquet fixture");

    rt.sql("CREATE EXTERNAL TABLE pq STORED AS PARQUET LOCATION 'pq/'")
        .await;

    assert!(
        scalar_i64(&rt.sql("SELECT count(*) FROM pq").await) > 0,
        "the parquet fixture should contain rows"
    );
    let one = rt.sql("SELECT * FROM pq LIMIT 1").await;
    assert_eq!(total_rows(&one), 1);
}

/// A file the format cannot read fails the CREATE. It does not give a table
/// with no columns.
#[tokio::test(flavor = "multi_thread")]
async fn create_external_table_reports_a_schema_it_cannot_read() {
    let rt = runtime("ext-bad-schema").await;
    write_file(&rt.datasets_dir().join("bad/data.parquet"), "not parquet");

    let error = rt
        .try_sql("CREATE EXTERNAL TABLE bad STORED AS PARQUET LOCATION 'bad/'")
        .await
        .expect_err("an unreadable file has no schema");

    assert!(!error.to_string().contains("no file matched"), "{error}");
    assert!(
        rt.try_sql("SELECT * FROM bad").await.is_err(),
        "the failed CREATE registers no table"
    );
}

/// A location with no file gives a table with no columns, as files can arrive
/// later.
#[tokio::test(flavor = "multi_thread")]
async fn create_external_table_over_an_empty_folder_has_no_columns() {
    let rt = runtime("ext-empty-folder").await;
    std::fs::create_dir_all(rt.datasets_dir().join("empty")).unwrap();

    rt.sql("CREATE EXTERNAL TABLE empty STORED AS PARQUET LOCATION 'empty/'")
        .await;

    assert_eq!(
        scalar_i64(
            &rt.sql("SELECT count(*) FROM information_schema.columns WHERE table_name = 'empty'")
                .await
        ),
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn dropped_external_table_is_gone_and_the_name_is_reusable() {
    let rt = runtime("ext-drop").await;
    write_file(&rt.datasets_dir().join("d/a.csv"), "v\n1\n");
    write_file(&rt.datasets_dir().join("d2/b.csv"), "v\n1\n2\n");

    rt.sql("CREATE EXTERNAL TABLE dropme STORED AS CSV LOCATION 'd/'")
        .await;
    assert_eq!(scalar_i64(&rt.sql("SELECT count(*) FROM dropme").await), 1);

    rt.sql("DROP TABLE dropme").await;
    assert!(
        rt.try_sql("SELECT count(*) FROM dropme").await.is_err(),
        "a dropped external table should no longer resolve"
    );

    // The name is free again, pointing wherever the new definition says.
    rt.sql("CREATE EXTERNAL TABLE dropme STORED AS CSV LOCATION 'd2/'")
        .await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM dropme").await),
        2,
        "the re-created table should read the new location"
    );
}

/// A name a table holds is not free. `CREATE EXTERNAL TABLE` refuses it rather
/// than replacing the table under it, so no statement discards a table silently.
#[tokio::test(flavor = "multi_thread")]
async fn create_external_table_refuses_a_name_a_table_holds() {
    let rt = runtime("ext-collision").await;
    write_file(&rt.datasets_dir().join("d/a.csv"), "v\n1\n");
    write_file(&rt.datasets_dir().join("d2/b.csv"), "v\n1\n2\n");
    rt.sql("CREATE EXTERNAL TABLE taken STORED AS CSV LOCATION 'd/'")
        .await;

    let error = rt
        .try_sql("CREATE EXTERNAL TABLE taken STORED AS CSV LOCATION 'd2/'")
        .await
        .expect_err("the second create should fail");

    assert!(
        error.to_string().contains("already exists"),
        "unexpected error: {error}"
    );
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM taken").await),
        1,
        "the first table should survive the refused create"
    );
}

/// `IF NOT EXISTS` keeps the table that holds the name and reports success.
#[tokio::test(flavor = "multi_thread")]
async fn create_external_table_if_not_exists_keeps_the_existing_table() {
    let rt = runtime("ext-if-not-exists").await;
    write_file(&rt.datasets_dir().join("d/a.csv"), "v\n1\n");
    write_file(&rt.datasets_dir().join("d2/b.csv"), "v\n1\n2\n");
    rt.sql("CREATE EXTERNAL TABLE keep STORED AS CSV LOCATION 'd/'")
        .await;

    rt.sql("CREATE EXTERNAL TABLE IF NOT EXISTS keep STORED AS CSV LOCATION 'd2/'")
        .await;

    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM keep").await),
        1,
        "the existing table should be untouched"
    );
}

/// A view follows the same rule, and `OR REPLACE` is how you swap one.
#[tokio::test(flavor = "multi_thread")]
async fn create_view_refuses_a_taken_name_unless_it_replaces() {
    let rt = runtime("view-collision").await;
    rt.sql("CREATE VIEW v AS SELECT 1 AS a").await;

    let error = rt
        .try_sql("CREATE VIEW v AS SELECT 2 AS a")
        .await
        .expect_err("the second create should fail");
    assert!(
        error.to_string().contains("already exists"),
        "unexpected error: {error}"
    );
    assert_eq!(scalar_i64(&rt.sql("SELECT a FROM v").await), 1);

    rt.sql("CREATE OR REPLACE VIEW v AS SELECT 2 AS a").await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT a FROM v").await),
        2,
        "OR REPLACE should swap the view"
    );
}

/// A view cannot take a table's name either, and the reverse holds too.
#[tokio::test(flavor = "multi_thread")]
async fn a_view_and_a_table_do_not_share_a_name() {
    let rt = runtime("view-table-collision").await;
    write_file(&rt.datasets_dir().join("d/a.csv"), "v\n1\n");
    rt.sql("CREATE EXTERNAL TABLE both STORED AS CSV LOCATION 'd/'")
        .await;

    assert!(
        rt.try_sql("CREATE VIEW both AS SELECT 1 AS a")
            .await
            .is_err(),
        "a view should not take a table's name"
    );

    rt.sql("CREATE VIEW only_view AS SELECT 1 AS a").await;
    assert!(
        rt.try_sql("CREATE EXTERNAL TABLE only_view STORED AS CSV LOCATION 'd/'")
            .await
            .is_err(),
        "an external table should not take a view's name"
    );
}

/// `DROP VIEW` removes a view. It refuses a table, so it cannot drop data by mistake.
#[tokio::test(flavor = "multi_thread")]
async fn drop_view_removes_a_view_and_refuses_a_table() {
    let rt = runtime("drop-view").await;
    write_file(&rt.datasets_dir().join("dv/a.csv"), "v\n1\n");
    rt.sql("CREATE EXTERNAL TABLE dv_table STORED AS CSV LOCATION 'dv/'")
        .await;
    rt.sql("CREATE VIEW dv_view AS SELECT 1 AS a").await;

    rt.sql("DROP VIEW dv_view").await;
    assert!(rt.try_sql("SELECT * FROM dv_view").await.is_err(), "the view is gone");
    rt.sql("DROP VIEW IF EXISTS dv_view").await;
    assert!(rt.try_sql("DROP VIEW dv_view").await.is_err(), "no view to drop");

    let error = rt
        .try_sql("DROP VIEW dv_table")
        .await
        .expect_err("a table is not a view");
    assert!(error.to_string().contains("not a view"), "unexpected error: {error}");
    assert_eq!(total_rows(&rt.sql("SELECT * FROM dv_table").await), 1);
}

/// A dropped view stays dropped after a restart: its stored definition goes too.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_view_stays_dropped_after_a_restart() {
    let rt = common::restartable_runtime("drop-view-restart", |builder| builder).await;
    rt.sql("CREATE VIEW kept AS SELECT 1 AS a").await;
    rt.sql("CREATE VIEW gone AS SELECT 2 AS a").await;
    rt.sql("DROP VIEW gone").await;

    let rt = rt.restart().await;

    assert_eq!(scalar_i64(&rt.sql("SELECT a FROM kept").await), 1);
    assert!(rt.try_sql("SELECT a FROM gone").await.is_err(), "the dropped view came back");
}

/// `OR REPLACE` is how you repoint a table without a `DROP`, as the SQL reference
/// documents.
#[tokio::test(flavor = "multi_thread")]
async fn create_or_replace_external_table_repoints_the_name() {
    let rt = runtime("ext-or-replace").await;
    write_file(&rt.datasets_dir().join("d/a.csv"), "v\n1\n");
    write_file(&rt.datasets_dir().join("d2/b.csv"), "v\n1\n2\n");
    rt.sql("CREATE EXTERNAL TABLE swap STORED AS CSV LOCATION 'd/'")
        .await;

    rt.sql("CREATE OR REPLACE EXTERNAL TABLE swap STORED AS CSV LOCATION 'd2/'")
        .await;

    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM swap").await),
        2,
        "OR REPLACE should repoint the table at the new location"
    );
}
