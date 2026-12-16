//! Atlas collections through an assembled runtime.
//!
//! The format crate tests the reader and the scan against its own fixtures.
//! What this covers is the wiring: that a runtime registers the format and its
//! table function, that `STORED AS ATLAS` resolves and survives a restart, and
//! that dataset pruning does not change an answer.
//!
//! An Atlas collection is one write-once file, `data.atlas`, holding many
//! datasets. These tests write real ones with the real writer.

use crate::common;

use std::path::Path;

use beacon_arrow_atlas::atlas::{AtlasWriter, Attr, WriterConfig};
use common::{TestRuntime, scalar_i64, total_rows};
use ndarray::arr1;

/// Write a collection of `n` datasets at `dir`, named `d0..d{n-1}`.
///
/// Dataset `i` holds `temperature: Float32[4]` over the range `[10i, 10i + 3]`
/// and the attribute `platform = "p{i}"`, so a threshold predicate has an
/// answer that can be written down.
async fn write_collection(dir: &Path, n: usize) {
    std::fs::create_dir_all(dir).expect("create the collection directory");
    let writer = AtlasWriter::create_path(dir, WriterConfig::default())
        .await
        .expect("create the collection");

    for i in 0..n {
        let mut dataset = writer
            .add_dataset(&format!("d{i}"))
            .await
            .expect("add a dataset");
        dataset
            .define_array::<f32>("temperature", vec!["obs".into()], vec![4], None, None)
            .await
            .expect("define temperature");
        let base = (10 * i) as f32;
        dataset
            .write_array(
                "temperature",
                vec![0],
                arr1(&[base, base + 1.0, base + 2.0, base + 3.0])
                    .into_dyn()
                    .view(),
            )
            .await
            .expect("write temperature");
        dataset.set_attribute("platform", Attr::String(format!("p{i}")));
        // A third column, so a query on the two above is not a scan of every column.
        dataset.set_attribute("source", Attr::String("argo".into()));
        dataset.finish().await.expect("finish a dataset");
    }

    writer.finish().await.expect("finish the collection");
}

/// Every value of `temperature`, sorted, as the query returned them.
async fn temperatures(rt: &TestRuntime, sql: &str) -> Vec<f32> {
    use arrow::array::Float32Array;

    let batches = rt.sql(sql).await;
    let mut values = Vec::new();
    for batch in &batches {
        let column = batch
            .column(0)
            .as_any()
            .downcast_ref::<Float32Array>()
            .expect("temperature is f32");
        values.extend(column.iter().flatten());
    }
    values
}

// ── the table function ──────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn read_atlas_reads_every_dataset() {
    let rt = common::runtime("atlas-read").await;
    write_collection(&rt.datasets_dir().join("obs"), 5).await;

    let rows = total_rows(
        &rt.sql("SELECT temperature FROM read_atlas('obs/data.atlas')")
            .await,
    );
    assert_eq!(rows, 20, "five datasets of four rows");
}

/// A glob covers several collections in one call.
#[tokio::test(flavor = "multi_thread")]
async fn read_atlas_covers_a_glob_of_collections() {
    let rt = common::runtime("atlas-glob").await;
    write_collection(&rt.datasets_dir().join("obs/january"), 2).await;
    write_collection(&rt.datasets_dir().join("obs/february"), 3).await;

    let rows = total_rows(
        &rt.sql("SELECT temperature FROM read_atlas('obs/**/data.atlas')")
            .await,
    );
    assert_eq!(rows, 20, "five datasets across two collections");
}

/// The schema counterpart is registered, and reports the columns without a
/// scan. A dataset attribute is a column under a leading dot.
#[tokio::test(flavor = "multi_thread")]
async fn read_atlas_schema_reports_the_columns() {
    let rt = common::runtime("atlas-schema").await;
    write_collection(&rt.datasets_dir().join("obs"), 2).await;

    let columns = common::column_strings(
        &rt.sql("SELECT column_name FROM read_atlas_schema('obs/data.atlas') ORDER BY column_name")
            .await,
        0,
    );
    assert_eq!(columns, vec![".platform", ".source", "temperature"]);
}

// ── the external table ──────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread")]
async fn an_external_table_reads_a_collection() {
    let rt = common::runtime("atlas-external").await;
    write_collection(&rt.datasets_dir().join("obs"), 5).await;

    rt.sql("CREATE EXTERNAL TABLE obs STORED AS ATLAS LOCATION 'obs/data.atlas'")
        .await;

    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(temperature) FROM obs").await),
        20
    );
}

/// A table in a Beacon-native format has to rebuild at startup. Its definition
/// names the format, and recovery resolves that through the session's registry
/// — so a format registered too late leaves the table silently missing.
#[tokio::test(flavor = "multi_thread")]
async fn an_external_table_survives_a_restart() {
    let rt = common::restartable_runtime("atlas-restart", |builder| builder).await;
    write_collection(&rt.datasets_dir().join("obs"), 4).await;

    rt.sql("CREATE EXTERNAL TABLE obs STORED AS ATLAS LOCATION 'obs/data.atlas'")
        .await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(temperature) FROM obs").await),
        16
    );

    let rt = rt.restart().await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(temperature) FROM obs").await),
        16,
        "the table must come back after a restart"
    );
}

/// A declared column list is a subset the user chose, so `SELECT *` reads it,
/// also after a restart. A table that infers its columns refuses `SELECT *`.
#[tokio::test(flavor = "multi_thread")]
async fn select_star_reads_a_table_with_declared_columns() {
    let rt = common::restartable_runtime("atlas-declared", |builder| builder).await;
    write_collection(&rt.datasets_dir().join("obs"), 3).await;

    rt.sql("CREATE EXTERNAL TABLE inferred STORED AS ATLAS LOCATION 'obs/data.atlas'")
        .await;
    let error = rt
        .try_sql("SELECT * FROM inferred")
        .await
        .expect_err("every inferred column names no grid")
        .to_string();
    assert!(error.contains("column list"), "{error}");

    rt.sql(
        r#"CREATE EXTERNAL TABLE obs (temperature FLOAT, ".platform" VARCHAR)
           STORED AS ATLAS LOCATION 'obs/data.atlas'"#,
    )
    .await;
    let batches = rt.sql("SELECT * FROM obs").await;
    assert_eq!(total_rows(&batches), 12, "three datasets of four rows");
    assert_eq!(batches[0].num_columns(), 2, "the declared columns only");

    let rt = rt.restart().await;
    assert_eq!(
        total_rows(&rt.sql("SELECT * FROM obs").await),
        12,
        "the declared columns must come back after a restart"
    );
}

/// The dimensions argument narrows what a read returns, as it does for the
/// other nd formats.
#[tokio::test(flavor = "multi_thread")]
async fn read_atlas_takes_a_dimension_list() {
    let rt = common::runtime("atlas-dimensions").await;
    write_collection(&rt.datasets_dir().join("obs"), 2).await;

    let rows = total_rows(
        &rt.sql("SELECT temperature FROM read_atlas(['obs/data.atlas'], ['obs'])")
            .await,
    );
    assert_eq!(rows, 8, "`temperature` lives on `obs`, so it survives");
}

/// The third argument skips a dataset whose columns fit no one grid, so the
/// query answers from the datasets that do.
#[tokio::test(flavor = "multi_thread")]
async fn read_atlas_skips_a_dataset_that_cannot_broadcast() {
    let rt = common::runtime("atlas-skip").await;
    write_two_grids(&rt.datasets_dir().join("obs")).await;

    let error = rt
        .try_sql("SELECT temperature, grid FROM read_atlas('obs/data.atlas')")
        .await
        .expect_err("two grids, no list")
        .to_string();
    assert!(error.contains("more than one grid"), "{error}");

    let rows = total_rows(
        &rt.sql("SELECT temperature, grid FROM read_atlas(['obs/data.atlas'], [], true)")
            .await,
    );
    assert_eq!(rows, 4, "`plain` alone is read");
}

/// A collection of one dataset on two grids and one on a single grid.
async fn write_two_grids(dir: &Path) {
    use ndarray::{ArrayD, IxDyn};

    std::fs::create_dir_all(dir).expect("create the collection directory");
    let writer = AtlasWriter::create_path(dir, WriterConfig::default())
        .await
        .expect("create the collection");

    {
        let mut mixed = writer.add_dataset("mixed").await.expect("add mixed");
        mixed
            .define_array::<f32>("temperature", vec!["obs".into()], vec![4], None, None)
            .await
            .expect("define temperature");
        mixed
            .write_array(
                "temperature",
                vec![0],
                arr1(&[1.0f32, 2.0, 3.0, 4.0]).into_dyn().view(),
            )
            .await
            .expect("write temperature");
        mixed
            .define_array::<f64>(
                "grid",
                vec!["lat".into(), "lon".into()],
                vec![2, 3],
                None,
                None,
            )
            .await
            .expect("define grid");
        let cells = ArrayD::from_shape_fn(IxDyn(&[2, 3]), |i| (i[0] * 3 + i[1]) as f64);
        mixed
            .write_array("grid", vec![0, 0], cells.view())
            .await
            .expect("write grid");
        // A third column, so the query on the two arrays is not a scan of every column.
        mixed.set_attribute("season", Attr::String("spring".into()));
        mixed.finish().await.expect("finish mixed");
    }

    {
        let mut plain = writer.add_dataset("plain").await.expect("add plain");
        plain
            .define_array::<f32>("temperature", vec!["obs".into()], vec![4], None, None)
            .await
            .expect("define temperature");
        plain
            .write_array(
                "temperature",
                vec![0],
                arr1(&[5.0f32, 6.0, 7.0, 8.0]).into_dyn().view(),
            )
            .await
            .expect("write temperature");
        plain.set_attribute("season", Attr::String("summer".into()));
        plain.finish().await.expect("finish plain");
    }

    writer.finish().await.expect("finish the collection");
}

// ── pruning, through the assembled runtime ──────────────────────────────

/// A predicate returns the same rows as a full read filtered afterwards, so
/// skipping whole datasets to find them changes no answer.
#[tokio::test(flavor = "multi_thread")]
async fn pruning_does_not_change_the_answer() {
    let rt = common::runtime("atlas-pruning").await;
    write_collection(&rt.datasets_dir().join("obs"), 10).await;
    let all = temperatures(
        &rt,
        "SELECT temperature FROM read_atlas('obs/data.atlas') ORDER BY temperature",
    )
    .await;
    assert_eq!(all.len(), 40, "ten datasets of four rows");

    let cases: [(&str, fn(f32) -> bool); 4] = [
        ("temperature > 45", |t| t > 45.0),
        ("temperature < 25", |t| t < 25.0),
        ("temperature > 1000", |t| t > 1000.0),
        ("temperature > 45 AND temperature < 75", |t| {
            t > 45.0 && t < 75.0
        }),
    ];
    for (predicate, keep) in cases {
        let sql = format!(
            "SELECT temperature FROM read_atlas('obs/data.atlas') \
             WHERE {predicate} ORDER BY temperature"
        );
        let expected: Vec<f32> = all.iter().copied().filter(|&t| keep(t)).collect();
        assert_eq!(
            temperatures(&rt, &sql).await,
            expected,
            "pruning changed the answer for `{predicate}`"
        );
    }
}

/// An attribute is exact in the footer, so a predicate on one reaches the right
/// dataset without reading the others.
#[tokio::test(flavor = "multi_thread")]
async fn an_attribute_predicate_selects_one_dataset() {
    let rt = common::runtime("atlas-attribute").await;
    write_collection(&rt.datasets_dir().join("obs"), 6).await;

    let values = temperatures(
        &rt,
        r#"SELECT temperature FROM read_atlas('obs/data.atlas')
           WHERE ".platform" = 'p3' ORDER BY temperature"#,
    )
    .await;
    assert_eq!(values, vec![30.0, 31.0, 32.0, 33.0]);
}
