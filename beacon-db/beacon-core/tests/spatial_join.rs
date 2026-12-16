//! A join on a spatial predicate runs as a spatial join, not as a nested loop.
//!
//! The tests pin the plan and the result. A nested loop gives the same rows, so
//! only the plan shows that the index is in use.

use crate::common;

use std::sync::Arc;

use common::{runtime, scalar_i64, total_rows};
use datafusion::arrow::array::{Float64Array, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::file::properties::WriterProperties;

/// Nine points on a 3 x 3 grid at (0..3, 0..3), and two boxes: one around the
/// lower-left four points, one around the single point (2, 2).
const JOIN_SQL: &str = "SELECT r.name, count(*) AS n \
     FROM (SELECT ST_Point(CAST(x AS DOUBLE), CAST(y AS DOUBLE)) AS geom \
           FROM (VALUES (0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (1, 2), (2, 0), (2, 1), (2, 2)) \
           AS p(x, y)) AS p \
     JOIN (SELECT name, ST_GeomFromText(wkt) AS rgeom FROM (VALUES \
           ('low', 'POLYGON((-0.5 -0.5, 1.5 -0.5, 1.5 1.5, -0.5 1.5, -0.5 -0.5))'), \
           ('top', 'POLYGON((1.5 1.5, 2.5 1.5, 2.5 2.5, 1.5 2.5, 1.5 1.5))')) AS r(name, wkt)) AS r \
     ON ST_Intersects(p.geom, r.rgeom) \
     GROUP BY r.name ORDER BY r.name";

#[tokio::test(flavor = "multi_thread")]
async fn a_spatial_predicate_join_uses_the_spatial_join() {
    let rt = runtime("spatial-join-plan").await;
    let plan =
        arrow::util::pretty::pretty_format_batches(&rt.sql(&format!("EXPLAIN {JOIN_SQL}")).await)
            .expect("format the plan")
            .to_string();

    assert!(
        plan.contains("SpatialJoinExec"),
        "no spatial join in:\n{plan}"
    );
    assert!(
        !plan.contains("NestedLoopJoinExec"),
        "a nested loop is left in:\n{plan}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_spatial_join_returns_each_matching_pair() {
    let rt = runtime("spatial-join-rows").await;
    let batches = rt.sql(JOIN_SQL).await;
    assert_eq!(total_rows(&batches), 2);

    let formatted = arrow::util::pretty::pretty_format_batches(&batches)
        .expect("format the rows")
        .to_string();
    let mut rows: Vec<&str> = Vec::new();
    for line in formatted.lines() {
        if line.contains("low") || line.contains("top") {
            rows.push(line);
        }
    }
    assert_eq!(
        rows,
        vec!["| low  | 4 |", "| top  | 1 |"],
        "rows:\n{formatted}"
    );
}

/// 2000 points on a 50 x 40 grid in x 0.05..=9.85 and y 0.05..=7.85, in 20 row groups.
fn write_points(path: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Float64, false),
        Field::new("y", DataType::Float64, false),
    ]));
    let mut xs = Vec::with_capacity(2000);
    let mut ys = Vec::with_capacity(2000);
    for i in 0..2000 {
        xs.push((i % 50) as f64 * 0.2 + 0.05);
        ys.push((i / 50) as f64 * 0.2 + 0.05);
    }
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Float64Array::from(xs)),
            Arc::new(Float64Array::from(ys)),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(100))
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// 5000 squares of 0.2 x 0.2 in one row group: the 2000 grid cells that hold one point each,
/// and 3000 cells far away that hold none.
fn write_cells(path: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![Field::new("wkt", DataType::Utf8, false)]));
    let mut wkts = Vec::with_capacity(5000);
    for i in 0..5000 {
        let (x, y) = if i < 2000 {
            ((i % 50) as f64 * 0.2, (i / 50) as f64 * 0.2)
        } else {
            (100.0 + (i % 50) as f64 * 0.2, (i / 50) as f64 * 0.2)
        };
        let (x2, y2) = (x + 0.2, y + 0.2);
        wkts.push(format!(
            "POLYGON(({x} {y}, {x2} {y}, {x2} {y2}, {x} {y2}, {x} {y}))"
        ));
    }
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(wkts))]).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// A build side that a file scan reads in several partitions still reaches every probe row.
///
/// The points are the smaller input, so the join builds on them. Their scan has 20 row groups
/// and runs in several partitions.
#[tokio::test(flavor = "multi_thread")]
async fn a_build_side_scanned_in_partitions_loses_no_match() {
    let rt = runtime("spatial-join-partitions").await;
    std::fs::create_dir_all(rt.datasets_dir().join("pts")).unwrap();
    std::fs::create_dir_all(rt.datasets_dir().join("cells")).unwrap();
    write_points(&rt.datasets_dir().join("pts/data.parquet"));
    write_cells(&rt.datasets_dir().join("cells/data.parquet"));
    rt.sql("CREATE EXTERNAL TABLE pts STORED AS PARQUET LOCATION 'pts/'")
        .await;
    rt.sql("CREATE EXTERNAL TABLE cells STORED AS PARQUET LOCATION 'cells/'")
        .await;

    let sql = "SELECT count(*) \
         FROM (SELECT ST_Point(x, y) AS geom FROM pts) AS p \
         JOIN (SELECT ST_GeomFromText(wkt) AS cell FROM cells) AS c \
         ON ST_Intersects(p.geom, c.cell)";

    let plan = arrow::util::pretty::pretty_format_batches(&rt.sql(&format!("EXPLAIN {sql}")).await)
        .expect("format the plan")
        .to_string();
    assert!(
        plan.contains("SpatialJoinExec"),
        "no spatial join in:\n{plan}"
    );

    // Repeat, because a lost match depends on which partition reads first.
    for _ in 0..5 {
        assert_eq!(
            scalar_i64(&rt.sql(sql).await),
            2000,
            "every point lies in one cell"
        );
    }
}

/// Five squares of 0.2 x 0.2 around the first five points of [`write_points`].
fn write_few_cells(path: &std::path::Path) {
    let schema = Arc::new(Schema::new(vec![Field::new("wkt", DataType::Utf8, false)]));
    let mut wkts = Vec::with_capacity(5);
    for i in 0..5 {
        let (x, y) = (i as f64 * 0.2, 0.0);
        let (x2, y2) = (x + 0.2, y + 0.2);
        wkts.push(format!(
            "POLYGON(({x} {y}, {x2} {y}, {x2} {y2}, {x} {y2}, {x} {y}))"
        ));
    }
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(wkts))]).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// `read_parquet` gives the planner no row counts. The join still builds on the smaller input,
/// by the size of its files, so the large side streams in parallel.
#[tokio::test(flavor = "multi_thread")]
async fn without_statistics_the_join_builds_on_the_smaller_files() {
    let rt = runtime("spatial-join-build-side").await;
    std::fs::create_dir_all(rt.datasets_dir().join("many")).unwrap();
    std::fs::create_dir_all(rt.datasets_dir().join("few")).unwrap();
    write_points(&rt.datasets_dir().join("many/points.parquet"));
    write_few_cells(&rt.datasets_dir().join("few/cells.parquet"));

    let sql = "SELECT count(*) \
         FROM (SELECT ST_Point(x, y) AS geom FROM read_parquet('many/*.parquet')) AS p \
         JOIN (SELECT ST_GeomFromText(wkt) AS cell FROM read_parquet('few/*.parquet')) AS c \
         ON ST_Intersects(p.geom, c.cell)";
    let plan = arrow::util::pretty::pretty_format_batches(&rt.sql(&format!("EXPLAIN {sql}")).await)
        .expect("format the plan")
        .to_string();

    // The build side is the first input under the join, so its scan comes first.
    let join = plan.find("SpatialJoinExec").expect("a spatial join");
    let few = plan[join..].find("cells.parquet").expect("the cells scan");
    let many = plan[join..]
        .find("points.parquet")
        .expect("the points scan");
    assert!(few < many, "the join builds on the points:\n{plan}");

    assert_eq!(scalar_i64(&rt.sql(sql).await), 5, "one point in each cell");

    // The swapped join keeps the query's column order and the direction of `ST_Contains`.
    let pairs_sql = "SELECT p.x, c.wkt \
         FROM (SELECT x, ST_Point(x, y) AS geom FROM read_parquet('many/*.parquet')) AS p \
         JOIN (SELECT wkt, ST_GeomFromText(wkt) AS cell FROM read_parquet('few/*.parquet')) AS c \
         ON ST_Contains(c.cell, p.geom) ORDER BY p.x";
    let formatted = arrow::util::pretty::pretty_format_batches(&rt.sql(pairs_sql).await)
        .expect("format the rows")
        .to_string();
    let mut rows: Vec<&str> = Vec::new();
    for line in formatted.lines() {
        if line.contains("POLYGON") {
            rows.push(line);
        }
    }
    assert_eq!(rows.len(), 5, "rows:\n{formatted}");
    assert!(
        rows[0].starts_with("| 0.05 ") && rows[0].contains("| POLYGON((0 0, 0.2 0,"),
        "rows:\n{formatted}"
    );
}
