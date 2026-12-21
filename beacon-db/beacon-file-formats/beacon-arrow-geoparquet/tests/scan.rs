//! End-to-end checks on the GeoParquet scan: the columns it returns, and the
//! row groups it reads.
//!
//! Every projection here starts at a column other than the first. That is the
//! shape [#378](https://github.com/maris-development/beacon/issues/378) reported:
//! a scan that selected the right columns but kept their old positions ran only
//! while the projection began at column zero, and Beacon writes the geometry
//! column last.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Float64Array, Int64Array};
use arrow::datatypes::{DataType, Field, Float64Type, Int64Type, Schema};
use arrow::record_batch::RecordBatch;
use std::collections::HashMap;

use beacon_arrow_geoparquet::datafusion::source::GeoParquetSource;
use beacon_arrow_geoparquet::datafusion::{
    GeoParquetFormat, GeoParquetFormatFactory, GeoParquetOptions,
};
use beacon_datafusion_ext::prefetch::PrefetchOptions;
use datafusion::datasource::file_format::{FileFormat, FileFormatFactory};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_plan::{
    ExecutionPlan, ExecutionPlanVisitor, accept, collect, displayable,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use geoarrow::array::PointBuilder;
use geoarrow::datatypes::{Dimension, Metadata, PointType};
use geoarrow_array::GeoArrowArray;
use geoparquet::writer::{
    GeoParquetRecordBatchEncoder, GeoParquetWriterEncoding, GeoParquetWriterOptionsBuilder,
};
use object_store::ObjectMeta;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;

/// Rows per row group in the fixture, so a spatial filter has something to skip.
const ROW_GROUP_ROWS: usize = 4;

/// A file of `groups * ROW_GROUP_ROWS` rows over four columns.
///
/// `geometry` is last, and its points march east: row `i` sits at
/// `(i, i)`. So a box over a few eastings selects a known slice of the
/// rows *and* a known slice of the row groups.
fn write_fixture(path: &std::path::Path, groups: usize) {
    let point_type = PointType::new(Dimension::XY, Arc::new(Metadata::default()));
    let schema = Arc::new(Schema::new(vec![
        Arc::new(Field::new("time", DataType::Int64, false)),
        Arc::new(Field::new("longitude", DataType::Float64, true)),
        Arc::new(Field::new("temperature", DataType::Float64, true)),
        Arc::new(point_type.to_field("geometry", true)),
    ]));

    let rows = groups * ROW_GROUP_ROWS;
    let mut points = PointBuilder::new(point_type);
    for i in 0..rows {
        points.push_coord(Some(&(i as f64, i as f64)));
    }
    let geometry: ArrayRef = points.finish().to_array_ref();

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| 10 * i as i64),
            )) as ArrayRef,
            Arc::new(Float64Array::from_iter_values((0..rows).map(|i| i as f64))),
            Arc::new(Float64Array::from_iter_values(
                (0..rows).map(|i| 100.0 + i as f64),
            )),
            geometry,
        ],
    )
    .unwrap();

    let options = GeoParquetWriterOptionsBuilder::default()
        .set_encoding(GeoParquetWriterEncoding::GeoArrow)
        .build();
    let mut encoder = GeoParquetRecordBatchEncoder::try_new(&schema, &options).unwrap();

    let properties = WriterProperties::builder()
        .set_max_row_group_size(ROW_GROUP_ROWS)
        .set_bloom_filter_enabled(true)
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, encoder.target_schema(), Some(properties)).unwrap();
    writer
        .write(&encoder.encode_record_batch(&batch).unwrap())
        .unwrap();
    let kv = encoder.into_keyvalue().unwrap();
    writer.append_key_value_metadata(kv);
    writer.finish().unwrap();
}

fn format() -> Arc<GeoParquetFormat> {
    Arc::new(GeoParquetFormat::new(GeoParquetOptions::default()))
}

/// The fixture of [`write_fixture`], with WKB geometry and a GeoParquet 1.1
/// bbox covering column named `bbox`.
fn write_wkb_fixture(path: &std::path::Path, groups: usize) {
    let rows = groups * ROW_GROUP_ROWS;
    let mut wkb = arrow::array::BinaryBuilder::new();
    let mut time = Vec::with_capacity(rows);
    let mut temperature = Vec::with_capacity(rows);
    let mut corner = Vec::with_capacity(rows);
    for i in 0..rows {
        // A little-endian WKB point at (i, i).
        let mut point = vec![1u8];
        point.extend_from_slice(&1u32.to_le_bytes());
        point.extend_from_slice(&(i as f64).to_le_bytes());
        point.extend_from_slice(&(i as f64).to_le_bytes());
        wkb.append_value(point);
        time.push(10 * i as i64);
        temperature.push(100.0 + i as f64);
        corner.push(i as f64);
    }
    let corner: ArrayRef = Arc::new(Float64Array::from(corner));
    let bbox_fields = arrow::datatypes::Fields::from(vec![
        Field::new("xmin", DataType::Float64, false),
        Field::new("ymin", DataType::Float64, false),
        Field::new("xmax", DataType::Float64, false),
        Field::new("ymax", DataType::Float64, false),
    ]);
    let bbox = arrow::array::StructArray::new(
        bbox_fields.clone(),
        vec![corner.clone(), corner.clone(), corner.clone(), corner],
        None,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("temperature", DataType::Float64, true),
        Field::new("geometry", DataType::Binary, true),
        Field::new("bbox", DataType::Struct(bbox_fields), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(time)) as ArrayRef,
            Arc::new(Float64Array::from(temperature)),
            Arc::new(wkb.finish()),
            Arc::new(bbox),
        ],
    )
    .unwrap();

    let geo = serde_json::json!({
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {
            "encoding": "WKB",
            "geometry_types": ["Point"],
            "covering": {"bbox": {
                "xmin": ["bbox", "xmin"], "ymin": ["bbox", "ymin"],
                "xmax": ["bbox", "xmax"], "ymax": ["bbox", "ymax"]
            }}
        }}
    });
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    writer.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
        "geo".to_string(),
        geo.to_string(),
    ));
    writer.finish().unwrap();
}

/// A session over one GeoParquet file, with the spatial functions registered.
async fn table(groups: usize) -> (SessionContext, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    write_fixture(&dir.path().join("part-0.geoparquet"), groups);
    let ctx = session_over(dir.path()).await;
    (ctx, dir)
}

/// A session with table `t` over the GeoParquet files of `dir`.
async fn session_over(dir: &std::path::Path) -> SessionContext {
    session_with(dir, GeoParquetOptions::default(), None).await
}

/// A session with table `t` over the files of `dir`, read with `options`.
/// Without `schema`, the table infers its schema from the files.
async fn session_with(
    dir: &std::path::Path,
    options: GeoParquetOptions,
    schema: Option<Arc<Schema>>,
) -> SessionContext {
    // One partition, so the row group counters below read as one file's worth.
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    datafusion_spatial::register_all(&ctx);

    let options = ListingOptions::new(Arc::new(GeoParquetFormat::new(options)))
        .with_file_extension(".geoparquet");
    let url = ListingTableUrl::parse(dir.to_str().unwrap()).unwrap();
    let schema = match schema {
        Some(schema) => schema,
        None => options.infer_schema(&ctx.state(), &url).await.unwrap(),
    };
    let config = ListingTableConfig::new(url)
        .with_listing_options(options)
        .with_schema(schema);
    ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
        .unwrap();
    ctx
}

async fn query(ctx: &SessionContext, sql: &str) -> Vec<RecordBatch> {
    ctx.sql(sql)
        .await
        .unwrap_or_else(|e| panic!("planning {sql}: {e}"))
        .collect()
        .await
        .unwrap_or_else(|e| panic!("running {sql}: {e}"))
}

fn column_names(batch: &RecordBatch) -> Vec<String> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn one_batch(batches: Vec<RecordBatch>) -> RecordBatch {
    let schema = batches.first().expect("at least one batch").schema();
    arrow::compute::concat_batches(&schema, &batches).expect("concat")
}

// ── the columns the scan returns ────────────────────────────────────────────

/// A projection of one column after the first returns that column's values.
#[tokio::test]
async fn projects_a_column_after_the_first() {
    let (ctx, _dir) = table(1).await;
    let batch = one_batch(query(&ctx, "SELECT temperature FROM t ORDER BY temperature").await);

    assert_eq!(column_names(&batch), vec!["temperature"]);
    assert_eq!(
        batch.column(0).as_primitive::<Float64Type>().values(),
        &[100.0, 101.0, 102.0, 103.0]
    );
}

/// A filter on a column after the first reads that column, not its neighbour.
#[tokio::test]
async fn filters_on_a_column_after_the_first() {
    let (ctx, _dir) = table(1).await;
    let batch = one_batch(query(&ctx, "SELECT count(*) FROM t WHERE temperature > 101.5").await);
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), 2);

    // `longitude` holds 0..4 and `temperature` 100..104, so a predicate that
    // read the wrong column would answer 0 or 4 here, never 2.
    let batch = one_batch(query(&ctx, "SELECT count(*) FROM t WHERE longitude > 1.5").await);
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), 2);
}

/// The geometry column is written last, so every query over it projects past
/// every plain column.
#[tokio::test]
async fn projects_the_geometry_column() {
    let (ctx, _dir) = table(1).await;
    let batch = one_batch(query(&ctx, "SELECT geometry FROM t").await);

    let geometry = batch.column(0).as_struct();
    assert_eq!(
        geometry
            .column_by_name("x")
            .expect("x child")
            .as_primitive::<Float64Type>()
            .values(),
        &[0.0, 1.0, 2.0, 3.0]
    );
}

/// An aliased projection is pushed into the scan whole. The scan has to rename
/// the column it read, not look for one under the alias and null-fill.
#[tokio::test]
async fn applies_an_aliased_projection() {
    let (ctx, _dir) = table(1).await;
    let batch = one_batch(query(&ctx, "SELECT temperature AS t_degrees FROM t").await);

    assert_eq!(batch.schema().field(0).name(), "t_degrees");
    assert_eq!(batch.column(0).null_count(), 0);
    assert_eq!(
        batch.column(0).as_primitive::<Float64Type>().values(),
        &[100.0, 101.0, 102.0, 103.0]
    );
}

/// A projection that reorders columns returns them in the order asked for.
#[tokio::test]
async fn applies_a_reordered_projection() {
    let (ctx, _dir) = table(1).await;
    let batch = one_batch(query(&ctx, "SELECT temperature, time FROM t").await);

    assert_eq!(column_names(&batch), vec!["temperature", "time"]);
    assert_eq!(
        batch.column(1).as_primitive::<Int64Type>().values(),
        &[0, 10, 20, 30]
    );
}

/// `count(*)` selects no column at all, which the reader has to carry as a row
/// count rather than an empty batch.
#[tokio::test]
async fn counts_rows_without_reading_a_column() {
    let (ctx, _dir) = table(3).await;
    let batch = one_batch(query(&ctx, "SELECT count(*) FROM t").await);
    assert_eq!(
        batch.column(0).as_primitive::<Int64Type>().value(0),
        (3 * ROW_GROUP_ROWS) as i64
    );
}

/// A file split across partitions by byte range is read once, not once per
/// partition.
///
/// DataFusion divides a large file into ranges and hands one to each partition.
/// A reader that ignores the range reads the whole file every time, so the scan
/// returns each row as many times as there are partitions.
#[tokio::test]
async fn a_file_split_across_partitions_returns_each_row_once() {
    let dir = tempfile::tempdir().unwrap();
    write_fixture(&dir.path().join("part-0.geoparquet"), 8);

    // Four partitions, and any file at all is large enough to divide.
    let config = SessionConfig::new()
        .with_target_partitions(4)
        // An exact row count of 8 would keep the file in one partition.
        .with_collect_statistics(false)
        .set_usize("datafusion.optimizer.repartition_file_min_size", 1);
    let ctx = SessionContext::new_with_config(config);

    let options = ListingOptions::new(format()).with_file_extension(".geoparquet");
    let url = ListingTableUrl::parse(dir.path().to_str().unwrap()).unwrap();
    let schema = options.infer_schema(&ctx.state(), &url).await.unwrap();
    let config = ListingTableConfig::new(url)
        .with_listing_options(options)
        .with_schema(schema);
    ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
        .unwrap();

    let plan = ctx
        .sql("SELECT time FROM t")
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    assert!(
        plan.properties().output_partitioning().partition_count() > 1,
        "this test needs the file divided across partitions"
    );

    let batch = one_batch(collect(plan, ctx.task_ctx()).await.expect("run"));
    let rows = 8 * ROW_GROUP_ROWS;
    assert_eq!(batch.num_rows(), rows);

    let mut times: Vec<i64> = batch
        .column(0)
        .as_primitive::<Int64Type>()
        .values()
        .to_vec();
    times.sort_unstable();
    assert_eq!(
        times,
        (0..rows).map(|i| 10 * i as i64).collect::<Vec<_>>(),
        "every row appears exactly once"
    );
}

// ── spatial predicates ──────────────────────────────────────────────────────

/// A spatial predicate over the geometry column runs, and answers the rows the
/// box holds.
#[tokio::test]
async fn a_spatial_predicate_reads_the_geometry_column() {
    let (ctx, _dir) = table(4).await;
    // Points sit at (i, i) for i in 0..16. The box holds i = 2, 3, 4, 5.
    let batch = one_batch(
        query(
            &ctx,
            "SELECT count(*) FROM t \
             WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((2 2, 5 2, 5 5, 2 5, 2 2))'))",
        )
        .await,
    );
    assert_eq!(batch.column(0).as_primitive::<Int64Type>().value(0), 4);
}

/// The same predicate drops the row groups whose own box misses the query box.
#[tokio::test]
async fn a_spatial_predicate_prunes_row_groups() {
    let (ctx, _dir) = table(4).await;
    // Row groups cover i = 0..4, 4..8, 8..12 and 12..16. This box lies inside
    // the first one, so three of the four are dropped unread.
    let plan = ctx
        .sql(
            "SELECT count(*) FROM t \
             WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))'))",
        )
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");

    let batches = collect(plan.clone(), ctx.task_ctx()).await.expect("run");
    assert_eq!(
        one_batch(batches)
            .column(0)
            .as_primitive::<Int64Type>()
            .value(0),
        3,
        "points (0,0), (1,1) and (2,2) lie in the box"
    );

    assert_eq!(counter(&plan, "geoparquet_row_groups_considered"), Some(4));
    assert_eq!(counter(&plan, "geoparquet_row_groups_pruned"), Some(3));
}

/// A box that misses every row group drops the whole file, and the scan says so.
#[tokio::test]
async fn a_box_outside_the_file_prunes_it_whole() {
    let (ctx, _dir) = table(4).await;
    let plan = ctx
        .sql(
            "SELECT count(*) FROM t \
             WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((90 90, 91 90, 91 91, 90 91, 90 90))'))",
        )
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");

    let batches = collect(plan.clone(), ctx.task_ctx()).await.expect("run");
    assert_eq!(
        one_batch(batches)
            .column(0)
            .as_primitive::<Int64Type>()
            .value(0),
        0
    );
    assert_eq!(counter(&plan, "geoparquet_row_groups_pruned"), Some(4));
    assert_eq!(counter(&plan, "geoparquet_files_pruned"), Some(1));
}

/// A predicate a box cannot decide leaves every row group in place, and still
/// answers correctly.
#[tokio::test]
async fn an_unprunable_predicate_reads_every_row_group() {
    let (ctx, _dir) = table(4).await;
    let plan = ctx
        .sql(
            "SELECT count(*) FROM t \
             WHERE ST_Distance(geometry, ST_GeomFromText('POINT(0 0)')) < 3.0",
        )
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");

    let batches = collect(plan.clone(), ctx.task_ctx()).await.expect("run");
    assert_eq!(
        one_batch(batches)
            .column(0)
            .as_primitive::<Int64Type>()
            .value(0),
        3,
        "(0,0), (1,1) and (2,2) lie within 3 of the origin"
    );
    // `ST_Distance(...) < 3` states no box, so no row group was even considered
    // for pruning and none was dropped.
    assert_eq!(counter(&plan, "geoparquet_row_groups_considered"), Some(0));
    assert_eq!(counter(&plan, "geoparquet_row_groups_pruned"), Some(0));
}

/// The value of the single `count(*)` a query returns.
async fn count_of(ctx: &SessionContext, plan: &Arc<dyn ExecutionPlan>) -> i64 {
    let batches = collect(plan.clone(), ctx.task_ctx()).await.expect("run");
    one_batch(batches)
        .column(0)
        .as_primitive::<Int64Type>()
        .value(0)
}

async fn physical_plan(ctx: &SessionContext, sql: &str) -> Arc<dyn ExecutionPlan> {
    ctx.sql(sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan")
}

/// A filter on a plain column drops the row groups whose min/max statistics
/// cannot match, as the plain Parquet reader does.
#[tokio::test]
async fn a_plain_column_filter_prunes_row_groups_by_statistics() {
    let (ctx, _dir) = table(4).await;
    // `time` is 10 * i, so the row groups hold 0..=30, 40..=70, 80..=110 and
    // 120..=150. Only the second one can match.
    let plan = physical_plan(
        &ctx,
        "SELECT count(*) FROM t WHERE time >= 40 AND time < 80",
    )
    .await;

    assert_eq!(count_of(&ctx, &plan).await, 4);
    assert_eq!(
        counter(&plan, "geoparquet_row_groups_pruned_statistics"),
        Some(3)
    );
}

/// A spatial box and a plain column filter both prune, and the scan reads only
/// the row groups that pass both.
#[tokio::test]
async fn a_box_and_a_plain_column_filter_prune_together() {
    let (ctx, _dir) = table(4).await;
    // The box covers i = 0..=6 (row groups 0 and 1). `time >= 40` excludes
    // row group 0. Rows 4, 5 and 6 match.
    let plan = physical_plan(
        &ctx,
        "SELECT count(*) FROM t \
         WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((0 0, 6 0, 6 6, 0 6, 0 0))')) \
         AND time >= 40",
    )
    .await;

    assert_eq!(count_of(&ctx, &plan).await, 3);
    assert_eq!(
        counter(&plan, "geoparquet_row_groups_pruned_statistics"),
        Some(1)
    );
    assert_eq!(counter(&plan, "geoparquet_row_groups_pruned"), Some(2));
}

/// The value of the single `sum` a query returns.
async fn sum_of(ctx: &SessionContext, plan: &Arc<dyn ExecutionPlan>) -> f64 {
    let batches = collect(plan.clone(), ctx.task_ctx()).await.expect("run");
    one_batch(batches)
        .column(0)
        .as_primitive::<Float64Type>()
        .value(0)
}

/// The box drops the rows of a kept row group that lie outside it, before the
/// other columns are decoded.
#[tokio::test]
async fn a_box_filters_rows_inside_a_kept_row_group() {
    let (ctx, _dir) = table(4).await;
    // Row group 0 holds (0,0) to (3,3). The box keeps it and drops the other
    // three. Inside it, the row filter drops (3,3).
    let plan = physical_plan(
        &ctx,
        "SELECT sum(temperature) FROM t \
         WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))'))",
    )
    .await;

    assert_eq!(
        sum_of(&ctx, &plan).await,
        303.0,
        "temperatures 100, 101 and 102"
    );
    assert_eq!(counter(&plan, "geoparquet_rows_pruned_filter"), Some(1));
}

/// A plain column filter drops the rows of a kept row group that fail it.
#[tokio::test]
async fn a_plain_column_filter_filters_rows_inside_a_kept_row_group() {
    let (ctx, _dir) = table(4).await;
    // Row group 1 holds time 40, 50, 60 and 70. Statistics keep only it, and
    // the row filter drops 60 and 70.
    let plan = physical_plan(
        &ctx,
        "SELECT sum(temperature) FROM t WHERE time >= 40 AND time < 60",
    )
    .await;

    assert_eq!(sum_of(&ctx, &plan).await, 209.0, "temperatures 104 and 105");
    assert_eq!(counter(&plan, "geoparquet_rows_pruned_filter"), Some(2));
}

/// A selective range filter runs as its own first row filter step, and the
/// other filters follow on the rows it kept. The answer is the same.
#[tokio::test]
async fn a_selective_column_filter_runs_first_and_answers_the_same() {
    let (ctx, _dir) = table(4).await;
    // Statistics keep row group 3 (time 120 to 150). In it, `time >= 140`
    // keeps an estimated third of the rows, so it becomes the first step.
    let plan = physical_plan(
        &ctx,
        "SELECT sum(temperature) FROM t WHERE temperature > 0 AND time >= 140",
    )
    .await;

    assert_eq!(sum_of(&ctx, &plan).await, 229.0, "temperatures 114 and 115");
    assert_eq!(counter(&plan, "geoparquet_rows_pruned_filter"), Some(2));
}

/// A WKB file with a bbox covering column gets the same row filter as a
/// native point column: the box test reads the covering, not the WKB.
#[tokio::test]
async fn a_box_filters_wkb_rows_through_the_bbox_covering() {
    let dir = tempfile::tempdir().unwrap();
    write_wkb_fixture(&dir.path().join("part-0.geoparquet"), 4);
    let ctx = session_over(dir.path()).await;
    let plan = physical_plan(
        &ctx,
        "SELECT sum(temperature) FROM t \
         WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((0 0, 2 0, 2 2, 0 2, 0 0))'))",
    )
    .await;

    assert_eq!(
        sum_of(&ctx, &plan).await,
        303.0,
        "temperatures 100, 101 and 102"
    );
    assert_eq!(counter(&plan, "geoparquet_row_groups_pruned"), Some(3));
    assert_eq!(counter(&plan, "geoparquet_rows_pruned_filter"), Some(1));
}

/// True when `plan` holds a `FilterExec`, so a filter runs above the scan.
fn has_filter_exec(plan: &Arc<dyn ExecutionPlan>) -> bool {
    displayable(plan.as_ref())
        .indent(true)
        .to_string()
        .contains("FilterExec")
}

/// With `pushdown_filters` on, the default, the scan applies a plain column
/// filter in full, and no filter runs above it.
#[tokio::test]
async fn a_plain_column_filter_is_applied_in_the_scan() {
    let (ctx, _dir) = table(4).await;
    let plan = physical_plan(
        &ctx,
        "SELECT sum(temperature) FROM t WHERE time >= 40 AND time < 60",
    )
    .await;

    assert!(!has_filter_exec(&plan), "the scan applies the filter");
    assert_eq!(sum_of(&ctx, &plan).await, 209.0, "temperatures 104 and 105");
}

/// A spatial filter only prunes in the scan, so it still runs above it.
#[tokio::test]
async fn a_spatial_filter_stays_above_the_scan() {
    let (ctx, _dir) = table(4).await;
    let plan = physical_plan(
        &ctx,
        "SELECT count(*) FROM t \
         WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((0 0, 6 0, 6 6, 0 6, 0 0))')) \
         AND time >= 40",
    )
    .await;

    assert!(
        has_filter_exec(&plan),
        "the spatial filter runs above the scan"
    );
    assert_eq!(count_of(&ctx, &plan).await, 3);
}

/// With `pushdown_filters` off, the scan builds no row filter, and every
/// filter runs above it. Row group pruning still works.
#[tokio::test]
async fn pushdown_filters_off_keeps_every_filter_above_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    write_fixture(&dir.path().join("part-0.geoparquet"), 4);
    let options = GeoParquetOptions {
        pushdown_filters: Some(false),
        ..Default::default()
    };
    let ctx = session_with(dir.path(), options, None).await;
    let plan = physical_plan(
        &ctx,
        "SELECT sum(temperature) FROM t WHERE time >= 40 AND time < 60",
    )
    .await;

    assert!(has_filter_exec(&plan), "the filter runs above the scan");
    assert_eq!(sum_of(&ctx, &plan).await, 209.0, "temperatures 104 and 105");
    assert_eq!(counter(&plan, "geoparquet_rows_pruned_filter"), Some(0));
    assert_eq!(
        counter(&plan, "geoparquet_row_groups_pruned_statistics"),
        Some(3)
    );
}

/// A plain Parquet file with an Int64 `time` column and, if given, an `extra` column.
fn write_plain_file(path: &std::path::Path, time: Vec<i64>, extra: Option<Vec<Option<i64>>>) {
    let mut fields = vec![Field::new("time", DataType::Int64, false)];
    let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(time))];
    if let Some(extra) = extra {
        fields.push(Field::new("extra", DataType::Int64, true));
        columns.push(Arc::new(Int64Array::from(extra)));
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// An exact filter on a column one file lacks reads that column as null in
/// that file, as the filter above the scan would.
#[tokio::test]
async fn an_exact_filter_reads_a_missing_column_as_null() {
    let dir = tempfile::tempdir().unwrap();
    write_plain_file(
        &dir.path().join("a.geoparquet"),
        vec![1, 2, 3],
        Some(vec![Some(10), Some(1), None]),
    );
    write_plain_file(&dir.path().join("b.geoparquet"), vec![4, 5], None);
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("extra", DataType::Int64, true),
    ]));
    let ctx = session_with(dir.path(), GeoParquetOptions::default(), Some(schema)).await;

    let plan = physical_plan(&ctx, "SELECT count(*) FROM t WHERE extra > 5").await;
    assert!(!has_filter_exec(&plan), "the scan applies the filter");
    assert_eq!(count_of(&ctx, &plan).await, 1, "only extra = 10");

    let plan = physical_plan(&ctx, "SELECT count(*) FROM t WHERE extra IS NULL").await;
    assert!(!has_filter_exec(&plan), "the scan applies the filter");
    assert_eq!(
        count_of(&ctx, &plan).await,
        3,
        "one null in a, every row of b"
    );
}

/// A plain Parquet file of 1000 rows in one row group, with a page each 10 rows.
fn write_paged_file(path: &std::path::Path) {
    let mut time = Vec::with_capacity(1000);
    let mut value = Vec::with_capacity(1000);
    for i in 0..1000i64 {
        time.push(i);
        value.push(i as f64 * 0.5);
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new("value", DataType::Float64, false),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(time)),
        Arc::new(Float64Array::from(value)),
    ];
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    let props = WriterProperties::builder()
        .set_data_page_row_count_limit(10)
        .set_write_batch_size(10)
        .build();
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

/// The `(time, value)` pairs of `batches`, in order.
fn time_value_rows(batches: &[RecordBatch]) -> Vec<(i64, f64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let time = batch.column(0).as_primitive::<Int64Type>();
        let value = batch.column(1).as_primitive::<Float64Type>();
        for i in 0..batch.num_rows() {
            rows.push((time.value(i), value.value(i)));
        }
    }
    rows
}

/// With `enable_page_index` on, the row filter reads only some pages. The
/// rows are the same as with the option off.
#[tokio::test]
async fn the_page_index_returns_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    write_paged_file(&dir.path().join("paged.geoparquet"));
    let sql = "SELECT time, value FROM t WHERE time >= 123 AND time < 177 ORDER BY time";

    let off = session_with(dir.path(), GeoParquetOptions::default(), None).await;
    let without_index = time_value_rows(&query(&off, sql).await);

    let options = GeoParquetOptions {
        enable_page_index: Some(true),
        ..Default::default()
    };
    let on = session_with(dir.path(), options, None).await;
    let plan = physical_plan(&on, sql).await;
    let with_index = time_value_rows(&collect(Arc::clone(&plan), on.task_ctx()).await.unwrap());

    assert_eq!(without_index.len(), 54);
    assert_eq!(without_index.first(), Some(&(123, 61.5)));
    assert_eq!(with_index, without_index);
    assert_eq!(counter(&plan, "geoparquet_rows_pruned_filter"), Some(946));
}

/// A filter that statistics cannot decide reads every row group and still
/// answers correctly.
#[tokio::test]
async fn a_filter_statistics_cannot_decide_prunes_nothing() {
    let (ctx, _dir) = table(4).await;
    let plan = physical_plan(&ctx, "SELECT count(*) FROM t WHERE time % 20 = 0").await;

    assert_eq!(count_of(&ctx, &plan).await, 8);
    assert_eq!(
        counter(&plan, "geoparquet_row_groups_pruned_statistics"),
        Some(0)
    );
}

/// An equality filter drops a row group whose min/max range holds the value
/// but whose bloom filter does not.
#[tokio::test]
async fn an_equality_filter_prunes_row_groups_by_bloom_filters() {
    let (ctx, _dir) = table(4).await;
    // `time` is 10 * i. Row group 1 spans 40..=70, so its statistics keep 45.
    let plan = physical_plan(&ctx, "SELECT count(*) FROM t WHERE time = 45").await;
    assert_eq!(count_of(&ctx, &plan).await, 0);
    assert_eq!(
        counter(&plan, "geoparquet_row_groups_pruned_statistics"),
        Some(3)
    );
    assert_eq!(
        counter(&plan, "geoparquet_row_groups_pruned_bloom_filter"),
        Some(1)
    );

    // A value in the file keeps its row group.
    let plan = physical_plan(&ctx, "SELECT count(*) FROM t WHERE time = 50").await;
    assert_eq!(count_of(&ctx, &plan).await, 1);
    assert_eq!(
        counter(&plan, "geoparquet_row_groups_pruned_bloom_filter"),
        Some(0)
    );
}

// ── statistics ──────────────────────────────────────────────────────────────

/// A GeoParquet file reports its row count and a range per plain column, so file
/// pruning can drop it before the row group step runs.
#[tokio::test]
async fn infer_stats_reports_a_range_per_plain_column() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("part-0.geoparquet");
    write_fixture(&path, 2);

    let ctx = SessionContext::new();
    let store = ctx
        .runtime_env()
        .object_store(&ListingTableUrl::parse(dir.path().to_str().unwrap()).unwrap())
        .unwrap();
    let object = ObjectMeta {
        location: object_store::path::Path::from_filesystem_path(&path).unwrap(),
        last_modified: Default::default(),
        size: std::fs::metadata(&path).unwrap().len(),
        e_tag: None,
        version: None,
    };

    let format = format();
    let schema = format
        .infer_schema(&ctx.state(), &store, std::slice::from_ref(&object))
        .await
        .expect("schema");
    let stats = format
        .infer_stats(&ctx.state(), &store, schema.clone(), &object)
        .await
        .expect("statistics");

    assert_eq!(
        stats.num_rows.get_value().copied(),
        Some(2 * ROW_GROUP_ROWS)
    );

    let range = |name: &str| {
        let index = schema.index_of(name).expect("column");
        let column = &stats.column_statistics[index];
        (
            column.min_value.get_value().cloned(),
            column.max_value.get_value().cloned(),
        )
    };

    use datafusion::common::ScalarValue;
    assert_eq!(
        range("time"),
        (
            Some(ScalarValue::Int64(Some(0))),
            Some(ScalarValue::Int64(Some(70)))
        )
    );
    assert_eq!(
        range("temperature"),
        (
            Some(ScalarValue::Float64(Some(100.0))),
            Some(ScalarValue::Float64(Some(107.0)))
        )
    );

    // The geometry column reports no range. A range is one minimum and one
    // maximum value, and a bounding box is neither, so a struct scalar here
    // would be a number nobody can read. Its boxes are per row group, and the
    // scan uses them there.
    assert_eq!(range("geometry"), (None, None));
}

// ── view types ──────────────────────────────────────────────────────────────

/// A file with a `large_string`, a `string` and a `binary` column, and WKB points.
fn write_string_fixture(path: &std::path::Path) {
    let mut wkb = arrow::array::BinaryBuilder::new();
    for i in 0..3 {
        let mut point = vec![1u8];
        point.extend_from_slice(&1u32.to_le_bytes());
        point.extend_from_slice(&(i as f64).to_le_bytes());
        point.extend_from_slice(&(i as f64).to_le_bytes());
        wkb.append_value(point);
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("platform", DataType::LargeUtf8, true),
        Field::new("kind", DataType::Utf8, true),
        Field::new("blob", DataType::Binary, true),
        Field::new("geometry", DataType::Binary, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(arrow::array::LargeStringArray::from(vec!["a", "b", "c"])) as ArrayRef,
            Arc::new(arrow::array::StringArray::from(vec!["x", "y", "z"])),
            Arc::new(arrow::array::BinaryArray::from(vec![
                b"1".as_ref(),
                b"2".as_ref(),
                b"3".as_ref(),
            ])),
            Arc::new(wkb.finish()),
        ],
    )
    .unwrap();
    let geo = serde_json::json!({
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}}
    });
    let file = std::fs::File::create(path).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.append_key_value_metadata(parquet::file::metadata::KeyValue::new(
        "geo".to_string(),
        geo.to_string(),
    ));
    writer.finish().unwrap();
}

/// The column types and the `kind` of row `platform = 'b'` under `force_view_types`.
async fn read_with_view_types(force: Option<bool>) -> (Vec<DataType>, String) {
    let dir = tempfile::tempdir().unwrap();
    write_string_fixture(&dir.path().join("part-0.geoparquet"));
    let ctx = SessionContext::new();
    let format = Arc::new(GeoParquetFormat::new(GeoParquetOptions {
        force_view_types: force,
        ..Default::default()
    }));
    let options = ListingOptions::new(format).with_file_extension(".geoparquet");
    let url = ListingTableUrl::parse(dir.path().to_str().unwrap()).unwrap();
    let schema = options.infer_schema(&ctx.state(), &url).await.unwrap();
    let config = ListingTableConfig::new(url)
        .with_listing_options(options)
        .with_schema(schema);
    ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
        .unwrap();

    let batch = one_batch(
        query(
            &ctx,
            "SELECT platform, kind, blob, geometry FROM t WHERE platform = 'b'",
        )
        .await,
    );
    assert_eq!(batch.num_rows(), 1);
    let mut types = Vec::new();
    for field in batch.schema().fields() {
        types.push(field.data_type().clone());
    }
    let kind = arrow::util::display::array_value_to_string(batch.column(1), 0).unwrap();
    (types, kind)
}

/// Without the option, only the `large_string` column reads as a view.
#[tokio::test]
async fn the_default_reads_large_strings_as_views() {
    let (types, kind) = read_with_view_types(None).await;
    assert_eq!(types[0], DataType::Utf8View);
    assert_eq!(types[1], DataType::Utf8);
    assert_eq!(types[2], DataType::Binary);
    assert!(matches!(types[3], DataType::Struct(_)), "{:?}", types[3]);
    assert_eq!(kind, "y");
}

/// `force_view_types = true` reads strings and binaries as views. Geometry still decodes.
#[tokio::test]
async fn force_view_types_reads_every_string_and_binary_as_a_view() {
    let (types, kind) = read_with_view_types(Some(true)).await;
    assert_eq!(types[0], DataType::Utf8View);
    assert_eq!(types[1], DataType::Utf8View);
    assert_eq!(types[2], DataType::BinaryView);
    assert!(matches!(types[3], DataType::Struct(_)), "{:?}", types[3]);
    assert_eq!(kind, "y");
}

/// `force_view_types = false` keeps each file type.
#[tokio::test]
async fn force_view_types_false_keeps_the_file_types() {
    let (types, kind) = read_with_view_types(Some(false)).await;
    assert_eq!(types[0], DataType::LargeUtf8);
    assert_eq!(types[1], DataType::Utf8);
    assert_eq!(types[2], DataType::Binary);
    assert!(matches!(types[3], DataType::Struct(_)), "{:?}", types[3]);
    assert_eq!(kind, "y");
}

// ── row group read-ahead ────────────────────────────────────────────────────

/// A session with table `t` over the files of `dir`, with a format that the
/// factory makes from the table options `keys`.
async fn session_with_keys(dir: &std::path::Path, keys: &[(&str, &str)]) -> SessionContext {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    datafusion_spatial::register_all(&ctx);
    let mut options = HashMap::new();
    for (key, value) in keys {
        options.insert(key.to_string(), value.to_string());
    }
    let format = GeoParquetFormatFactory::new(GeoParquetOptions::default())
        .create(&ctx.state(), &options)
        .unwrap();
    let listing = ListingOptions::new(format).with_file_extension(".geoparquet");
    let url = ListingTableUrl::parse(dir.to_str().unwrap()).unwrap();
    let schema = listing.infer_schema(&ctx.state(), &url).await.unwrap();
    let config = ListingTableConfig::new(url)
        .with_listing_options(listing)
        .with_schema(schema);
    ctx.register_table("t", Arc::new(ListingTable::try_new(config).unwrap()))
        .unwrap();
    ctx
}

/// The read-ahead of the first GeoParquet scan in `plan`.
fn read_ahead_of(plan: &Arc<dyn ExecutionPlan>) -> Option<PrefetchOptions> {
    let mut stack = vec![Arc::clone(plan)];
    while let Some(node) = stack.pop() {
        if let Some(exec) = node.downcast_ref::<DataSourceExec>()
            && let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>()
            && let Some(source) = config.file_source().downcast_ref::<GeoParquetSource>()
        {
            return source.read_ahead();
        }
        for child in node.children() {
            stack.push(Arc::clone(child));
        }
    }
    panic!("no GeoParquet scan in the plan");
}

const READ_AHEAD_SQL: &str = "SELECT time, temperature FROM t WHERE time % 30 = 0 ORDER BY time";

#[tokio::test]
async fn row_group_read_ahead_is_off_by_default() {
    let (_, dir) = table(2).await;
    let ctx = session_with_keys(dir.path(), &[]).await;
    let plan = physical_plan(&ctx, READ_AHEAD_SQL).await;
    assert_eq!(read_ahead_of(&plan), None);
}

#[tokio::test]
async fn a_table_option_turns_row_group_read_ahead_on() {
    let (_, dir) = table(2).await;
    for key in ["row_group_read_ahead", "format.row_group_read_ahead"] {
        let ctx = session_with_keys(dir.path(), &[(key, "true")]).await;
        let plan = physical_plan(&ctx, READ_AHEAD_SQL).await;
        assert_eq!(read_ahead_of(&plan), Some(PrefetchOptions::REMOTE), "{key}");
    }
    let ctx = session_with_keys(
        dir.path(),
        &[
            ("row_group_read_ahead", "true"),
            ("lead_column_read_ahead", "false"),
        ],
    )
    .await;
    let plan = physical_plan(&ctx, READ_AHEAD_SQL).await;
    assert_eq!(
        read_ahead_of(&plan),
        Some(PrefetchOptions::REMOTE.with_lead_columns(false))
    );
}

#[tokio::test]
async fn an_invalid_read_ahead_option_is_an_error() {
    let ctx = SessionContext::new();
    for key in ["row_group_read_ahead", "lead_column_read_ahead"] {
        let options = HashMap::from([(key.to_string(), "often".to_string())]);
        let error = GeoParquetFormatFactory::new(GeoParquetOptions::default())
            .create(&ctx.state(), &options)
            .unwrap_err()
            .to_string();
        assert!(error.contains(key), "{error}");
    }
}

/// The `(time, temperature)` pairs of `batches`, in order.
fn time_temperature_rows(batches: &[RecordBatch]) -> Vec<(i64, f64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let time = batch.column(0).as_primitive::<Int64Type>();
        let temperature = batch.column(1).as_primitive::<Float64Type>();
        for i in 0..batch.num_rows() {
            rows.push((time.value(i), temperature.value(i)));
        }
    }
    rows
}

/// With the read-ahead on, with and without the lead column rule, a scan
/// returns the same rows as with it off. The second query prunes row groups
/// by statistics, bloom filters and the box before the read-ahead starts.
#[tokio::test]
async fn row_group_read_ahead_returns_the_same_rows() {
    let (_, dir) = table(16).await;
    let queries = [
        READ_AHEAD_SQL,
        "SELECT time, temperature FROM t \
         WHERE ST_Intersects(geometry, ST_GeomFromText('POLYGON((10 10, 50 10, 50 50, 10 50, 10 10))')) \
         AND time >= 200 AND time <> 330 ORDER BY time",
    ];
    let settings: [&[(&str, &str)]; 3] = [
        &[("row_group_read_ahead", "false")],
        &[("row_group_read_ahead", "true")],
        &[
            ("row_group_read_ahead", "true"),
            ("lead_column_read_ahead", "false"),
        ],
    ];
    for sql in queries {
        let mut results = Vec::new();
        for keys in settings {
            let ctx = session_with_keys(dir.path(), keys).await;
            results.push(time_temperature_rows(&query(&ctx, sql).await));
        }
        assert!(!results[0].is_empty(), "{sql}");
        assert_eq!(results[1], results[0], "{sql}");
        assert_eq!(results[2], results[0], "{sql}");
    }
}

// ── plan metrics ────────────────────────────────────────────────────────────

/// The value of a named counter anywhere in `plan`, or `None` if no node has one.
fn counter(plan: &Arc<dyn ExecutionPlan>, name: &str) -> Option<usize> {
    struct Find<'a> {
        name: &'a str,
        found: Option<usize>,
    }

    impl ExecutionPlanVisitor for Find<'_> {
        type Error = std::convert::Infallible;

        fn pre_visit(&mut self, plan: &dyn ExecutionPlan) -> Result<bool, Self::Error> {
            if let Some(metrics) = plan.metrics() {
                for metric in metrics.iter() {
                    if metric.value().name() == self.name {
                        let total = self.found.unwrap_or(0) + metric.value().as_usize();
                        self.found = Some(total);
                    }
                }
            }
            Ok(true)
        }
    }

    let mut find = Find { name, found: None };
    accept(plan.as_ref(), &mut find).expect("the visit cannot fail");
    find.found
}
