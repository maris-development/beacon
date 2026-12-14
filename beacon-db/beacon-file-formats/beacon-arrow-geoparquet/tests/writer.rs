//! End-to-end checks on the GeoParquet writer: `COPY ... STORED AS GEOPARQUET`
//! through the DataFusion SQL planner, then a read of the file it writes.

use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Float64Type};
use beacon_arrow_geoparquet::datafusion::{
    GeoParquetFormat, GeoParquetFormatFactory, GeoParquetOptions,
};
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::Value;

/// A session with the GeoParquet format and the spatial functions.
fn session() -> SessionContext {
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    datafusion_spatial::register_all(&ctx);
    ctx.state_ref()
        .write()
        .register_file_format(Arc::new(GeoParquetFormatFactory::default()), true)
        .unwrap();
    ctx
}

/// The path of `name` in `dir`, with forward slashes for the SQL text.
fn path_in(dir: &tempfile::TempDir, name: &str) -> String {
    dir.path().join(name).to_string_lossy().replace('\\', "/")
}

/// Run `COPY (<query>) TO <path> STORED AS GEOPARQUET <options>`.
async fn copy(
    ctx: &SessionContext,
    query: &str,
    path: &str,
    options: &str,
) -> datafusion::error::Result<()> {
    let sql = format!("COPY ({query}) TO '{path}' STORED AS GEOPARQUET {options}");
    ctx.sql(&sql).await?.collect().await?;
    Ok(())
}

async fn copy_ok(ctx: &SessionContext, query: &str, path: &str, options: &str) {
    copy(ctx, query, path, options)
        .await
        .unwrap_or_else(|e| panic!("COPY ({query}) {options}: {e}"));
}

async fn copy_err(ctx: &SessionContext, query: &str, path: &str, options: &str) -> String {
    match copy(ctx, query, path, options).await {
        Ok(()) => panic!("COPY ({query}) {options} should fail"),
        Err(e) => e.to_string(),
    }
}

/// The `geo` key of the file metadata, as JSON.
fn geo_metadata(path: &str) -> Value {
    let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    let geo = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|entry| entry.key == "geo"))
        .and_then(|entry| entry.value.clone())
        .expect("the file holds the `geo` key");
    serde_json::from_str(&geo).unwrap()
}

/// The rows of the file, as plain Parquet.
fn parquet_rows(path: &str) -> RecordBatch {
    let file = std::fs::File::open(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap();
    let batches: Vec<RecordBatch> = reader.collect::<Result<_, _>>().unwrap();
    arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
}

/// The column names of the file.
fn column_names(path: &str) -> Vec<String> {
    parquet_rows(path)
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

/// The (x, y) of each point in the struct column `name`.
fn points(path: &str, name: &str) -> Vec<Option<(f64, f64)>> {
    let rows = parquet_rows(path);
    let column = rows.column_by_name(name).expect("the point column");
    let column = column.as_struct();
    let x = column
        .column_by_name("x")
        .unwrap()
        .as_primitive::<Float64Type>();
    let y = column
        .column_by_name("y")
        .unwrap()
        .as_primitive::<Float64Type>();
    (0..column.len())
        .map(|i| (!column.is_null(i)).then(|| (x.value(i), y.value(i))))
        .collect()
}

/// Register the file as table `name` through the Beacon GeoParquet reader.
async fn register(ctx: &SessionContext, name: &str, path: &str) {
    let format = Arc::new(GeoParquetFormat::new(GeoParquetOptions::default()));
    let options = ListingOptions::new(format).with_file_extension(".geoparquet");
    let url = ListingTableUrl::parse(path).unwrap();
    let schema = options
        .infer_schema(&ctx.state(), &url)
        .await
        .expect("Beacon reads the file back");
    let config = ListingTableConfig::new(url)
        .with_listing_options(options)
        .with_schema(schema);
    ctx.register_table(name, Arc::new(ListingTable::try_new(config).unwrap()))
        .unwrap();
}

// ── lon/lat detection ──────────────────────────────────────────────────

/// `salinity` contains `y`, but it is not a latitude name as a whole, so the
/// point comes from `lon` and `lat`.
#[tokio::test]
async fn detection_matches_whole_column_names() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 35.1 AS salinity, 4.5 AS lon, 52.0 AS lat",
        &path,
        "",
    )
    .await;
    assert_eq!(points(&path, "geometry"), vec![Some((4.5, 52.0))]);
}

/// `platform` contains `lat`, but it is not a latitude column.
#[tokio::test]
async fn a_column_that_contains_lat_does_not_hide_the_latitude() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 'p1' AS platform, 4.5 AS longitude, 52.0 AS latitude",
        &path,
        "",
    )
    .await;
    assert_eq!(points(&path, "geometry"), vec![Some((4.5, 52.0))]);
}

#[tokio::test]
async fn detection_ignores_the_case_of_the_name() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(&ctx, "SELECT 4.5 AS \"LON\", 52.0 AS \"Lat\"", &path, "").await;
    assert_eq!(points(&path, "geometry"), vec![Some((4.5, 52.0))]);
}

#[tokio::test]
async fn no_coordinate_column_is_an_error_that_names_the_options() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let error = copy_err(
        &ctx,
        "SELECT 1 AS id, 2.0 AS temperature",
        &path_in(&dir, "out.geoparquet"),
        "",
    )
    .await;
    for word in ["longitude_column", "latitude_column", "ST_Point"] {
        assert!(error.contains(word), "{word} missing from: {error}");
    }
}

#[tokio::test]
async fn two_longitude_candidates_are_an_error() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let error = copy_err(
        &ctx,
        "SELECT 1.0 AS lon, 2.0 AS x, 3.0 AS lat",
        &path_in(&dir, "out.geoparquet"),
        "",
    )
    .await;
    for word in ["lon", "x", "longitude_column"] {
        assert!(error.contains(word), "{word} missing from: {error}");
    }
}

// ── COPY options ───────────────────────────────────────────────────────

/// `east` and `north` are no names that the detection knows.
#[tokio::test]
async fn options_name_the_coordinate_columns() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 4.5 AS east, 52.0 AS north",
        &path,
        "OPTIONS ('longitude_column' 'east', 'latitude_column' 'north')",
    )
    .await;
    assert_eq!(points(&path, "geometry"), vec![Some((4.5, 52.0))]);
}

/// The options win over the detection.
#[tokio::test]
async fn options_win_over_the_detection() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 1.0 AS lon, 2.0 AS lat, 4.5 AS east, 52.0 AS north",
        &path,
        "OPTIONS ('longitude_column' 'east', 'latitude_column' 'north')",
    )
    .await;
    assert_eq!(points(&path, "geometry"), vec![Some((4.5, 52.0))]);
}

#[tokio::test]
async fn an_option_that_names_no_column_is_an_error() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let error = copy_err(
        &ctx,
        "SELECT 4.5 AS lon, 52.0 AS lat",
        &path_in(&dir, "out.geoparquet"),
        "OPTIONS ('longitude_column' 'does_not_exist')",
    )
    .await;
    assert!(error.contains("does_not_exist"), "{error}");
}

#[tokio::test]
async fn an_unknown_option_is_an_error() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let error = copy_err(
        &ctx,
        "SELECT 4.5 AS lon, 52.0 AS lat",
        &path_in(&dir, "out.geoparquet"),
        "OPTIONS ('longitude' 'lon')",
    )
    .await;
    assert!(
        error.contains("longitude") && error.contains("longitude_column"),
        "{error}"
    );
}

#[tokio::test]
async fn the_geometry_column_option_names_the_point_column() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 4.5 AS lon, 52.0 AS lat",
        &path,
        "OPTIONS ('geometry_column' 'geom')",
    )
    .await;
    assert_eq!(column_names(&path), vec!["lon", "lat", "geom"]);
    assert_eq!(geo_metadata(&path)["primary_column"], "geom");
    assert_eq!(points(&path, "geom"), vec![Some((4.5, 52.0))]);
}

/// The generated column cannot replace a column of the result.
#[tokio::test]
async fn a_generated_column_name_that_exists_is_an_error() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let error = copy_err(
        &ctx,
        "SELECT 4.5 AS lon, 52.0 AS lat, 'a' AS geometry",
        &path_in(&dir, "out.geoparquet"),
        "",
    )
    .await;
    assert!(error.contains("geometry_column"), "{error}");
}

// ── bounding box ───────────────────────────────────────────────────────

/// A file without one non-null point gets no bbox, and Beacon reads it back.
#[tokio::test]
async fn all_null_points_leave_out_the_bbox() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT CAST(NULL AS DOUBLE) AS lon, CAST(NULL AS DOUBLE) AS lat",
        &path,
        "",
    )
    .await;
    let geo = geo_metadata(&path);
    assert!(
        geo["columns"]["geometry"].get("bbox").is_none(),
        "geo metadata: {geo}"
    );
    register(&ctx, "t", &path).await;
    let rows = ctx
        .sql("SELECT count(*) FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(rows[0].num_rows(), 1);
}

#[tokio::test]
async fn the_bbox_covers_the_points() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT * FROM (VALUES (1.0, 2.0), (3.0, 4.0), (NULL, 9.0)) AS v(lon, lat)",
        &path,
        "",
    )
    .await;
    let geo = geo_metadata(&path);
    assert_eq!(
        geo["columns"]["geometry"]["bbox"],
        serde_json::json!([1.0, 2.0, 3.0, 4.0])
    );
}

// ── geometry columns ───────────────────────────────────────────────────

/// A GeoArrow column is written as it is. No lon/lat point is added.
#[tokio::test]
async fn a_point_column_is_written_as_it_is() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 1 AS id, 9.0 AS lon, 9.0 AS lat, ST_Point(4.5, 52.0) AS geom",
        &path,
        "",
    )
    .await;
    assert_eq!(column_names(&path), vec!["id", "lon", "lat", "geom"]);
    assert_eq!(geo_metadata(&path)["primary_column"], "geom");
    assert_eq!(points(&path, "geom"), vec![Some((4.5, 52.0))]);
}

#[tokio::test]
async fn the_column_named_geometry_is_the_primary_column() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT ST_Point(1.0, 2.0) AS a, ST_Point(3.0, 4.0) AS geometry",
        &path,
        "",
    )
    .await;
    assert_eq!(geo_metadata(&path)["primary_column"], "geometry");
}

#[tokio::test]
async fn without_a_geometry_name_the_first_geometry_column_is_primary() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT ST_Point(1.0, 2.0) AS b, ST_Point(3.0, 4.0) AS a",
        &path,
        "",
    )
    .await;
    let geo = geo_metadata(&path);
    assert_eq!(geo["primary_column"], "b");
    assert!(geo["columns"].get("a").is_some(), "geo metadata: {geo}");
}

/// `geometry_column` picks the primary column among the geometry columns.
#[tokio::test]
async fn the_geometry_column_option_picks_the_primary_column() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT ST_Point(1.0, 2.0) AS b, ST_Point(3.0, 4.0) AS a",
        &path,
        "OPTIONS ('geometry_column' 'a')",
    )
    .await;
    assert_eq!(geo_metadata(&path)["primary_column"], "a");
}

// ── geometry encoding ──────────────────────────────────────────────────

/// True when column `name` of the file is a WKB binary column.
fn is_binary(path: &str, name: &str) -> bool {
    matches!(
        parquet_rows(path).column_by_name(name).unwrap().data_type(),
        DataType::Binary | DataType::LargeBinary
    )
}

/// `geometry_encoding` `wkb` writes a generated point column as WKB.
#[tokio::test]
async fn the_wkb_encoding_writes_a_point_column_as_wkb() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 4.5 AS lon, 52.0 AS lat",
        &path,
        "OPTIONS ('geometry_encoding' 'wkb')",
    )
    .await;
    let geo = geo_metadata(&path);
    assert_eq!(geo["columns"]["geometry"]["encoding"], "WKB");
    assert_eq!(
        geo["columns"]["geometry"]["geometry_types"],
        serde_json::json!(["Point"])
    );
    assert!(is_binary(&path, "geometry"));

    // Beacon decodes the WKB back to a GeoArrow point.
    register(&ctx, "t", &path).await;
    let rows = ctx
        .sql("SELECT ST_X(geometry) AS x, ST_Y(geometry) AS y FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let x = rows[0].column(0).as_primitive::<Float64Type>().value(0);
    let y = rows[0].column(1).as_primitive::<Float64Type>().value(0);
    assert_eq!((x, y), (4.5, 52.0));
}

/// The encoding applies to a geometry column of the result too, in any case.
#[tokio::test]
async fn the_wkb_encoding_writes_a_geometry_column_as_wkb() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT ST_Point(4.5, 52.0) AS geom",
        &path,
        "OPTIONS ('geometry_encoding' 'WKB')",
    )
    .await;
    assert_eq!(geo_metadata(&path)["columns"]["geom"]["encoding"], "WKB");
    assert!(is_binary(&path, "geom"));
}

/// `geoarrow` is the default: a point column stays native.
#[tokio::test]
async fn the_geoarrow_encoding_keeps_a_point_column_native() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 4.5 AS lon, 52.0 AS lat",
        &path,
        "OPTIONS ('geometry_encoding' 'geoarrow')",
    )
    .await;
    assert_eq!(
        geo_metadata(&path)["columns"]["geometry"]["encoding"],
        "point"
    );
    assert_eq!(points(&path, "geometry"), vec![Some((4.5, 52.0))]);
}

#[tokio::test]
async fn an_unknown_encoding_is_an_error() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let error = copy_err(
        &ctx,
        "SELECT 4.5 AS lon, 52.0 AS lat",
        &path_in(&dir, "out.geoparquet"),
        "OPTIONS ('geometry_encoding' 'wkt')",
    )
    .await;
    for word in ["wkt", "geoarrow", "wkb"] {
        assert!(error.contains(word), "{word} missing from: {error}");
    }
}

/// A mixed geometry column has no native GeoParquet encoding, so it is WKB.
#[tokio::test]
async fn a_mixed_geometry_column_is_written_as_wkb() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT 1 AS id, ST_GeomFromText('LINESTRING (0 0, 2 3)') AS geometry",
        &path,
        "",
    )
    .await;
    let geo = geo_metadata(&path);
    assert_eq!(geo["columns"]["geometry"]["encoding"], "WKB");
    assert_eq!(
        geo["columns"]["geometry"]["bbox"],
        serde_json::json!([0.0, 0.0, 2.0, 3.0])
    );
    assert_eq!(column_names(&path), vec!["id", "geometry"]);
    assert!(matches!(
        parquet_rows(&path).column(1).data_type(),
        DataType::Binary | DataType::LargeBinary
    ));
}

/// A copy of a GeoParquet table keeps its one geometry column.
#[tokio::test]
async fn a_copy_of_a_geoparquet_table_keeps_one_geometry_column() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let first = path_in(&dir, "first.geoparquet");
    copy_ok(&ctx, "SELECT 1 AS id, 4.5 AS lon, 52.0 AS lat", &first, "").await;
    register(&ctx, "t", &first).await;

    let second = path_in(&dir, "second.geoparquet");
    copy_ok(&ctx, "SELECT * FROM t", &second, "").await;
    assert_eq!(column_names(&second), vec!["id", "lon", "lat", "geometry"]);
    assert_eq!(points(&second, "geometry"), vec![Some((4.5, 52.0))]);
}

// ── coordinate reference system ────────────────────────────────────────

/// A PROJJSON CRS in the GeoArrow field metadata goes into the file.
#[tokio::test]
async fn a_projjson_crs_goes_into_the_file() {
    use geoarrow::array::PointBuilder;
    use geoarrow::datatypes::{Dimension, Metadata, PointType};
    use geoarrow_array::GeoArrowArray;

    let projjson = serde_json::json!({
        "type": "GeographicCRS",
        "name": "test CRS",
        "id": { "authority": "EPSG", "code": 4326 }
    });
    let point_type = PointType::new(
        Dimension::XY,
        Arc::new(Metadata::new(
            geoarrow_schema::Crs::from_projjson(projjson.clone()),
            None,
        )),
    );
    let schema = Arc::new(arrow::datatypes::Schema::new(vec![
        point_type.to_field("geometry", true),
    ]));
    let mut builder = PointBuilder::new(point_type);
    builder.push_coord(Some(&(4.5_f64, 52.0_f64)));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![builder.finish().to_array_ref()]).unwrap();
    let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![batch]]).unwrap();

    let ctx = session();
    ctx.register_table("mem", Arc::new(table)).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(&ctx, "SELECT * FROM mem", &path, "").await;
    assert_eq!(geo_metadata(&path)["columns"]["geometry"]["crs"], projjson);
}

/// SRID 4326 is the GeoParquet default, so the file states no CRS.
#[tokio::test]
async fn srid_4326_writes_the_default_crs() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT ST_SetSRID(ST_Point(4.5, 52.0), 4326) AS geometry",
        &path,
        "",
    )
    .await;
    let geo = geo_metadata(&path);
    assert!(
        geo["columns"]["geometry"].get("crs").is_none(),
        "geo metadata: {geo}"
    );
}

/// Beacon cannot write another SRID as PROJJSON. The file states an unknown
/// CRS, not the default.
#[tokio::test]
async fn another_srid_writes_an_unknown_crs() {
    let ctx = session();
    let dir = tempfile::tempdir().unwrap();
    let path = path_in(&dir, "out.geoparquet");
    copy_ok(
        &ctx,
        "SELECT ST_SetSRID(ST_Point(500000.0, 6800000.0), 3857) AS geometry",
        &path,
        "",
    )
    .await;
    let geo = geo_metadata(&path);
    assert_eq!(
        geo["columns"]["geometry"].get("crs"),
        Some(&Value::Null),
        "geo metadata: {geo}"
    );
}
