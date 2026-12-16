//! Output formats beyond CSV/NetCDF (which `query_output_file` covers): the
//! result-file path for Parquet and Arrow IPC, verified down to the file magic
//! so a mislabeled writer cannot pass.

use crate::common;

use beacon_arrow_netcdf::attributes::CombineAttrs;
use beacon_arrow_netcdf::oxcdf;
use beacon_core::query::output::{NetcdfOutputOptions, Output, OutputFormat};
use beacon_core::query::Query;
use beacon_core::query_result::QueryOutput;
use common::runtime;
use serde_json::json;

/// Runs `SELECT a FROM t` with the given output format and returns the bytes of
/// the produced file.
async fn output_bytes(tag: &str, output: serde_json::Value) -> Vec<u8> {
    let rt = runtime(tag).await;
    rt.sql("CREATE TABLE t (a BIGINT)").await;
    rt.sql("INSERT INTO t VALUES (1), (2), (3)").await;

    let mut query = Query::sql("SELECT a FROM t".to_string());
    query.output = Some(serde_json::from_value(output).expect("valid output spec"));

    let result = rt
        .runtime
        .run_query(query, rt.admin())
        .await
        .expect("query with an output format should run");

    match result.query_output {
        QueryOutput::File(file) => {
            std::fs::read(file.path()).expect("the output file should be readable")
        }
        QueryOutput::Stream(_) => panic!("an output format should yield a file, not a stream"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn parquet_output_is_a_real_parquet_file() {
    let bytes = output_bytes("output-parquet", json!({ "format": "parquet" })).await;
    assert!(
        bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"),
        "parquet files start and end with the PAR1 magic"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn arrow_output_is_a_real_ipc_file() {
    // "arrow" is the serde alias for the IPC variant — the name clients use.
    let bytes = output_bytes("output-arrow", json!({ "format": "arrow" })).await;
    assert!(
        bytes.starts_with(b"ARROW1"),
        "IPC files start with the ARROW1 magic"
    );
}

/// The ND NetCDF output writes each dimension column as a NetCDF dimension, not one flat `obs`.
#[tokio::test(flavor = "multi_thread")]
async fn nd_netcdf_output_writes_the_dimension_columns_as_dimensions() {
    let rt = runtime("output-nd-netcdf").await;
    rt.sql("CREATE TABLE grid (lat DOUBLE, lon DOUBLE, v DOUBLE)")
        .await;
    rt.sql(
        "INSERT INTO grid VALUES (1.0, 10.0, 0.1), (1.0, 20.0, 0.2), (1.0, 30.0, 0.3), \
         (2.0, 10.0, 0.4), (2.0, 20.0, 0.5), (2.0, 30.0, 0.6)",
    )
    .await;

    let mut query = Query::sql("SELECT lat, lon, v FROM grid".to_string());
    query.output = Some(
        serde_json::from_value(json!({
            "format": { "ndnetcdf": { "dimension_columns": ["lat", "lon"] } }
        }))
        .expect("valid nd netcdf output spec"),
    );

    let result = rt
        .runtime
        .run_query(query, rt.admin())
        .await
        .expect("an ND NetCDF query should run");
    let QueryOutput::File(file) = result.query_output else {
        panic!("an output format should yield a file, not a stream");
    };

    let nc = oxcdf::open(file.path()).expect("a readable NetCDF file");
    let mut dims: Vec<(String, u64)> = nc
        .dimensions()
        .iter()
        .map(|d| (d.name.clone(), d.len))
        .collect();
    dims.sort();
    assert_eq!(dims, vec![("lat".to_string(), 2), ("lon".to_string(), 3)]);

    let v = nc.variable("v").expect("the data column is a variable");
    assert_eq!(v.dimensions, vec!["lat", "lon"]);
}

/// Runs `sql` with `output` and returns the path of the NetCDF file it writes.
async fn netcdf_output(
    rt: &common::TestRuntime,
    sql: &str,
    output: serde_json::Value,
) -> beacon_core::query_result::QueryOutputFile {
    let mut query = Query::sql(sql.to_string());
    query.output = Some(serde_json::from_value(output).expect("valid output spec"));
    let result = rt
        .runtime
        .run_query(query, rt.admin())
        .await
        .expect("the NetCDF query should run");
    let QueryOutput::File(file) = result.query_output else {
        panic!("an output format should yield a file, not a stream");
    };
    file
}

/// Parquet written by pandas or pyarrow holds `LargeUtf8` strings, and a flag column is
/// `Boolean`. The flat NetCDF output writes both.
#[tokio::test(flavor = "multi_thread")]
async fn netcdf_output_writes_large_strings_and_booleans() {
    let rt = runtime("output-netcdf-large-utf8").await;
    let sql = "SELECT arrow_cast(name, 'LargeUtf8') AS name, flag \
               FROM (VALUES ('a', true), ('bb', false)) AS t(name, flag)";

    let file = netcdf_output(&rt, sql, json!({ "format": "netcdf" })).await;

    let nc = oxcdf::open(file.path()).expect("a readable NetCDF file");
    assert!(
        nc.variable("name").is_some(),
        "the string column is a variable"
    );
    let flag = nc
        .variable("flag")
        .expect("the boolean column is a variable");
    let values: Vec<u8> = flag.get_values(..).expect("flag values");
    assert_eq!(values, vec![1, 0]);
}

/// The string value of attribute `name` on `variable`, or on the file when `variable` is `None`.
fn str_attribute(file: &oxcdf::NetcdfFile, variable: Option<&str>, name: &str) -> Option<String> {
    let attribute = match variable {
        Some(variable) => file.variable(variable)?.attribute(name)?,
        None => file.attribute(name)?,
    };
    match &attribute.value {
        oxcdf::AttributeValue::Str(value) => Some(value.clone()),
        _ => None,
    }
}

const CONFLICT_SQL: &str =
    r#"SELECT * FROM (VALUES (1.0, 'degC'), (2.0, 'K')) AS t(temp, "temp.units")"#;

/// `identical` writes a column with one value as an attribute.
#[tokio::test(flavor = "multi_thread")]
async fn netcdf_identical_writes_a_unique_column_as_an_attribute() {
    let rt = runtime("output-netcdf-combine-identical").await;
    let sql = r#"SELECT temp, 'degC' AS "temp.units", 'Argo' AS ".title"
                 FROM (VALUES (1.0), (2.0)) AS t(temp)"#;
    let file = netcdf_output(
        &rt,
        sql,
        json!({ "format": { "netcdf": { "combine_attrs": "identical" } } }),
    )
    .await;

    let nc = oxcdf::open(file.path()).expect("a readable NetCDF file");
    assert_eq!(
        str_attribute(&nc, Some("temp"), "units").as_deref(),
        Some("degC")
    );
    assert_eq!(str_attribute(&nc, None, "title").as_deref(), Some("Argo"));
    assert!(nc.variable("temp.units").is_none());
}

/// `identical` keeps a column with two values as a variable on `obs`.
#[tokio::test(flavor = "multi_thread")]
async fn netcdf_identical_keeps_a_conflict_as_a_variable() {
    let rt = runtime("output-netcdf-combine-conflict").await;
    let file = netcdf_output(
        &rt,
        CONFLICT_SQL,
        json!({ "format": { "netcdf": { "combine_attrs": "identical" } } }),
    )
    .await;

    let nc = oxcdf::open(file.path()).expect("a readable NetCDF file");
    assert_eq!(str_attribute(&nc, Some("temp"), "units"), None);
    assert_eq!(
        nc.variable("temp.units")
            .expect("the conflict is a variable")
            .len(),
        2
    );
}

/// `drop_conflicts` drops a column with two values.
#[tokio::test(flavor = "multi_thread")]
async fn netcdf_drop_conflicts_drops_a_conflict() {
    let rt = runtime("output-netcdf-combine-drop").await;
    let file = netcdf_output(
        &rt,
        CONFLICT_SQL,
        json!({ "format": { "netcdf": { "combine_attrs": "drop_conflicts" } } }),
    )
    .await;

    let nc = oxcdf::open(file.path()).expect("a readable NetCDF file");
    assert_eq!(str_attribute(&nc, Some("temp"), "units"), None);
    assert!(nc.variable("temp.units").is_none());
}

/// `first` writes one of the values as the attribute.
#[tokio::test(flavor = "multi_thread")]
async fn netcdf_first_keeps_one_value() {
    let rt = runtime("output-netcdf-combine-first").await;
    let file = netcdf_output(
        &rt,
        CONFLICT_SQL,
        json!({ "format": { "netcdf": { "combine_attrs": "first" } } }),
    )
    .await;

    let nc = oxcdf::open(file.path()).expect("a readable NetCDF file");
    let units = str_attribute(&nc, Some("temp"), "units").expect("an attribute");
    assert!(units == "degC" || units == "K", "{units}");
    assert!(nc.variable("temp.units").is_none());
}

/// Without `combine_attrs`, an attribute column stays a variable.
#[tokio::test(flavor = "multi_thread")]
async fn netcdf_without_combine_attrs_keeps_the_column() {
    let rt = runtime("output-netcdf-combine-off").await;
    let sql = r#"SELECT temp, 'degC' AS "temp.units" FROM (VALUES (1.0), (2.0)) AS t(temp)"#;
    let file = netcdf_output(&rt, sql, json!({ "format": "netcdf" })).await;

    let nc = oxcdf::open(file.path()).expect("a readable NetCDF file");
    assert!(nc.variable("temp.units").is_some());
}

/// The documented SQL form: `COPY ... STORED AS NC OPTIONS ('combine_attrs' ...)`.
#[tokio::test(flavor = "multi_thread")]
async fn copy_to_nc_with_combine_attrs_writes_an_attribute() {
    let rt = runtime("copy-nc-combine").await;

    rt.sql(
        "COPY (SELECT temp, 'degC' AS \"temp.units\" FROM (VALUES (1.0), (2.0)) AS t(temp)) \
         TO 'tmp:///combine.nc' STORED AS NC OPTIONS ('combine_attrs' 'identical')",
    )
    .await;

    let path = rt.tmp_dir().join("combine.nc");
    let nc = oxcdf::open(&path).expect("a readable NetCDF file");
    assert_eq!(
        str_attribute(&nc, Some("temp"), "units").as_deref(),
        Some("degC")
    );
    assert!(nc.variable("temp.units").is_none());
}

/// 100 000 rows of a repeated pattern, so that deflate has something to compress.
const SERIES_SQL: &str =
    "SELECT CAST(value % 100 AS DOUBLE) / 4.0 AS v FROM generate_series(1, 100000)";

/// `compression` and `chunk_rows` make a smaller file with the same values.
#[tokio::test(flavor = "multi_thread")]
async fn netcdf_compression_makes_a_smaller_file() {
    let rt = runtime("output-netcdf-compression").await;
    let plain = netcdf_output(&rt, SERIES_SQL, json!({ "format": "netcdf" })).await;
    let packed = netcdf_output(
        &rt,
        SERIES_SQL,
        json!({ "format": { "netcdf": {
            "compression": { "level": 4, "shuffle": true },
            "chunk_rows": 10000
        } } }),
    )
    .await;

    let size = |path: &std::path::Path| std::fs::metadata(path).unwrap().len();
    assert!(
        size(packed.path()) * 4 < size(plain.path()),
        "compressed {} bytes, plain {} bytes",
        size(packed.path()),
        size(plain.path())
    );
    let plain = oxcdf::open(plain.path()).expect("a readable NetCDF file");
    let packed = oxcdf::open(packed.path()).expect("a readable NetCDF file");
    // The scan is parallel, so the row order can differ between the two queries.
    let values = |file: &oxcdf::NetcdfFile| -> Vec<f64> {
        let mut values: Vec<f64> = file.variable("v").unwrap().get_values(..).unwrap();
        values.sort_by(f64::total_cmp);
        values
    };
    assert_eq!(values(&packed), values(&plain));
    assert_eq!(
        packed.variable("v").unwrap().chunking().unwrap(),
        Some(vec![10000])
    );
}

/// The SQL form: `COPY ... STORED AS NC OPTIONS ('compression.level' ...)`.
#[tokio::test(flavor = "multi_thread")]
async fn copy_to_nc_with_compression_sets_the_chunks() {
    let rt = runtime("copy-nc-compression").await;

    rt.sql(&format!(
        "COPY ({SERIES_SQL}) TO 'tmp:///compressed.nc' STORED AS NC \
         OPTIONS ('compression.level' '4', 'compression.shuffle' 'false', 'chunk_rows' '5000')"
    ))
    .await;

    let path = rt.tmp_dir().join("compressed.nc");
    let nc = oxcdf::open(&path).expect("a readable NetCDF file");
    let v = nc.variable("v").expect("the column is a variable");
    assert_eq!(v.chunking().unwrap(), Some(vec![5000]));
    assert_eq!(v.len(), 100_000);
}

fn format_of(value: serde_json::Value) -> Result<OutputFormat, serde_json::Error> {
    serde_json::from_value(value)
}

/// `netcdf` is a plain name with default options, or an object with options.
#[test]
fn netcdf_is_a_name_or_an_object() {
    for name in ["netcdf", "hdf5", "h5"] {
        let format = format_of(json!(name)).expect("a valid format name");
        assert!(
            matches!(
                format,
                OutputFormat::NetCDF(NetcdfOutputOptions {
                    combine_attrs: None,
                    ..
                })
            ),
            "{name}"
        );
    }
    let format = format_of(json!({ "netcdf": {} })).expect("an empty options object");
    assert!(matches!(
        format,
        OutputFormat::NetCDF(NetcdfOutputOptions {
            combine_attrs: None,
            ..
        })
    ));
    let format = format_of(json!({ "h5": { "combine_attrs": "first" } })).expect("an alias key");
    assert!(matches!(
        format,
        OutputFormat::NetCDF(NetcdfOutputOptions {
            combine_attrs: Some(CombineAttrs::First),
            ..
        })
    ));
}

/// An invalid format gives an error that names the problem.
#[test]
fn format_errors_name_the_problem() {
    let error = format_of(json!("parqet")).unwrap_err().to_string();
    assert!(error.contains("unknown variant `parqet`"), "{error}");
    let error = format_of(json!({ "netcdf": { "combine_attr": "first" } }))
        .unwrap_err()
        .to_string();
    assert!(error.contains("unknown field `combine_attr`"), "{error}");
    let error = format_of(json!({ "netcdf": { "combine_attrs": "union" } }))
        .unwrap_err()
        .to_string();
    assert!(error.contains("unknown variant `union`"), "{error}");
    let error = format_of(json!({ "netcdf": { "compression": { "level": 12 } } }))
        .unwrap_err()
        .to_string();
    assert!(error.contains("expected 0 to 9"), "{error}");
    let error = format_of(json!(5)).unwrap_err().to_string();
    assert!(error.contains("output format"), "{error}");
}

/// The OpenAPI component schemas that `Output` registers, by name.
fn output_components() -> std::collections::HashMap<String, serde_json::Value> {
    let mut schemas = Vec::new();
    <Output as utoipa::ToSchema>::schemas(&mut schemas);
    schemas.push((
        <Output as utoipa::ToSchema>::name().into_owned(),
        <Output as utoipa::PartialSchema>::schema(),
    ));
    schemas
        .into_iter()
        .map(|(name, schema)| (name, serde_json::to_value(schema).expect("a JSON schema")))
        .collect()
}

/// The OpenAPI schema of `output.format` has the plain NetCDF names and the object form.
#[test]
fn output_format_schema_has_the_plain_netcdf_names() {
    let components = output_components();
    let output = &components["Output"];
    assert_eq!(
        output
            .pointer("/properties/format/$ref")
            .and_then(|r| r.as_str()),
        Some("#/components/schemas/OutputFormat"),
        "{output}"
    );

    let format = components
        .get("OutputFormat")
        .expect("an OutputFormat component");
    let items = format
        .pointer("/oneOf")
        .and_then(|items| items.as_array())
        .unwrap_or_else(|| panic!("OutputFormat is a oneOf: {format}"));
    let names: Vec<&str> = items
        .iter()
        .filter(|item| item["type"] == "string")
        .flat_map(|item| item["enum"].as_array().into_iter().flatten())
        .filter_map(|name| name.as_str())
        .collect();
    for name in ["netcdf", "hdf5", "h5"] {
        assert!(names.contains(&name), "`{name}` is missing: {format}");
    }
    assert!(
        components.contains_key("NetcdfOutputOptions"),
        "the object form needs NetcdfOutputOptions: {:?}",
        components.keys().collect::<Vec<_>>()
    );
}

/// NetCDF with default options serializes as the plain name, so stored query JSON stays the same.
#[test]
fn netcdf_with_default_options_serializes_as_the_name() {
    let to_json = |value: serde_json::Value| {
        serde_json::to_value(format_of(value).expect("a valid format")).expect("serializable")
    };
    assert_eq!(to_json(json!("netcdf")), json!("netcdf"));
    assert_eq!(to_json(json!({ "netcdf": {} })), json!("netcdf"));
    assert_eq!(
        to_json(json!({ "netcdf": { "combine_attrs": "identical" } })),
        json!({ "netcdf": { "combine_attrs": "identical" } })
    );
    assert_eq!(to_json(json!("csv")), json!("csv"));
    assert_eq!(
        to_json(json!({ "ndnetcdf": { "dimension_columns": ["lat"] } })),
        json!({ "ndnetcdf": { "dimension_columns": ["lat"] } })
    );
}

/// The GeoParquet output takes its point from the columns the request names, also when the
/// names are not ones the column detection knows.
#[tokio::test(flavor = "multi_thread")]
async fn geoparquet_output_uses_the_named_coordinate_columns() {
    let rt = runtime("output-geoparquet-named").await;
    rt.sql("CREATE TABLE stations (x_coord DOUBLE, y_coord DOUBLE)")
        .await;
    rt.sql("INSERT INTO stations VALUES (4.5, 52.0)").await;

    let mut query = Query::sql("SELECT x_coord, y_coord FROM stations".to_string());
    query.output = Some(
        serde_json::from_value(json!({
            "format": {
                "geoparquet": { "longitude_column": "x_coord", "latitude_column": "y_coord" }
            }
        }))
        .expect("valid geoparquet output spec"),
    );

    let result = rt
        .runtime
        .run_query(query, rt.admin())
        .await
        .expect("the named coordinate columns should build the geometry");
    assert!(matches!(result.query_output, QueryOutput::File(_)));
}

/// Runs `sql` with a GeoParquet output and returns the bytes of the file.
async fn geoparquet_bytes(tag: &str, sql: &str, format: serde_json::Value) -> Vec<u8> {
    let rt = runtime(tag).await;
    rt.sql("CREATE TABLE stations (x_coord DOUBLE, y_coord DOUBLE)")
        .await;
    rt.sql("INSERT INTO stations VALUES (4.5, 52.0)").await;

    let mut query = Query::sql(sql.to_string());
    query.output = Some(
        serde_json::from_value(json!({ "format": { "geoparquet": format } }))
            .expect("valid geoparquet output spec"),
    );
    let result = rt
        .runtime
        .run_query(query, rt.admin())
        .await
        .expect("the GeoParquet output should run");
    match result.query_output {
        QueryOutput::File(file) => std::fs::read(file.path()).expect("a readable file"),
        QueryOutput::Stream(_) => panic!("an output format should yield a file, not a stream"),
    }
}

/// True when the file footer holds `text`. The `geo` key is plain JSON in the footer.
fn footer_contains(bytes: &[u8], text: &str) -> bool {
    bytes
        .windows(text.len())
        .any(|window| window == text.as_bytes())
}

/// The GeoParquet output writes a geometry column of the result and adds no point column.
#[tokio::test(flavor = "multi_thread")]
async fn geoparquet_output_writes_a_geometry_column_as_it_is() {
    let bytes = geoparquet_bytes(
        "output-geoparquet-column",
        "SELECT ST_Point(x_coord, y_coord) AS shape FROM stations",
        json!({}),
    )
    .await;
    assert!(footer_contains(&bytes, "\"primary_column\":\"shape\""));
    assert!(!footer_contains(&bytes, "\"geometry\""));
}

/// The `geometry_column` key names the point column of the output.
#[tokio::test(flavor = "multi_thread")]
async fn geoparquet_output_reads_the_geometry_column_key() {
    let bytes = geoparquet_bytes(
        "output-geoparquet-geometry-key",
        "SELECT x_coord, y_coord FROM stations",
        json!({
            "longitude_column": "x_coord",
            "latitude_column": "y_coord",
            "geometry_column": "geom"
        }),
    )
    .await;
    assert!(footer_contains(&bytes, "\"primary_column\":\"geom\""));
}

/// The `geometry_encoding` key `wkb` writes the point column as WKB.
#[tokio::test(flavor = "multi_thread")]
async fn geoparquet_output_reads_the_geometry_encoding_key() {
    let bytes = geoparquet_bytes(
        "output-geoparquet-wkb",
        "SELECT x_coord, y_coord FROM stations",
        json!({
            "longitude_column": "x_coord",
            "latitude_column": "y_coord",
            "geometry_encoding": "wkb"
        }),
    )
    .await;
    assert!(footer_contains(&bytes, "\"encoding\":\"WKB\""));
}

/// An unknown encoding is refused when the request is read.
#[test]
fn geoparquet_output_refuses_an_unknown_encoding() {
    let parsed: Result<Output, _> = serde_json::from_value(json!({
        "format": { "geoparquet": { "geometry_encoding": "wkt" } }
    }));
    assert!(parsed.is_err());
}

/// Regression guard for the GeoParquet COPY sink.
///
/// The sink appends a `geometry` column, so its output schema is one wider than its input.
/// It used to advertise that wider schema from `DataSink::schema()`, which tripped DataFusion's
/// `execute_input_stream` assertion (`sink_schema.len() == input.schema().len()`) and panicked
/// on every COPY. This runs the full `run_query` → COPY → `DataSinkExec::execute` path — the one
/// that panicked — and asserts a real Parquet file comes out. The geoparquet crate's own sink
/// test drives `write_all` directly and never hits `DataSinkExec`, so this is the guard that
/// covers the actual failure.
#[tokio::test(flavor = "multi_thread")]
async fn geoparquet_output_does_not_panic_and_is_a_real_parquet_file() {
    let rt = runtime("output-geoparquet").await;
    rt.sql("CREATE TABLE points (lon DOUBLE, lat DOUBLE, name VARCHAR)")
        .await;
    rt.sql("INSERT INTO points VALUES (4.5, 52.0, 'a'), (5.5, 53.0, 'b')")
        .await;

    let mut query = Query::sql("SELECT lon, lat, name FROM points".to_string());
    query.output = Some(
        serde_json::from_value(json!({
            "format": { "geoparquet": { "longitude_column": "lon", "latitude_column": "lat" } }
        }))
        .expect("valid geoparquet output spec"),
    );

    let result = rt
        .runtime
        .run_query(query, rt.admin())
        .await
        .expect("a GeoParquet COPY must not panic or error");

    let bytes = match result.query_output {
        QueryOutput::File(file) => {
            std::fs::read(file.path()).expect("the output file should be readable")
        }
        QueryOutput::Stream(_) => panic!("an output format should yield a file, not a stream"),
    };
    assert!(
        bytes.starts_with(b"PAR1") && bytes.ends_with(b"PAR1"),
        "GeoParquet is Parquet underneath — the PAR1 magic must be present"
    );
}

/// Unpacks a zip archive into `dir` and returns the sorted entry names.
fn unzip(archive: &std::path::Path, dir: &std::path::Path) -> Vec<String> {
    let file = std::fs::File::open(archive).expect("the output file should be readable");
    let mut archive = zip::ZipArchive::new(file).expect("zarr output should be a zip archive");
    let mut names: Vec<String> = archive.file_names().map(str::to_string).collect();
    names.sort();
    archive.extract(dir).expect("the archive should unpack");
    names
}

/// The zarr output is a zipped flat store: one 1-D array per column over `obs`.
/// Unpacked, it reads back through `read_zarr` with the same rows and nulls.
#[tokio::test(flavor = "multi_thread")]
async fn zarr_output_is_a_zipped_flat_store_that_reads_back() {
    let rt = runtime("output-zarr").await;
    rt.sql("CREATE TABLE obs (id BIGINT, temp DOUBLE, site VARCHAR)")
        .await;
    rt.sql("INSERT INTO obs VALUES (1, 10.5, 'a'), (2, NULL, 'b'), (3, 12.5, NULL)")
        .await;

    let mut query = Query::sql("SELECT id, temp, site FROM obs".to_string());
    query.output = Some(serde_json::from_value(json!({ "format": "zarr" })).unwrap());
    let result = rt
        .runtime
        .run_query(query, rt.admin())
        .await
        .expect("a zarr output query should run");
    let QueryOutput::File(file) = result.query_output else {
        panic!("an output format should yield a file, not a stream");
    };
    assert!(
        file.path().to_string_lossy().ends_with(".zarr.zip"),
        "{:?}",
        file.path()
    );

    let store = rt.datasets_dir().join("back.zarr");
    let names = unzip(file.path(), &store);
    for expected in [
        "zarr.json",
        "id/zarr.json",
        "temp/zarr.json",
        "site/zarr.json",
    ] {
        assert!(
            names.iter().any(|n| n == expected),
            "missing {expected} in {names:?}"
        );
    }
    let meta: serde_json::Value =
        serde_json::from_slice(&std::fs::read(store.join("temp/zarr.json")).unwrap()).unwrap();
    assert_eq!(meta["shape"], json!([3]));
    assert_eq!(meta["dimension_names"], json!(["obs"]));

    // The scratch store directory is gone; only the zip itself remains.
    let leftovers: Vec<_> = std::fs::read_dir(rt.tmp_dir())
        .unwrap()
        .flatten()
        .filter(|entry| entry.path().is_dir())
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("beacon_out_")
        })
        .map(|entry| entry.file_name())
        .collect();
    assert!(
        leftovers.is_empty(),
        "scratch directories left: {leftovers:?}"
    );

    let rows = rt
        .sql("SELECT id, temp, site FROM read_zarr(['back.zarr/']) ORDER BY id")
        .await;
    assert_eq!(common::total_rows(&rows), 3);
    let batch = arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    let temp = arrow::compute::cast(batch.column(1), &arrow::datatypes::DataType::Float64).unwrap();
    let temp = temp
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .unwrap();
    assert_eq!(
        temp.iter().collect::<Vec<_>>(),
        vec![Some(10.5), None, Some(12.5)]
    );
    let site = arrow::compute::cast(batch.column(2), &arrow::datatypes::DataType::Utf8).unwrap();
    let site = site
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap();
    assert_eq!(
        site.iter().collect::<Vec<_>>(),
        vec![Some("a"), Some("b"), None]
    );
}

/// `COPY TO ... STORED AS ZARR` writes a plain directory store, not a zip.
#[tokio::test(flavor = "multi_thread")]
async fn copy_to_zarr_writes_a_directory_store() {
    let rt = runtime("copy-zarr").await;
    rt.sql("CREATE TABLE t (a BIGINT)").await;
    rt.sql("INSERT INTO t VALUES (1), (2)").await;

    rt.sql("COPY (SELECT a FROM t) TO 'tmp:///copy.zarr' STORED AS ZARR")
        .await;

    let store = rt.tmp_dir().join("copy.zarr");
    assert!(store.is_dir(), "expected a directory store at {store:?}");
    assert!(store.join("zarr.json").is_file(), "root group metadata");
    assert!(store.join("a/zarr.json").is_file(), "array metadata");

    // A second COPY must not overwrite the store.
    let err = rt
        .try_sql("COPY (SELECT a FROM t) TO 'tmp:///copy.zarr' STORED AS ZARR")
        .await
        .expect_err("an existing store should not be replaced");
    assert!(err.to_string().contains("already exists"), "{err}");
}

/// Copies the directory tree `from` to `to`.
fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap().flatten() {
        let target = to.join(entry.file_name());
        if entry.path().is_dir() {
            copy_dir(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// A store that `COPY TO` wrote reads back with the same values and nulls,
/// and its time column stays a nanosecond timestamp.
#[tokio::test(flavor = "multi_thread")]
async fn a_beacon_written_store_reads_back_its_nulls() {
    use arrow::array::{Int64Array, TimestampNanosecondArray, UInt64Array};
    use arrow::datatypes::{DataType, TimeUnit};

    let rt = runtime("zarr-nulls").await;
    rt.sql("CREATE TABLE t (i BIGINT, u BIGINT UNSIGNED, ts TIMESTAMP)")
        .await;
    rt.sql(
        "INSERT INTO t VALUES \
         (1, NULL, '2020-01-01T00:00:00.000000001'), \
         (2, 7, NULL), \
         (NULL, 9, '2020-01-01T00:00:00.000000003')",
    )
    .await;
    rt.sql("COPY (SELECT i, u, ts FROM t) TO 'tmp:///nulls.zarr' STORED AS ZARR")
        .await;
    copy_dir(
        &rt.tmp_dir().join("nulls.zarr"),
        &rt.datasets_dir().join("nulls.zarr"),
    );

    let rows = rt
        .sql("SELECT i, u, ts FROM read_zarr(['nulls.zarr/']) ORDER BY i NULLS LAST")
        .await;
    let batch = arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    assert_eq!(
        batch.schema().field(2).data_type(),
        &DataType::Timestamp(TimeUnit::Nanosecond, None)
    );
    let i = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(i.iter().collect::<Vec<_>>(), [Some(1), Some(2), None]);
    let u = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(u.iter().collect::<Vec<_>>(), [None, Some(7), Some(9)]);
    let ts = batch
        .column(2)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    const NEW_YEAR_2020: i64 = 1_577_836_800_000_000_000;
    assert_eq!(
        ts.iter().collect::<Vec<_>>(),
        [Some(NEW_YEAR_2020 + 1), None, Some(NEW_YEAR_2020 + 3)]
    );
}
