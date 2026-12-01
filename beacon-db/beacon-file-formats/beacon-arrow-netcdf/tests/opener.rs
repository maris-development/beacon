//! Tests of the NetCDF opener.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Float64Array, Int32Array};
use arrow::datatypes::DataType;
use beacon_nd_dataset::{validate, ChunkGrid, Error, NdDataset, Region};
use beacon_nd_scan::NdFileOpener;
use oxcdf::AttributeValue;

use beacon_arrow_netcdf::nd::NetcdfOpener;
use beacon_arrow_netcdf::oxcdf_reader::open_file;

mod common;
use common::{
    local_object, open_test_file, write_cf_netcdf, write_regular_netcdf, TestVariable,
    GRIDDED_FILE, WOD_FILE,
};

async fn open(path: &Path) -> beacon_nd_dataset::Result<Arc<dyn NdDataset>> {
    let (store, object) = local_object(path).await;
    NetcdfOpener.open(store, &object).await
}

fn names(dataset: &dyn NdDataset) -> Vec<String> {
    dataset
        .variable_names()
        .iter()
        .map(|name| name.to_string())
        .collect()
}

/// The names that are not attribute columns.
fn file_variables(dataset: &dyn NdDataset) -> Vec<String> {
    names(dataset)
        .into_iter()
        .filter(|name| !name.contains('.'))
        .collect()
}

#[tokio::test]
async fn the_format_name_is_netcdf() {
    assert_eq!(NetcdfOpener.format_name(), "netcdf");
}

#[tokio::test]
async fn the_gridded_file_passes_validate() {
    let dataset = open_test_file(GRIDDED_FILE).await;
    validate(dataset.as_ref()).unwrap();
    assert!(dataset.name().ends_with(GRIDDED_FILE), "{}", dataset.name());
}

#[tokio::test]
async fn a_ragged_file_has_one_row_dimension() {
    let dataset = open_test_file(WOD_FILE).await;
    validate(dataset.as_ref()).unwrap();
    let dimensions: Vec<(String, usize)> = dataset
        .dimensions()
        .iter()
        .map(|dimension| (dimension.name().to_string(), dimension.size()))
        .collect();
    assert_eq!(dimensions, [("row".to_string(), 418)]);
    let invented: Vec<&str> = dataset
        .invented_dimensions()
        .iter()
        .map(|name| name.as_ref())
        .collect();
    assert_eq!(invented, ["row"]);
}

#[tokio::test]
async fn the_row_size_variables_give_no_column() {
    let dataset = open_test_file(WOD_FILE).await;
    let variables = file_variables(dataset.as_ref());
    assert!(
        !variables.iter().any(|name| name.ends_with("_row_size")),
        "{variables:?}"
    );
    for name in ["z", "Temperature", "Salinity", "lat", "Platform"] {
        assert!(variables.iter().any(|v| v == name), "{name}: {variables:?}");
        let variable = dataset.variable(name).unwrap();
        assert_eq!(variable.dimensions().shape(), vec![418], "{name}");
    }
}

#[tokio::test]
async fn a_ragged_variable_reads_its_rows() {
    let dataset = open_test_file(WOD_FILE).await;
    // Rows 4..8 hold the last 2 levels of cast 0 (6 levels) and the first 2 of cast 1.
    let region = Region::new(vec![4], vec![4]);
    let cast = dataset.variable("wod_unique_cast").unwrap();
    let cast = cast.read(&region).await.unwrap();
    let expected = Int32Array::from(vec![10959615, 10959615, 10959616, 10959616]);
    assert_eq!(cast.values().as_ref(), &expected as &dyn Array);

    // The last cast has 2 levels of z and no Salinity.
    let last = Region::new(vec![416], vec![2]);
    let salinity = dataset.variable("Salinity").unwrap();
    assert_eq!(salinity.read(&last).await.unwrap().values().null_count(), 2);
    let z = dataset.variable("z").unwrap();
    assert_eq!(z.read(&last).await.unwrap().values().null_count(), 0);
}

#[tokio::test]
async fn row_sizes_on_two_dimensions_are_unsupported() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("two.nc");
    let sample =
        |dimension: &str| vec![("sample_dimension", AttributeValue::Str(dimension.into()))];
    write_cf_netcdf(
        &path,
        &[
            ("casts", Some(2)),
            ("other", Some(2)),
            ("a_obs", Some(3)),
            ("b_obs", Some(3)),
        ],
        vec![
            TestVariable {
                name: "a_row_size",
                dimensions: vec!["casts"],
                values: Arc::new(Int32Array::from(vec![1, 2])),
                attributes: sample("a_obs"),
            },
            TestVariable {
                name: "b_row_size",
                dimensions: vec!["other"],
                values: Arc::new(Int32Array::from(vec![2, 1])),
                attributes: sample("b_obs"),
            },
            TestVariable {
                name: "a",
                dimensions: vec!["a_obs"],
                values: Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
                attributes: vec![],
            },
        ],
    );
    let error = open(&path).await.unwrap_err();
    assert!(matches!(error, Error::Unsupported { .. }), "{error:?}");
    let text = error.to_string();
    assert!(text.contains("casts") && text.contains("other"), "{text}");
}

#[tokio::test]
async fn a_negative_row_size_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("negative.nc");
    write_cf_netcdf(
        &path,
        &[("casts", Some(2)), ("obs", Some(2))],
        vec![
            TestVariable {
                name: "obs_row_size",
                dimensions: vec!["casts"],
                values: Arc::new(Int32Array::from(vec![3, -1])),
                attributes: vec![("sample_dimension", AttributeValue::Str("obs".into()))],
            },
            TestVariable {
                name: "v",
                dimensions: vec!["obs"],
                values: Arc::new(Float64Array::from(vec![1.0, 2.0])),
                attributes: vec![],
            },
        ],
    );
    let error = open(&path).await.unwrap_err();
    assert!(error.to_string().contains("obs_row_size"), "{error}");
}

/// A ragged file with the row sizes `row_size` over 3 observations.
fn write_ragged(path: &Path, row_size: ArrayRef) {
    write_cf_netcdf(
        path,
        &[("casts", Some(2)), ("obs", Some(3))],
        vec![
            TestVariable {
                name: "obs_row_size",
                dimensions: vec!["casts"],
                values: row_size,
                attributes: vec![("sample_dimension", AttributeValue::Str("obs".into()))],
            },
            TestVariable {
                name: "v",
                dimensions: vec!["obs"],
                values: Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
                attributes: vec![],
            },
        ],
    );
}

#[tokio::test]
async fn row_sizes_that_do_not_sum_to_the_observations_are_an_error() {
    let dir = tempfile::tempdir().unwrap();
    for (name, sizes) in [("short.nc", vec![1, 1]), ("long.nc", vec![2, 2])] {
        let path = dir.path().join(name);
        write_ragged(&path, Arc::new(Int32Array::from(sizes)));
        let error = open(&path).await.unwrap_err();
        assert!(matches!(error, Error::Invalid { .. }), "{name}: {error:?}");
        assert!(
            error.to_string().contains("obs_row_size"),
            "{name}: {error}"
        );
    }
}

#[tokio::test]
async fn a_float_row_size_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("float.nc");
    write_ragged(&path, Arc::new(Float64Array::from(vec![1.5, 1.5])));
    let error = open(&path).await.unwrap_err();
    assert!(matches!(error, Error::Invalid { .. }), "{error:?}");
    assert!(error.to_string().contains("obs_row_size"), "{error}");
}

#[tokio::test]
async fn the_variables_are_sorted_by_name() {
    let dataset = open_test_file(GRIDDED_FILE).await;
    let variables = file_variables(dataset.as_ref());
    let mut sorted = variables.clone();
    sorted.sort();
    assert_eq!(variables, sorted);
    assert!(variables.len() > 1);
}

#[tokio::test]
async fn the_attribute_columns_are_present() {
    let dataset = open_test_file(GRIDDED_FILE).await;
    let names = names(dataset.as_ref());
    // Global attributes take a leading dot, variable attributes the variable name.
    for key in [
        ".Conventions",
        ".title",
        "analysed_sst._FillValue",
        "analysed_sst.scale_factor",
        "analysed_sst.units",
        "lat.valid_min",
        "mask.flag_meanings",
        "time.calendar",
    ] {
        assert!(
            names.iter().any(|name| name == key),
            "{key} is not a variable"
        );
    }
}

#[tokio::test]
async fn a_plain_file_keeps_its_types_and_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = write_regular_netcdf(dir.path(), "plain.nc", 5);
    let dataset = open(&path).await.unwrap();

    assert_eq!(file_variables(dataset.as_ref()), ["V0"]);
    let variable = dataset.variable("V0").unwrap();
    assert_eq!(variable.data_type(), &DataType::Float64);
    let read = variable
        .read(&Region::full(variable.dimensions()))
        .await
        .unwrap();
    let expected = Float64Array::from(vec![0.0, 1.0, 2.0, 3.0, 4.0]);
    assert_eq!(read.values().as_ref(), &expected as &dyn Array);
}

#[tokio::test]
async fn an_unlimited_dimension_takes_the_longest_variable() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unlimited.nc");
    write_cf_netcdf(
        &path,
        &[("t", None)],
        vec![
            TestVariable {
                name: "a",
                dimensions: vec!["t"],
                values: Arc::new(Float64Array::from(vec![1.0, 2.0])),
                attributes: vec![],
            },
            TestVariable {
                name: "b",
                dimensions: vec!["t"],
                values: Arc::new(Float64Array::from(vec![4.0, 5.0, 6.0])),
                attributes: vec![],
            },
        ],
    );
    let dataset = open(&path).await.unwrap();
    validate(dataset.as_ref()).unwrap();
    assert_eq!(dataset.dimensions().shape(), vec![3]);
    for name in ["a", "b"] {
        let variable = dataset.variable(name).unwrap();
        assert_eq!(variable.dimensions().shape(), vec![3], "{name}");
    }
}

#[tokio::test]
async fn an_empty_unlimited_dimension_gives_no_row() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("empty.nc");
    write_cf_netcdf(
        &path,
        &[("t", None)],
        vec![TestVariable {
            name: "a",
            dimensions: vec!["t"],
            values: Arc::new(Float64Array::from(Vec::<f64>::new())),
            attributes: vec![],
        }],
    );
    let dataset = open(&path).await.unwrap();
    assert_eq!(dataset.dimensions().shape(), vec![0]);
    assert_eq!(ChunkGrid::try_new(dataset.as_ref(), 8192).unwrap().len(), 0);
}

#[tokio::test]
async fn a_variable_that_cannot_be_modeled_is_left_out() {
    // The oxcdf writer makes no type that the variable refuses, so a repeated dimension stands in.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("repeated.nc");
    write_cf_netcdf(
        &path,
        &[("x", Some(2))],
        vec![
            TestVariable {
                name: "a",
                dimensions: vec!["x"],
                values: Arc::new(Float64Array::from(vec![1.0, 2.0])),
                attributes: vec![],
            },
            TestVariable {
                name: "m",
                dimensions: vec!["x", "x"],
                values: Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0, 4.0])),
                attributes: vec![],
            },
        ],
    );
    let (store, object) = local_object(&path).await;
    let file = open_file(store, &object).await.unwrap();
    assert_eq!(file.variable("m").unwrap().dimensions, ["x", "x"]);

    let dataset = open(&path).await.unwrap();
    assert_eq!(file_variables(dataset.as_ref()), ["a"]);
}
