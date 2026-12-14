//! How the GeoParquet writer gets the geometry of a file.
//!
//! The writer follows DuckDB: it writes the GeoArrow columns of the result as
//! they are. Only a result without a geometry column gets a point column, from
//! the columns that the options name or from whole-name detection.

use arrow::datatypes::{Field, Schema};
use datafusion::common::exec_datafusion_err;
use datafusion::error::Result;

use super::GeoParquetOptions;

/// The field metadata key that holds the Arrow extension name.
const EXTENSION_NAME_KEY: &str = "ARROW:extension:name";

/// The name of the generated point column without the `geometry_column` option.
pub const DEFAULT_GEOMETRY_COLUMN: &str = "geometry";

/// The longitude names that the detection knows, in lowercase.
const LONGITUDE_NAMES: [&str; 5] = ["lon", "long", "lng", "longitude", "x"];

/// The latitude names that the detection knows, in lowercase.
const LATITUDE_NAMES: [&str; 3] = ["lat", "latitude", "y"];

/// The source of the geometry of a GeoParquet file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteGeometry {
    /// Write the GeoArrow columns of the input as they are.
    Columns {
        /// The primary geometry column.
        primary: String,
    },
    /// Add a point column from a longitude and a latitude column.
    Point {
        longitude: String,
        latitude: String,
        /// The name of the point column, which is also the primary column.
        name: String,
    },
}

impl WriteGeometry {
    /// The primary geometry column of the file.
    pub fn primary_column(&self) -> &str {
        match self {
            WriteGeometry::Columns { primary } => primary,
            WriteGeometry::Point { name, .. } => name,
        }
    }

    /// Decide the geometry of a file with the rows of `schema`.
    pub fn plan(schema: &Schema, options: &GeoParquetOptions) -> Result<Self> {
        let geometry_columns: Vec<&String> = schema
            .fields()
            .iter()
            .filter(|field| is_geoarrow_field(field))
            .map(|field| field.name())
            .collect();
        let coordinates_named =
            options.longitude_column.is_some() || options.latitude_column.is_some();

        if !geometry_columns.is_empty() && !coordinates_named {
            let primary = match &options.geometry_column {
                Some(name) if geometry_columns.contains(&name) => name.clone(),
                Some(name) => {
                    return Err(exec_datafusion_err!(
                        "The option 'geometry_column' names '{name}', but the result has no \
                         geometry column with that name. The geometry columns are: {}.",
                        join(&geometry_columns)
                    ));
                }
                None => geometry_columns
                    .iter()
                    .find(|name| name.as_str() == DEFAULT_GEOMETRY_COLUMN)
                    .unwrap_or(&geometry_columns[0])
                    .to_string(),
            };
            return Ok(WriteGeometry::Columns { primary });
        }

        let longitude = coordinate_column(
            schema,
            options.longitude_column.as_ref(),
            "longitude_column",
            "longitude",
            &LONGITUDE_NAMES,
        )?;
        let latitude = coordinate_column(
            schema,
            options.latitude_column.as_ref(),
            "latitude_column",
            "latitude",
            &LATITUDE_NAMES,
        )?;
        let name = options
            .geometry_column
            .clone()
            .unwrap_or_else(|| DEFAULT_GEOMETRY_COLUMN.to_string());
        if schema.field_with_name(&name).is_ok() {
            return Err(exec_datafusion_err!(
                "The result already has a column '{name}', so the GeoParquet writer cannot add \
                 its point column with that name. Set the option 'geometry_column' to another name."
            ));
        }
        Ok(WriteGeometry::Point {
            longitude,
            latitude,
            name,
        })
    }
}

/// True for a column with a GeoArrow extension type.
pub fn is_geoarrow_field(field: &Field) -> bool {
    field
        .metadata()
        .get(EXTENSION_NAME_KEY)
        .is_some_and(|name| name.starts_with("geoarrow."))
}

/// The column of one axis: the named column, else the one column with a known name.
fn coordinate_column(
    schema: &Schema,
    named: Option<&String>,
    option: &str,
    axis: &str,
    names: &[&str],
) -> Result<String> {
    if let Some(name) = named {
        return match schema.field_with_name(name) {
            Ok(_) => Ok(name.clone()),
            Err(_) => Err(exec_datafusion_err!(
                "The option '{option}' names '{name}', but the result has no column with that name."
            )),
        };
    }

    let found: Vec<&String> = schema
        .fields()
        .iter()
        .map(|field| field.name())
        .filter(|name| names.contains(&name.to_lowercase().as_str()))
        .collect();
    match found.as_slice() {
        [one] => Ok((*one).clone()),
        [] => Err(exec_datafusion_err!(
            "The GeoParquet writer found no geometry column and no {axis} column. A {axis} \
             column has one of these names, in any case: {}. Set the options 'longitude_column' \
             and 'latitude_column', or add a point column with ST_Point(longitude, latitude).",
            names.join(", ")
        )),
        _ => Err(exec_datafusion_err!(
            "The GeoParquet writer found more than one {axis} column: {}. Set the options \
             'longitude_column' and 'latitude_column', or add a point column with \
             ST_Point(longitude, latitude).",
            join(&found)
        )),
    }
}

fn join(names: &[&String]) -> String {
    names
        .iter()
        .map(|name| name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}
