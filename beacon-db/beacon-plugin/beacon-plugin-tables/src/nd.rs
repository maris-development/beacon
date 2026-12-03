//! Nd plugin tables: tables whose columns are `beacon.nd` structs.

use beacon_datafusion_ext::nd::encoding::{is_nd_encoded, logical_schema};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::plan_err;
use datafusion::error::Result;

/// What the scan of a plugin table returns.
#[derive(Debug, Clone)]
pub(crate) enum TableKind {
    /// Normal Arrow columns.
    Flat,
    /// `beacon.nd` columns. `logical` has their element types.
    Nd { logical: SchemaRef },
}

/// Reads the kind of table `table` from the schema of the plugin.
///
/// A table is nd when each column is a `beacon.nd` field. A schema with `beacon.nd`
/// columns and other columns is an error.
pub(crate) fn detect_kind(table: &str, schema: &Schema) -> Result<TableKind> {
    let flat = schema.fields().iter().find(|field| !is_nd_encoded(field));
    let nd = schema.fields().iter().any(|field| is_nd_encoded(field));
    match (nd, flat) {
        (true, None) => Ok(TableKind::Nd {
            logical: logical_schema(schema)?,
        }),
        (true, Some(field)) => plan_err!(
            "table '{table}': column '{}' is not a `beacon.nd` column, and other columns are. \
             Make each column a `beacon.nd` column, or none.",
            field.name()
        ),
        (false, _) => Ok(TableKind::Flat),
    }
}
