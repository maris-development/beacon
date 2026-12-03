//! Nd plugin tables: tables whose columns are `beacon.nd` structs.

use std::sync::Arc;

use beacon_datafusion_ext::nd::encoding::{is_nd_encoded, logical_schema};
use beacon_nd_execution::exec::{NdBroadcastExec, NdSourceExec};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::{exec_err, plan_err};
use datafusion::error::Result;
use datafusion::physical_plan::ExecutionPlan;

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

/// The names and types of the columns of `schema`, for an error text.
fn columns(schema: &Schema) -> String {
    let columns: Vec<String> = schema
        .fields()
        .iter()
        .map(|field| format!("{}: {}", field.name(), field.data_type()))
        .collect();
    columns.join(", ")
}

/// Fails when the plugin plan does not return the columns `want`, in that order.
pub(crate) fn check_plan_schema(table: &str, want: &Schema, got: &Schema) -> Result<()> {
    let equal = want.fields().len() == got.fields().len()
        && want.fields().iter().zip(got.fields()).all(|(want, got)| {
            want.name() == got.name() && want.data_type() == got.data_type()
        });
    if equal {
        return Ok(());
    }
    exec_err!(
        "table '{table}': the plugin scan returns the columns [{}], and Beacon asked for [{}]",
        columns(got),
        columns(want)
    )
}

/// Puts the nd nodes on `plan`, the plugin scan of the columns `projection` of `encoded`.
///
/// The output has the element types, broadcast to rows.
pub(crate) fn nd_plan(
    table: &str,
    encoded: &Schema,
    projection: Option<&Vec<usize>>,
    plan: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let want = match projection {
        Some(indices) => encoded.project(indices)?,
        None => encoded.clone(),
    };
    check_plan_schema(table, &want, &plan.schema())?;
    let source = Arc::new(NdSourceExec::try_new(plan)?);
    Ok(Arc::new(NdBroadcastExec::try_new(source)?))
}
