//! Helpers for `CREATE EXTERNAL TABLE` statements.

use datafusion::{
    common::{Result, plan_err},
    logical_expr::CreateExternalTable,
};

/// The one `LOCATION` of `cmd`.
///
/// DataFusion accepts a list of locations. A Beacon table definition stores one location, so a
/// list with more than one entry is an error.
pub fn single_location(cmd: &CreateExternalTable) -> Result<&str> {
    match cmd.locations.as_slice() {
        [location] => Ok(location),
        locations => plan_err!(
            "CREATE EXTERNAL TABLE {} accepts one LOCATION, not {}",
            cmd.name,
            locations.len()
        ),
    }
}
