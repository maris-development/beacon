//! `table_statistics('<table>')`: the file statistics of one external table, as SQL.
//!
//! The function returns the statistics table of the table: one row for each
//! file, with the file version, the outcome of the analysis and one struct
//! column with `min`, `max` and `null_count` for each statistics column.
//!
//! ```sql
//! SELECT _path, _row_count, "TEMP".min, "TEMP".max FROM table_statistics('obs');
//! SELECT _path FROM table_statistics('obs') WHERE _failed;
//! ```

use std::sync::Arc;

use beacon_file_statistics::FileStatistics;
use datafusion::{
    catalog::{TableFunctionArgs, TableFunctionImpl, TableProvider},
    common::{plan_datafusion_err, plan_err, Result as DFResult},
    logical_expr::Expr,
};

use crate::metadata_names::{TableStatisticsTable, TABLE_STATISTICS_FUNCTION};

/// `table_statistics('<table>')`: the statistics table of an external table.
///
/// The table name is the name of the `CREATE EXTERNAL TABLE` statement.
#[derive(Debug, Default)]
pub(crate) struct TableStatisticsFunc;

impl TableFunctionImpl for TableStatisticsFunc {
    fn call_with_args(&self, args: TableFunctionArgs) -> DFResult<Arc<dyn TableProvider>> {
        let table = match args.exprs() {
            [Expr::Literal(value, _)] => value.try_as_str().flatten(),
            _ => None,
        };
        let Some(table) = table else {
            return plan_err!(
                "{TABLE_STATISTICS_FUNCTION} takes one table name: \
                 {TABLE_STATISTICS_FUNCTION}('obs')"
            );
        };
        let Some(engine) = args.session().config().get_extension::<FileStatistics>() else {
            return plan_err!(
                "file statistics are not enabled on this runtime; set BEACON_FILE_STATS_ENABLE=true"
            );
        };
        let provider = engine
            .statistics_table(table)
            .map_err(|error| plan_datafusion_err!("{error:#}"))?;
        Ok(Arc::new(TableStatisticsTable::new(provider)))
    }
}
