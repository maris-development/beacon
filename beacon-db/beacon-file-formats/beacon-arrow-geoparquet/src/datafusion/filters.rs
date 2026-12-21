//! The filters a GeoParquet scan pushed down, and their form for one file.

use std::sync::Arc;

use arrow::array::{Array, AsArray};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::exec_err;
use datafusion::error::Result;
use datafusion::physical_expr::utils::{collect_columns, split_conjunction};
use datafusion::physical_expr::{PhysicalExpr, conjunction};
use datafusion::physical_expr_adapter::{PhysicalExprAdapter, PhysicalExprAdapterFactory};
use geoparquet::metadata::GeoParquetMetadata;

use crate::datafusion::pruning::reads_only_plain_columns;

/// The filters a scan pushed down, over the table schema.
#[derive(Debug, Clone)]
pub(crate) struct ScanFilters {
    /// Filters the scan reported as exact. The opener applies each one to
    /// every row, or fails the file.
    pub(crate) exact: Vec<Arc<dyn PhysicalExpr>>,
    /// Filters the plan applies again above the scan. They only prune.
    pub(crate) inexact: Vec<Arc<dyn PhysicalExpr>>,
    /// True when the opener filters rows while it decodes.
    pub(crate) row_filter: bool,
}

impl ScanFilters {
    pub(crate) fn new(row_filter: bool) -> Self {
        Self {
            exact: Vec::new(),
            inexact: Vec::new(),
            row_filter,
        }
    }
}

/// The plain column filters of a scan, rewritten onto one file.
pub(super) struct FileFilters {
    /// The conjuncts that read file columns, over the file's own Arrow schema.
    pub(super) predicate: Option<Arc<dyn PhysicalExpr>>,
    /// True when a conjunct is false or null for every row of the file, for
    /// example a filter on a column the file lacks.
    pub(super) matches_nothing: bool,
    /// True when the scan reported a filter as exact, so a row filter step
    /// that fails to build must fail the scan.
    pub(super) strict: bool,
}

/// The conjuncts of `filters` that this file can test, rewritten onto the
/// file's own Parquet schema.
///
/// An inexact conjunct is left out when it reads a geometry column, whose
/// Parquet values are encoded geometry and not coordinates, or a column the
/// file schema lacks, such as a partition column. It then only keeps more
/// rows. An exact conjunct that this file cannot test is an error, because no
/// filter above the scan applies it again.
pub(super) fn file_filters(
    filters: &ScanFilters,
    logical_file_schema: &SchemaRef,
    physical_file_schema: &SchemaRef,
    geo_meta: Option<&GeoParquetMetadata>,
    adapter_factory: &dyn PhysicalExprAdapterFactory,
) -> Result<FileFilters> {
    let mut out = FileFilters {
        predicate: None,
        matches_nothing: false,
        strict: !filters.exact.is_empty(),
    };
    if filters.exact.is_empty() && filters.inexact.is_empty() {
        return Ok(out);
    }

    let rewriter = match adapter_factory.create(
        Arc::clone(logical_file_schema),
        Arc::clone(physical_file_schema),
    ) {
        Ok(rewriter) => rewriter,
        Err(e) if out.strict => return Err(e),
        Err(e) => {
            tracing::debug!("GeoParquet statistics pruning skipped: {e}");
            return Ok(out);
        }
    };
    let file = FileContext {
        rewriter: rewriter.as_ref(),
        logical_file_schema,
        geo_meta,
    };
    let mut parts = Vec::new();
    for filter in &filters.exact {
        for conjunct in split_conjunction(filter) {
            add_file_filter(conjunct, true, &file, &mut parts, &mut out.matches_nothing)?;
        }
    }
    for filter in &filters.inexact {
        for conjunct in split_conjunction(filter) {
            add_file_filter(conjunct, false, &file, &mut parts, &mut out.matches_nothing)?;
        }
    }
    if !parts.is_empty() {
        out.predicate = Some(conjunction(parts));
    }
    Ok(out)
}

/// What [`add_file_filter`] needs to know about one file.
struct FileContext<'a> {
    rewriter: &'a dyn PhysicalExprAdapter,
    logical_file_schema: &'a Schema,
    geo_meta: Option<&'a GeoParquetMetadata>,
}

/// Rewrite one conjunct onto the file and add it to `parts`.
///
/// A conjunct that reads only columns this file lacks becomes a constant. A
/// true constant needs no test. A false or null one sets `matches_nothing`.
fn add_file_filter(
    conjunct: &Arc<dyn PhysicalExpr>,
    exact: bool,
    file: &FileContext<'_>,
    parts: &mut Vec<Arc<dyn PhysicalExpr>>,
    matches_nothing: &mut bool,
) -> Result<()> {
    if !reads_only_plain_columns(conjunct, file.logical_file_schema, file.geo_meta) {
        if exact {
            return exec_err!("GeoParquet cannot apply the pushed filter {conjunct} to this file");
        }
        return Ok(());
    }
    let rewritten = match file.rewriter.rewrite(Arc::clone(conjunct)) {
        Ok(rewritten) => rewritten,
        Err(e) if exact => return Err(e),
        Err(e) => {
            tracing::debug!("GeoParquet statistics pruning skips a filter: {e}");
            return Ok(());
        }
    };
    if !collect_columns(&rewritten).is_empty() {
        parts.push(rewritten);
        return Ok(());
    }
    match constant_is_true(&rewritten) {
        Ok(true) => {}
        Ok(false) => *matches_nothing = true,
        Err(e) if exact => return Err(e),
        Err(e) => tracing::debug!("GeoParquet skips a constant filter: {e}"),
    }
    Ok(())
}

/// True when `expr`, which reads no column, is true.
fn constant_is_true(expr: &Arc<dyn PhysicalExpr>) -> Result<bool> {
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    let batch = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)?;
    let value = expr.evaluate(&batch)?.into_array(1)?;
    let Some(verdict) = value.as_boolean_opt() else {
        return exec_err!("GeoParquet filter {expr} does not return a boolean");
    };
    Ok(verdict.is_valid(0) && verdict.value(0))
}
