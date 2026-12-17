//! Row filter steps for the GeoParquet scan. They drop rows before the reader
//! decodes the other columns of those rows.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use arrow::buffer::NullBuffer;
use arrow::compute::{cast, prep_null_mask_filter};
use arrow::datatypes::{DataType, Float64Type, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatch;
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, CastExpr, Column as ColumnExpr, Literal};
use datafusion::physical_expr::utils::{collect_columns, reassign_expr_columns, split_conjunction};
use datafusion::physical_expr::{PhysicalExpr, conjunction};
use datafusion::physical_plan::metrics::Count;
use geoparquet::metadata::GeoParquetMetadata;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowPredicate;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::types::SchemaDescriptor;

use crate::datafusion::bbox::QueryBox;

/// The paths of the four box bounds of each row, in the Parquet schema.
struct BoxBounds {
    xmin: Vec<String>,
    ymin: Vec<String>,
    xmax: Vec<String>,
    ymax: Vec<String>,
}

impl BoxBounds {
    /// The bounds of a geometry column: its bbox covering columns, or the
    /// `x` and `y` leaves of a native point column. `None` for any other column.
    fn of(
        column: &str,
        arrow_schema: &Schema,
        geo_meta: Option<&GeoParquetMetadata>,
    ) -> Option<Self> {
        let covering = match geo_meta {
            Some(geo_meta) => match geo_meta.columns.get(column) {
                Some(column_meta) => column_meta.covering.as_ref(),
                None => None,
            },
            None => None,
        };
        if let Some(covering) = covering {
            let bbox = &covering.bbox;
            return Some(Self {
                xmin: bbox.xmin.clone(),
                ymin: bbox.ymin.clone(),
                xmax: bbox.xmax.clone(),
                ymax: bbox.ymax.clone(),
            });
        }
        let x = vec![column.to_string(), "x".to_string()];
        let y = vec![column.to_string(), "y".to_string()];
        if is_float_leaf(arrow_schema, &x) && is_float_leaf(arrow_schema, &y) {
            return Some(Self {
                xmin: x.clone(),
                ymin: y.clone(),
                xmax: x,
                ymax: y,
            });
        }
        None
    }

    fn paths(&self) -> [&Vec<String>; 4] {
        [&self.xmin, &self.ymin, &self.xmax, &self.ymax]
    }
}

/// True when `path` names a Float32 or Float64 field, through nested structs.
fn is_float_leaf(arrow_schema: &Schema, path: &[String]) -> bool {
    let Some((first, rest)) = path.split_first() else {
        return false;
    };
    let Ok(mut field) = arrow_schema.field_with_name(first) else {
        return false;
    };
    for part in rest {
        let DataType::Struct(children) = field.data_type() else {
            return false;
        };
        let Some((_, child)) = children.find(part) else {
            return false;
        };
        field = child.as_ref();
    }
    matches!(field.data_type(), DataType::Float32 | DataType::Float64)
}

/// The values at `path` in a decoded batch, as Float64, with the nulls of
/// every struct on the way folded in.
fn bound_values(batch: &RecordBatch, path: &[String]) -> std::result::Result<ArrayRef, ArrowError> {
    let Some((first, rest)) = path.split_first() else {
        return Err(missing_bound(path));
    };
    let mut array = match batch.column_by_name(first) {
        Some(array) => Arc::clone(array),
        None => return Err(missing_bound(path)),
    };
    let mut nulls = array.logical_nulls();
    for part in rest {
        let child = match array.as_struct_opt() {
            Some(parent) => parent.column_by_name(part).cloned(),
            None => None,
        };
        let Some(child) = child else {
            return Err(missing_bound(path));
        };
        nulls = NullBuffer::union(nulls.as_ref(), child.logical_nulls().as_ref());
        array = child;
    }
    let values = cast(&array, &DataType::Float64)?;
    let data = values.to_data().into_builder().nulls(nulls).build()?;
    Ok(arrow::array::make_array(data))
}

fn missing_bound(path: &[String]) -> ArrowError {
    ArrowError::ComputeError(format!("no box bound at {}", path.join(".")))
}

/// A row filter that keeps the rows whose own box overlaps the query box.
///
/// It reads only the box bounds: the `x` and `y` leaves of a native point
/// column, or the bbox covering columns of any other encoding, such as WKB.
/// A row whose box misses the query box cannot meet the predicate that states
/// the box, so dropping it is safe. The exact predicate still runs above the scan.
pub(super) struct BoxPredicate {
    projection: ProjectionMask,
    bounds: BoxBounds,
    minx: f64,
    miny: f64,
    maxx: f64,
    maxy: f64,
    pruned: Count,
}

impl BoxPredicate {
    /// `None` when the box column has no bounds this filter can read.
    pub(super) fn try_new(
        query_box: &QueryBox,
        geo_meta: Option<&GeoParquetMetadata>,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        pruned: Count,
    ) -> Option<Self> {
        let bounds = BoxBounds::of(&query_box.column, arrow_schema, geo_meta)?;
        let mut leaves = Vec::with_capacity(4);
        for path in bounds.paths() {
            if !is_float_leaf(arrow_schema, path) {
                return None;
            }
            let mut found = None;
            for (index, column) in parquet_schema.columns().iter().enumerate() {
                if column.path().parts() == path.as_slice() {
                    found = Some(index);
                }
            }
            leaves.push(found?);
        }
        leaves.sort_unstable();
        leaves.dedup();

        Some(Self {
            projection: ProjectionMask::leaves(parquet_schema, leaves),
            bounds,
            minx: query_box.rect.min().x,
            miny: query_box.rect.min().y,
            maxx: query_box.rect.max().x,
            maxy: query_box.rect.max().y,
            pruned,
        })
    }
}

impl ArrowPredicate for BoxPredicate {
    fn projection(&self) -> &ProjectionMask {
        &self.projection
    }

    fn evaluate(&mut self, batch: RecordBatch) -> std::result::Result<BooleanArray, ArrowError> {
        let xmin = bound_values(&batch, &self.bounds.xmin)?;
        let ymin = bound_values(&batch, &self.bounds.ymin)?;
        let xmax = bound_values(&batch, &self.bounds.xmax)?;
        let ymax = bound_values(&batch, &self.bounds.ymax)?;
        let xmin = xmin.as_primitive::<Float64Type>();
        let ymin = ymin.as_primitive::<Float64Type>();
        let xmax = xmax.as_primitive::<Float64Type>();
        let ymax = ymax.as_primitive::<Float64Type>();

        let mut keep = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let present = xmin.is_valid(row)
                && ymin.is_valid(row)
                && xmax.is_valid(row)
                && ymax.is_valid(row);
            let overlaps = present
                && xmax.value(row) >= self.minx
                && xmin.value(row) <= self.maxx
                && ymax.value(row) >= self.miny
                && ymin.value(row) <= self.maxy;
            keep.push(overlaps);
        }
        let keep = BooleanArray::from(keep);
        self.pruned.add(keep.len() - keep.true_count());
        Ok(keep)
    }
}

/// The row filter steps for the plain column filters.
///
/// parquet-rs decodes the columns of a later step only for the rows that the
/// earlier steps kept. The filter that drops the most rows for each byte it
/// decodes gets its own first step, when it keeps at most
/// [`MAX_FIRST_STEP_KEEP`] of the rows. All other filters run together in one
/// step after it.
///
/// With `strict`, a step that fails to build is an error, because the scan
/// reported its filters as exact. Without it, the step is left out.
pub(super) fn column_filter_steps(
    file_predicate: &Arc<dyn PhysicalExpr>,
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
    row_groups: &[RowGroupMetaData],
    pruned: &Count,
    strict: bool,
) -> Result<Vec<ExprPredicate>> {
    let conjuncts = split_conjunction(file_predicate);
    let mut rows = 0u64;
    for row_group in row_groups {
        rows += u64::try_from(row_group.num_rows()).unwrap_or(0);
    }

    // The filter that drops the most rows for each byte it decodes.
    let mut best: Option<(usize, f64)> = None;
    if conjuncts.len() > 1 && rows > 0 {
        for (index, conjunct) in conjuncts.iter().enumerate() {
            let Ok(step) = ExprPredicate::try_new(
                Arc::clone(conjunct),
                arrow_schema,
                parquet_schema,
                pruned.clone(),
            ) else {
                continue;
            };
            let keep = estimate_keep_ratio(conjunct, arrow_schema, parquet_schema, row_groups);
            if keep > MAX_FIRST_STEP_KEEP {
                continue;
            }
            let bytes_per_row = projection_bytes(&step.projection, row_groups) as f64 / rows as f64;
            let gain = (1.0 - keep) / bytes_per_row.max(f64::MIN_POSITIVE);
            let better = match best {
                Some((_, best_gain)) => gain > best_gain,
                None => true,
            };
            if better {
                best = Some((index, gain));
            }
        }
    }

    let mut first = None;
    let mut rest = Vec::new();
    for (index, conjunct) in conjuncts.iter().enumerate() {
        let chosen = match best {
            Some((chosen, _)) => chosen == index,
            None => false,
        };
        if chosen {
            first = Some(Arc::clone(conjunct));
        } else {
            rest.push(Arc::clone(conjunct));
        }
    }

    let mut steps = Vec::with_capacity(2);
    let mut exprs = Vec::with_capacity(2);
    if let Some(first) = first {
        exprs.push(first);
    }
    if !rest.is_empty() {
        exprs.push(conjunction(rest));
    }
    for expr in exprs {
        match ExprPredicate::try_new(expr, arrow_schema, parquet_schema, pruned.clone()) {
            Ok(step) => steps.push(step),
            Err(e) if strict => return Err(e),
            Err(e) => tracing::debug!("GeoParquet row filter skips column filters: {e}"),
        }
    }
    Ok(steps)
}

/// A filter gets its own first step only when it keeps at most this share of
/// the rows. Otherwise its extra step costs more than it saves.
const MAX_FIRST_STEP_KEEP: f64 = 0.5;

/// The share of the rows of `row_groups` that `expr` keeps, estimated from
/// their min/max statistics with values spread evenly between the two.
///
/// Only `column <op> literal` with a range operator is estimated. Any other
/// filter, and `=`, answers 1.0: a flag such as `qc = 1` often keeps most
/// rows, and the statistics cannot tell.
fn estimate_keep_ratio(
    expr: &Arc<dyn PhysicalExpr>,
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
    row_groups: &[RowGroupMetaData],
) -> f64 {
    let Some((column, op, value)) = column_comparison(expr) else {
        return 1.0;
    };
    let Ok(converter) = StatisticsConverter::try_new(&column, arrow_schema, parquet_schema) else {
        return 1.0;
    };
    let (Ok(mins), Ok(maxs)) = (
        converter.row_group_mins(row_groups.iter()),
        converter.row_group_maxes(row_groups.iter()),
    ) else {
        return 1.0;
    };
    let (Some(mins), Some(maxs)) = (as_f64(&mins), as_f64(&maxs)) else {
        return 1.0;
    };

    let mut kept = 0.0;
    let mut total = 0.0;
    for (index, row_group) in row_groups.iter().enumerate() {
        let rows = row_group.num_rows() as f64;
        total += rows;
        if mins.is_null(index) || maxs.is_null(index) {
            kept += rows;
            continue;
        }
        let (min, max) = (mins.value(index), maxs.value(index));
        // The share of [min, max] below `value`.
        let below = if value <= min {
            0.0
        } else if value >= max {
            1.0
        } else {
            (value - min) / (max - min)
        };
        let share = match op {
            Operator::Lt | Operator::LtEq => below,
            Operator::Gt | Operator::GtEq => 1.0 - below,
            _ => 1.0,
        };
        kept += rows * share;
    }
    if total > 0.0 { kept / total } else { 1.0 }
}

/// `column <op> literal` as (column name, op with the column on the left,
/// literal as f64), through casts on the column. `None` for any other shape.
fn column_comparison(expr: &Arc<dyn PhysicalExpr>) -> Option<(String, Operator, f64)> {
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    let left = column_name(binary.left());
    let right = literal_f64(binary.right());
    if let (Some(column), Some(value)) = (left, right) {
        return Some((column, *binary.op(), value));
    }
    let left = literal_f64(binary.left())?;
    let right = column_name(binary.right())?;
    let swapped = binary.op().swap()?;
    Some((right, swapped, left))
}

fn column_name(expr: &Arc<dyn PhysicalExpr>) -> Option<String> {
    if let Some(column) = expr.downcast_ref::<ColumnExpr>() {
        return Some(column.name().to_string());
    }
    if let Some(cast) = expr.downcast_ref::<CastExpr>() {
        return column_name(cast.expr());
    }
    None
}

fn literal_f64(expr: &Arc<dyn PhysicalExpr>) -> Option<f64> {
    let literal = expr.downcast_ref::<Literal>()?;
    let value = literal.value();
    if value.is_null() {
        return None;
    }
    let array = value.to_array().ok()?;
    let values = as_f64(&array)?;
    if values.is_null(0) {
        return None;
    }
    Some(values.value(0))
}

/// Numbers, timestamps and dates as Float64, so min, max and literal compare.
fn as_f64(array: &ArrayRef) -> Option<arrow::array::Float64Array> {
    let numeric = match array.data_type() {
        DataType::Timestamp(_, _) | DataType::Date32 | DataType::Date64 => {
            cast(array, &DataType::Int64).ok()?
        }
        _ => Arc::clone(array),
    };
    let values = cast(&numeric, &DataType::Float64).ok()?;
    Some(values.as_primitive::<Float64Type>().clone())
}

/// The compressed bytes of the leaves in `projection`, over all row groups.
fn projection_bytes(projection: &ProjectionMask, row_groups: &[RowGroupMetaData]) -> u64 {
    let mut bytes = 0u64;
    for row_group in row_groups {
        for (leaf, column) in row_group.columns().iter().enumerate() {
            if projection.leaf_included(leaf) {
                bytes += u64::try_from(column.compressed_size()).unwrap_or(0);
            }
        }
    }
    bytes
}

/// A row filter that evaluates the plain column filters on their own columns.
pub(super) struct ExprPredicate {
    projection: ProjectionMask,
    /// The filters, with their columns renumbered onto the projected batch.
    expr: Arc<dyn PhysicalExpr>,
    pruned: Count,
}

impl ExprPredicate {
    /// `expr` reads the file's own Arrow schema, as
    /// [`file_filters`](super::filters::file_filters) returns it.
    fn try_new(
        expr: Arc<dyn PhysicalExpr>,
        arrow_schema: &Schema,
        parquet_schema: &SchemaDescriptor,
        pruned: Count,
    ) -> Result<Self> {
        let mut roots = Vec::new();
        for column in collect_columns(&expr) {
            roots.push(arrow_schema.index_of(column.name())?);
        }
        roots.sort_unstable();
        roots.dedup();
        // The decoded batch holds these columns in file order.
        let projected = arrow_schema.project(&roots)?;
        let expr = reassign_expr_columns(expr, &projected)?;
        Ok(Self {
            projection: ProjectionMask::roots(parquet_schema, roots),
            expr,
            pruned,
        })
    }
}

impl ArrowPredicate for ExprPredicate {
    fn projection(&self) -> &ProjectionMask {
        &self.projection
    }

    fn evaluate(&mut self, batch: RecordBatch) -> std::result::Result<BooleanArray, ArrowError> {
        let rows = batch.num_rows();
        let array = match self.expr.evaluate(&batch) {
            Ok(value) => value.into_array(rows),
            Err(e) => Err(e),
        };
        let array = match array {
            Ok(array) => array,
            Err(e) => return Err(ArrowError::ExternalError(Box::new(e))),
        };
        let Some(mask) = array.as_boolean_opt() else {
            return Err(ArrowError::ComputeError(
                "a row filter did not return booleans".to_string(),
            ));
        };
        // A null verdict drops the row, as a WHERE clause does.
        let keep = if mask.null_count() > 0 {
            prep_null_mask_filter(mask)
        } else {
            mask.clone()
        };
        self.pruned.add(rows - keep.true_count());
        Ok(keep)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::Field;
    use datafusion::physical_expr::expressions::lit;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};

    /// One row group: `time` runs 0 to 99, `flag` is 1 on every row.
    fn file() -> ArrowReaderMetadata {
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Int64, false),
            Field::new("flag", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..100)),
                Arc::new(Int64Array::from_iter_values(std::iter::repeat_n(1, 100))),
            ],
        )
        .unwrap();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        ArrowReaderMetadata::load(&bytes::Bytes::from(bytes), ArrowReaderOptions::new()).unwrap()
    }

    fn compare(column: &str, index: usize, op: Operator, value: i64) -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::new(ColumnExpr::new(column, index)),
            op,
            lit(value),
        ))
    }

    fn keep_ratio(meta: &ArrowReaderMetadata, expr: &Arc<dyn PhysicalExpr>) -> f64 {
        estimate_keep_ratio(
            expr,
            meta.schema(),
            meta.parquet_schema(),
            meta.metadata().row_groups(),
        )
    }

    #[test]
    fn a_range_filter_keeps_its_share_of_the_min_max_span() {
        let meta = file();
        let below = keep_ratio(&meta, &compare("time", 0, Operator::Lt, 25));
        assert!((below - 25.0 / 99.0).abs() < 1e-9, "{below}");
        let above = keep_ratio(&meta, &compare("time", 0, Operator::GtEq, 25));
        assert!((above - 74.0 / 99.0).abs() < 1e-9, "{above}");
        assert_eq!(
            keep_ratio(&meta, &compare("time", 0, Operator::Lt, 500)),
            1.0
        );
    }

    #[test]
    fn a_literal_on_the_left_reads_as_the_mirrored_filter() {
        let meta = file();
        let mirrored: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            lit(25i64),
            Operator::Gt,
            Arc::new(ColumnExpr::new("time", 0)),
        ));
        let direct = keep_ratio(&meta, &compare("time", 0, Operator::Lt, 25));
        assert_eq!(keep_ratio(&meta, &mirrored), direct);
    }

    #[test]
    fn an_equality_filter_is_not_estimated() {
        let meta = file();
        assert_eq!(keep_ratio(&meta, &compare("flag", 1, Operator::Eq, 1)), 1.0);
    }

    fn steps(meta: &ArrowReaderMetadata, expr: Arc<dyn PhysicalExpr>) -> Vec<ExprPredicate> {
        column_filter_steps(
            &expr,
            meta.schema(),
            meta.parquet_schema(),
            meta.metadata().row_groups(),
            &Count::new(),
            true,
        )
        .unwrap()
    }

    #[test]
    fn a_selective_range_filter_gets_its_own_first_step() {
        let meta = file();
        let expr = conjunction(vec![
            compare("flag", 1, Operator::Eq, 1),
            compare("time", 0, Operator::Lt, 25),
        ]);
        let steps = steps(&meta, expr);
        assert_eq!(steps.len(), 2);
        assert!(steps[0].projection.leaf_included(0), "time runs first");
        assert!(!steps[0].projection.leaf_included(1));
        assert!(steps[1].projection.leaf_included(1), "flag follows");
    }

    #[test]
    fn filters_that_keep_most_rows_stay_one_step() {
        let meta = file();
        let expr = conjunction(vec![
            compare("time", 0, Operator::Lt, 90),
            compare("flag", 1, Operator::Eq, 1),
        ]);
        assert_eq!(steps(&meta, expr).len(), 1);
    }
}
