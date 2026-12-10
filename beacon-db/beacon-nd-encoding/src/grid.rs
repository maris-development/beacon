//! The grid of one nd record batch: the rule that selects it.

use arrow::array::new_null_array;
use arrow::record_batch::RecordBatch;
use datafusion_common::{Result, plan_err};

use crate::array::NdArrowArray;
use crate::batch::NdRecordBatch;
use crate::dimensions::{Dimension, Dimensions};
use crate::encoding::{decode_nd_array, decode_nd_record_batch_row, infer_target, logical_schema};

/// How a scan finds the grid of one nd record batch.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum GridMode {
    /// The grid is the union of the dimensions of all columns.
    #[default]
    Union,
    /// All columns must broadcast onto the column of the highest rank.
    /// `skip` drops a batch that does not fit. Without it, such a batch is an error.
    Strict { skip: bool },
    /// The grid is the dimension list that keeps the most columns. The other columns are null.
    Inferred,
    /// The grid is `names`. A column with another dimension is null.
    Given { names: Vec<String> },
}

/// Decodes row `row` of the encoded `batch` and applies `mode`.
///
/// `Ok(None)` when `Strict { skip: true }` drops the batch. `table` is for the error text.
///
/// # Errors
///
/// Returns an error when the row does not decode, when `Strict { skip: false }` finds
/// no common grid, and when one dimension has two sizes.
pub fn decode_row_on_grid(
    batch: &RecordBatch,
    row: usize,
    mode: &GridMode,
    table: &str,
) -> Result<Option<NdRecordBatch>> {
    if batch.num_columns() == 0 || *mode == GridMode::Union {
        return decode_nd_record_batch_row(batch, row).map(Some);
    }
    let schema = logical_schema(batch.schema_ref())?;
    let mut columns = batch
        .columns()
        .iter()
        .map(|column| decode_nd_array(column, row))
        .collect::<Result<Vec<_>>>()?;

    let grid: Option<Vec<String>> = match mode {
        GridMode::Union => None,
        GridMode::Strict { skip } => {
            let widest = columns.iter().max_by_key(|column| column.dims().rank());
            let grid = widest.map(names).unwrap_or_default();
            if columns.iter().any(|column| !fits(column, &grid)) {
                if *skip {
                    return Ok(None);
                }
                return plan_err!("{}", no_grid_error(table, batch, &columns));
            }
            None
        }
        GridMode::Inferred => {
            let lists: Vec<Vec<&str>> = columns.iter().map(names).collect();
            let size_of = |name: &str| largest_size(&columns, name);
            pick_grid(&lists, &size_of, false)
                .map(|grid| grid.iter().map(|name| name.to_string()).collect())
        }
        GridMode::Given { names } => Some(names.clone()),
    };

    if let Some(grid) = &grid {
        let grid: Vec<&str> = grid.iter().map(String::as_str).collect();
        for column in &mut columns {
            if !fits(column, &grid) {
                let null = new_null_array(column.data_type(), 1);
                *column = NdArrowArray::try_new(null, Dimensions::scalar())?;
            }
        }
    }
    let target = match mode {
        GridMode::Given { names } => given_target(names, &columns)?,
        _ => infer_target(&columns)?,
    };
    NdRecordBatch::try_new(schema, columns, target).map(Some)
}

/// The dimension names of `column`.
fn names(column: &NdArrowArray) -> Vec<&str> {
    column.dims().iter().map(Dimension::name).collect()
}

/// True when each dimension of `column` is in `grid`.
fn fits(column: &NdArrowArray, grid: &[&str]) -> bool {
    column.dims().iter().all(|dim| grid.contains(&dim.name()))
}

/// The largest size of dimension `name` in `columns`, or 0 when no column has it.
fn largest_size(columns: &[NdArrowArray], name: &str) -> usize {
    columns
        .iter()
        .flat_map(|column| column.dims().iter())
        .filter(|dim| dim.name() == name)
        .map(Dimension::size)
        .max()
        .unwrap_or(0)
}

/// The names of `grid` that a column has, in the order of `grid`.
fn given_target(grid: &[String], columns: &[NdArrowArray]) -> Result<Dimensions> {
    let mut dims: Vec<Dimension> = Vec::new();
    for name in grid {
        let used = columns
            .iter()
            .any(|column| column.dims().position(name).is_some());
        if used && !dims.iter().any(|dim| dim.name() == name) {
            dims.push(Dimension::new(name.as_str(), largest_size(columns, name)));
        }
    }
    Dimensions::try_new(dims)
}

/// The error text for a batch of `table` whose columns have no common grid.
fn no_grid_error(table: &str, batch: &RecordBatch, columns: &[NdArrowArray]) -> String {
    let schema = batch.schema();
    let parts: Vec<String> = schema
        .fields()
        .iter()
        .zip(columns)
        .filter(|(_, column)| column.dims().rank() > 0)
        .map(|(field, column)| format!("{}({})", field.name(), names(column).join(", ")))
        .collect();
    format!(
        "table '{table}': the columns of an nd record batch have no common grid: {}. \
         Set one of the options 'skip_unbroadcastable', 'skip_inferred_unbroadcastable' \
         or 'read_dimensions'.",
        parts.join(", ")
    )
}

/// The key of a candidate grid. Tuples compare in order, and a larger key wins.
type GridKey = (bool, u128, u128, u128);

/// The dimension list that a scan with no given grid reads, or `None` when each
/// list is inside the longest list.
///
/// This is the rule of `default_grid` in `beacon-nd-dataset`, as a second copy: the
/// file formats keep their own code.
///
/// `lists` has the dimension names of each variable. `size_of` gives the size of a
/// dimension. Each list of rank 1 or more is a candidate, and a later candidate wins
/// only with a strictly larger key: (1) more than 0 rows, (2) the count of variables
/// of rank 1 or more that the grid keeps, (3) the count of variables with exactly this
/// list, (4) the row count of the grid. `rows_first` puts the row count before the two
/// variable counts.
pub fn pick_grid<'a>(
    lists: &[Vec<&'a str>],
    size_of: &dyn Fn(&str) -> usize,
    rows_first: bool,
) -> Option<Vec<&'a str>> {
    // `max_by_key` gives the last list of the highest rank.
    let max_dims = lists.iter().max_by_key(|dims| dims.len())?;
    let needs_narrowing = lists
        .iter()
        .any(|dims| !dims.iter().all(|d| max_dims.contains(d)));
    if !needs_narrowing {
        return None;
    }

    let mut candidates: Vec<&Vec<&str>> = Vec::new();
    for dims in lists {
        if !dims.is_empty() && !candidates.contains(&dims) {
            candidates.push(dims);
        }
    }

    // Rank-0 variables fit each grid, so they do not count.
    let score = |c: &[&str]| -> u128 {
        lists
            .iter()
            .filter(|dims| !dims.is_empty() && dims.iter().all(|d| c.contains(d)))
            .count() as u128
    };
    let exact_count =
        |c: &[&str]| -> u128 { lists.iter().filter(|dims| dims.as_slice() == c).count() as u128 };
    // A row count that does not fit stays at the maximum.
    let grid_rows = |c: &[&str]| -> u128 {
        c.iter()
            .map(|d| size_of(d) as u128)
            .fold(1, u128::saturating_mul)
    };
    let key = |c: &[&str]| -> GridKey {
        let rows = grid_rows(c);
        if rows_first {
            (rows > 0, rows, score(c), exact_count(c))
        } else {
            (rows > 0, score(c), exact_count(c), rows)
        }
    };

    let mut best: Option<(GridKey, &Vec<&str>)> = None;
    for candidate in candidates {
        let candidate_key = key(candidate);
        // An equal key keeps the earlier candidate.
        if best
            .as_ref()
            .is_none_or(|(best_key, _)| candidate_key > *best_key)
        {
            best = Some((candidate_key, candidate));
        }
    }
    best.map(|(_, dims)| dims.clone())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Array, Int32Array};
    use arrow::datatypes::{DataType, Schema};
    use arrow::record_batch::RecordBatchOptions;

    use super::*;
    use crate::dimensions::Dimension;
    use crate::encoding::{encode_nd_array, nd_encoded_field};

    fn sizes(name: &str) -> usize {
        match name {
            "lat" => 2,
            "lon" => 3,
            "depth" => 4,
            "empty" => 0,
            _ => 1,
        }
    }

    #[test]
    fn lists_inside_the_longest_list_need_no_grid() {
        let lists = vec![vec!["lat"], vec!["lat", "lon"], vec![]];
        assert_eq!(pick_grid(&lists, &sizes, false), None);
    }

    #[test]
    fn the_list_that_keeps_the_most_variables_wins() {
        let lists = vec![vec!["depth"], vec!["lat"], vec!["lat", "lon"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lat", "lon"]));
    }

    #[test]
    fn the_row_count_breaks_a_tie_and_an_equal_key_keeps_the_earlier_list() {
        let lists = vec![vec!["lat"], vec!["lon"]];
        // Both keep one variable; lon has more rows.
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lon"]));
        // x and y both have size 1.
        let lists = vec![vec!["x"], vec!["y"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["x"]));
    }

    #[test]
    fn a_list_of_no_rows_loses() {
        let lists = vec![vec!["empty"], vec!["empty"], vec!["lat"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lat"]));
    }

    #[test]
    fn rows_first_prefers_the_larger_grid() {
        let lists = vec![vec!["lat"], vec!["lat"], vec!["depth"]];
        assert_eq!(pick_grid(&lists, &sizes, false), Some(vec!["lat"]));
        assert_eq!(pick_grid(&lists, &sizes, true), Some(vec!["depth"]));
    }

    type Spec = (&'static str, &'static [(&'static str, usize)]);

    const PRES: Spec = ("pres", &[("prof", 2), ("level", 3)]);
    const PARAM: Spec = ("param", &[("prof", 2), ("calib", 2)]);
    const LAT: Spec = ("lat", &[("prof", 2)]);
    const ID: Spec = ("id", &[]);

    /// One encoded row with an `Int32` column for each entry, with the values `0..n`.
    fn encoded(columns: &[Spec]) -> RecordBatch {
        let mut fields = Vec::new();
        let mut arrays = Vec::new();
        for (name, spec) in columns {
            let dims = Dimensions::try_new(
                spec.iter()
                    .map(|(name, size)| Dimension::new(*name, *size))
                    .collect(),
            )
            .unwrap();
            let values = Int32Array::from_iter_values(0..dims.num_elements() as i32);
            let array = NdArrowArray::try_new(Arc::new(values), dims).unwrap();
            fields.push(nd_encoded_field(name, &DataType::Int32));
            arrays.push(encode_nd_array(&array));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    fn given(names: &[&str]) -> GridMode {
        GridMode::Given {
            names: names.iter().map(|name| name.to_string()).collect(),
        }
    }

    fn decode(columns: &[Spec], mode: &GridMode) -> NdRecordBatch {
        decode_row_on_grid(&encoded(columns), 0, mode, "t")
            .unwrap()
            .unwrap()
    }

    #[test]
    fn strict_keeps_a_batch_on_one_grid() {
        let nd = decode(&[PRES, LAT, ID], &GridMode::Strict { skip: false });
        assert_eq!(nd.num_rows(), 6);
    }

    #[test]
    fn strict_fails_on_two_grids() {
        let mode = GridMode::Strict { skip: false };
        let error = decode_row_on_grid(&encoded(&[PRES, PARAM, ID]), 0, &mode, "t")
            .unwrap_err()
            .to_string();
        assert!(error.contains("table 't'"), "{error}");
        assert!(
            error.contains("pres(prof, level), param(prof, calib)."),
            "{error}"
        );
        assert!(error.contains("'skip_inferred_unbroadcastable'"), "{error}");
    }

    #[test]
    fn strict_with_skip_drops_the_batch() {
        let mode = GridMode::Strict { skip: true };
        let out = decode_row_on_grid(&encoded(&[PRES, PARAM]), 0, &mode, "t").unwrap();
        assert!(out.is_none());
    }

    #[test]
    fn inferred_nulls_the_columns_off_the_grid() {
        // pres and lat are on (prof, level); param is not.
        let nd = decode(&[PRES, PARAM, LAT, ID], &GridMode::Inferred);
        assert_eq!(nd.num_rows(), 6);
        assert_eq!(nd.column(1).dims().rank(), 0);
        assert_eq!(nd.column(1).values().null_count(), 1);
        assert_eq!(nd.column(1).data_type(), &DataType::Int32);
        assert_eq!(nd.column(0).values().null_count(), 0);
    }

    #[test]
    fn inferred_keeps_a_batch_on_one_grid() {
        let nd = decode(&[PRES, LAT, ID], &GridMode::Inferred);
        assert!(nd.columns().iter().all(|c| c.values().null_count() == 0));
    }

    #[test]
    fn given_keeps_the_columns_on_the_list() {
        let nd = decode(&[PRES, PARAM, LAT, ID], &given(&["prof", "calib"]));
        assert_eq!(nd.target().shape(), vec![2, 2]);
        assert_eq!(nd.column(0).values().null_count(), 1);
        assert_eq!(nd.column(2).values().null_count(), 0);
    }

    #[test]
    fn given_target_follows_the_list_order_and_drops_unused_names() {
        let nd = decode(&[PRES], &given(&["level", "depth", "prof"]));
        let names: Vec<&str> = nd.target().iter().map(|d| d.name()).collect();
        assert_eq!(names, vec!["level", "prof"]);
    }

    #[test]
    fn given_with_no_column_on_the_list_is_one_row_of_nulls() {
        let nd = decode(&[PRES, LAT], &given(&["depth"]));
        assert_eq!(nd.num_rows(), 1);
        assert!(nd.columns().iter().all(|c| c.values().null_count() == 1));
    }

    #[test]
    fn an_empty_list_keeps_only_rank_0() {
        let nd = decode(&[PRES, ID], &given(&[]));
        assert_eq!(nd.num_rows(), 1);
        assert_eq!(nd.column(1).values().null_count(), 0);
    }

    #[test]
    fn two_sizes_of_one_dimension_are_an_error_in_each_mode() {
        let batch = encoded(&[("a", &[("x", 2)]), ("b", &[("x", 3)])]);
        for mode in [
            GridMode::Strict { skip: true },
            GridMode::Inferred,
            given(&["x"]),
        ] {
            assert!(
                decode_row_on_grid(&batch, 0, &mode, "t").is_err(),
                "{mode:?}"
            );
        }
    }

    #[test]
    fn a_batch_of_no_column_keeps_its_row_count() {
        let options = RecordBatchOptions::new().with_row_count(Some(7));
        let carrier =
            RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options).unwrap();
        for mode in [
            GridMode::Union,
            GridMode::Strict { skip: false },
            GridMode::Inferred,
            given(&[]),
        ] {
            let nd = decode_row_on_grid(&carrier, 0, &mode, "t")
                .unwrap()
                .unwrap();
            assert_eq!(nd.num_rows(), 7);
        }
    }

    #[test]
    fn union_is_the_plain_decode() {
        let nd = decode(&[PRES, PARAM], &GridMode::Union);
        assert_eq!(nd.num_rows(), 12);
    }
}
