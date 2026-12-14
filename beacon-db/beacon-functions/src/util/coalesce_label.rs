use std::sync::Arc;

use arrow::array::{ArrayRef, StringBuilder};
use arrow::datatypes::DataType as ArrowDataType;
use datafusion::arrow::array::Array;
use datafusion::common::Result;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion::physical_plan::ColumnarValue as PhysicalColumnarValue;

pub fn coalesce_label() -> ScalarUDF {
    ScalarUDF::new_from_impl(CoalesceLabel::new())
}

/// A UDF that takes any number of (column, label) pairs,
/// and for each row returns the label corresponding to the first non-null column.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CoalesceLabel {
    signature: Signature,
}

impl CoalesceLabel {
    pub fn new() -> Self {
        let signature = Signature::new(TypeSignature::VariadicAny, Volatility::Immutable);
        Self { signature }
    }
}

impl ScalarUDFImpl for CoalesceLabel {
    fn name(&self) -> &str {
        "coalesce_label"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[ArrowDataType]) -> Result<ArrowDataType> {
        // Always returns Utf8
        Ok(ArrowDataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.args.len() % 2 != 0 {
            return Err(datafusion::common::DataFusionError::Execution(format!(
                "coalesce_label takes (column, label) pairs, got {} arguments",
                args.args.len()
            )));
        }
        let mut labels = vec![];
        let mut arrays: Vec<ArrayRef> = vec![];
        for idx in 0..args.args.len() / 2 {
            let col = &args.args[idx * 2];
            let label = &args.args[idx * 2 + 1];

            arrays.push(col.to_array(args.number_rows)?);

            if let PhysicalColumnarValue::Scalar(ScalarValue::Utf8(Some(label_str))) = label {
                labels.push(label_str.clone());
            } else {
                return Err(datafusion::common::DataFusionError::Execution(
                    "Expected label to be a non-null Utf8 scalar".to_string(),
                ));
            }
        }

        let mut index: Vec<Option<usize>> = vec![None; args.number_rows];
        for (x, col_arr) in arrays.iter().enumerate() {
            // Logical nulls also cover a NULL literal and null dictionary values.
            match col_arr.logical_nulls() {
                Some(nulls) => {
                    for (i, is_valid) in nulls.iter().enumerate() {
                        // The first non-null column keeps the row.
                        if is_valid && index[i].is_none() {
                            index[i] = Some(x);
                        }
                    }
                }
                None => {
                    for slot in index.iter_mut() {
                        if slot.is_none() {
                            *slot = Some(x);
                        }
                    }
                }
            }
        }

        let mut label_array_builder =
            StringBuilder::with_capacity(args.number_rows, args.number_rows * 4);
        for i in index {
            match i {
                Some(idx) => label_array_builder.append_value(&labels[idx]),
                None => label_array_builder.append_null(),
            }
        }

        Ok(ColumnarValue::Array(Arc::new(label_array_builder.finish())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::Field;
    use datafusion::config::ConfigOptions;

    fn utf8_scalar(s: &str) -> ColumnarValue {
        ColumnarValue::Scalar(ScalarValue::Utf8(Some(s.to_string())))
    }

    fn call(args: Vec<ColumnarValue>, number_rows: usize) -> Result<StringArray> {
        let arg_fields = args
            .iter()
            .enumerate()
            .map(|(i, c)| Arc::new(Field::new(format!("a{i}"), c.data_type(), true)))
            .collect();
        let out = CoalesceLabel::new().invoke_with_args(ScalarFunctionArgs {
            args,
            arg_fields,
            number_rows,
            return_field: Arc::new(Field::new("out", ArrowDataType::Utf8, true)),
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        let array = out.to_array(number_rows)?;
        Ok(array
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone())
    }

    #[test]
    fn udf_metadata_is_stable() {
        let udf = coalesce_label();
        assert_eq!(udf.name(), "coalesce_label");
    }

    #[test]
    fn rows_with_no_non_null_column_yield_null() {
        let col0 = ColumnarValue::Array(Arc::new(Int32Array::from(vec![None, Some(1)])));
        let out = call(vec![col0, utf8_scalar("A")], 2).unwrap();
        assert!(out.is_null(0), "all-null row -> NULL label");
        assert_eq!(out.value(1), "A");
    }

    /// A non-Utf8 (or NULL) label argument is rejected.
    #[test]
    fn non_utf8_label_is_an_error() {
        let col0 = ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1)])));
        let bad_label = ColumnarValue::Scalar(ScalarValue::Int32(Some(9)));
        assert!(call(vec![col0, bad_label], 1).is_err());
    }

    /// The label of the first non-null column wins.
    #[test]
    fn multiple_non_null_columns_pick_the_first() {
        // Row 0: both columns non-null. Row 1: only the first is non-null.
        let col0 = ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1), Some(1)])));
        let col1 = ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(2), None])));
        let out = call(
            vec![col0, utf8_scalar("first"), col1, utf8_scalar("second")],
            2,
        )
        .unwrap();
        assert_eq!(out.value(0), "first", "both non-null: the first label wins");
        assert_eq!(out.value(1), "first", "only the first column is non-null here");
    }

    /// A NULL literal column has no null buffer, but it is null for every row.
    #[test]
    fn a_null_literal_column_counts_as_null() {
        let null_col = ColumnarValue::Scalar(ScalarValue::Null);
        let col1 = ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(2)])));
        let out = call(
            vec![null_col, utf8_scalar("none"), col1, utf8_scalar("second")],
            1,
        )
        .unwrap();
        assert_eq!(out.value(0), "second");
    }

    /// An odd argument count leaves a column without a label.
    #[test]
    fn an_odd_argument_count_is_an_error() {
        let col0 = ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1)])));
        let col1 = ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(2)])));
        assert!(call(vec![col0, utf8_scalar("a"), col1], 1).is_err());
    }

    /// More than 256 pairs still map each row to its own label.
    #[test]
    fn more_than_256_pairs_keep_the_right_label() {
        let mut args = vec![];
        for _ in 0..300 {
            args.push(ColumnarValue::Scalar(ScalarValue::Int32(None)));
            args.push(utf8_scalar("null"));
        }
        args.push(ColumnarValue::Array(Arc::new(Int32Array::from(vec![Some(1)]))));
        args.push(utf8_scalar("last"));
        let out = call(args, 1).unwrap();
        assert_eq!(out.value(0), "last");
    }
}
