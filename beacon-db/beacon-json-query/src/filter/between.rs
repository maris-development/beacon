use datafusion::prelude::lit;

use super::{
    get_column_type, parse_column_name, timestamp_literal, try_coerce_number_to_schema,
    FilterNumber,
};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Between {
    Number {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "min", alias = "low")]
        gt_eq: FilterNumber,
        #[serde(alias = "max", alias = "high")]
        lt_eq: FilterNumber,
    },
    Timestamp {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "min", alias = "low")]
        gt_eq: chrono::NaiveDateTime,
        #[serde(alias = "max", alias = "high")]
        lt_eq: chrono::NaiveDateTime,
    },
    String {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "min", alias = "low")]
        gt_eq: String,
        #[serde(alias = "max", alias = "high")]
        lt_eq: String,
    },
}

impl Between {
    pub fn parse(
        &self,
        _session_state: &datafusion::execution::SessionState,
        schema: &datafusion::arrow::datatypes::Schema,
    ) -> datafusion::error::Result<datafusion::logical_expr::Expr> {
        match self {
            Between::Number {
                column,
                gt_eq,
                lt_eq,
            } => {
                let column_type = get_column_type(schema, column);
                let column = parse_column_name(column);

                match column_type {
                    Some(dtype) => Ok(column.between(
                        try_coerce_number_to_schema(gt_eq, &dtype),
                        try_coerce_number_to_schema(lt_eq, &dtype),
                    )),
                    None => Ok(column.between(gt_eq.to_expr(), lt_eq.to_expr())),
                }
            }
            Between::Timestamp {
                column,
                gt_eq,
                lt_eq,
            } => {
                let column = parse_column_name(column);
                Ok(column.between(timestamp_literal(gt_eq)?, timestamp_literal(lt_eq)?))
            }
            Between::String {
                column,
                gt_eq,
                lt_eq,
            } => {
                let column = parse_column_name(column);
                Ok(column.between(lit(gt_eq), lit(lt_eq)))
            }
        }
    }
}
