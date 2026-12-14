use chrono::NaiveDateTime;
use datafusion::{
    arrow::datatypes::Schema, execution::SessionState, logical_expr::lit, prelude::Expr,
};

use super::{
    get_column_type, parse_column_name, timestamp_literal, try_coerce_number_to_schema,
    FilterNumber,
};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Gteq {
    Number {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "min")]
        gt_eq: FilterNumber,
    },
    Timestamp {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "min")]
        gt_eq: NaiveDateTime,
    },
    String {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "min")]
        gt_eq: String,
    },
}

impl Gteq {
    pub fn parse(
        &self,
        _session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        match self {
            Gteq::Number { gt_eq, column } => {
                let column_type = get_column_type(schema, column);
                let column = parse_column_name(column);

                match column_type {
                    Some(dtype) => Ok(column.gt_eq(try_coerce_number_to_schema(gt_eq, &dtype))),
                    None => Ok(column.gt_eq(gt_eq.to_expr())),
                }
            }
            Gteq::Timestamp { gt_eq, column } => {
                let column = parse_column_name(column);
                Ok(column.gt_eq(timestamp_literal(gt_eq)?))
            }
            Gteq::String { gt_eq, column } => {
                let column = parse_column_name(column);
                Ok(column.gt_eq(lit(gt_eq)))
            }
        }
    }
}
