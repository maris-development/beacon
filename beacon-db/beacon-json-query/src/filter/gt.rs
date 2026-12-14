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
pub enum Gt {
    Number {
        #[serde(alias = "for_query_parameter")]
        column: String,
        gt: FilterNumber,
    },
    Timestamp {
        #[serde(alias = "for_query_parameter")]
        column: String,
        gt: NaiveDateTime,
    },
    String {
        #[serde(alias = "for_query_parameter")]
        column: String,
        gt: String,
    },
}

impl Gt {
    pub fn parse(
        &self,
        _session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        match self {
            Gt::Number { gt, column } => {
                let column_type = get_column_type(schema, column);
                let column = parse_column_name(column);

                match column_type {
                    Some(dtype) => Ok(column.gt(try_coerce_number_to_schema(gt, &dtype))),
                    None => Ok(column.gt(gt.to_expr())),
                }
            }
            Gt::Timestamp { gt, column } => {
                let column = parse_column_name(column);
                Ok(column.gt(timestamp_literal(gt)?))
            }
            Gt::String { gt, column } => {
                let column = parse_column_name(column);
                Ok(column.gt(lit(gt)))
            }
        }
    }
}
