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
pub enum Neq {
    Number {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "not_eq")]
        #[serde(alias = "not_equal")]
        neq: FilterNumber,
    },
    Timestamp {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "not_eq")]
        #[serde(alias = "not_equal")]
        neq: NaiveDateTime,
    },
    String {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "not_eq")]
        #[serde(alias = "not_equal")]
        neq: String,
    },
}

impl Neq {
    pub fn parse(
        &self,
        _session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        match self {
            Neq::Number { neq, column } => {
                let column_type = get_column_type(schema, column);
                let column = parse_column_name(column);

                match column_type {
                    Some(dtype) => Ok(column.not_eq(try_coerce_number_to_schema(neq, &dtype))),
                    None => Ok(column.not_eq(neq.to_expr())),
                }
            }
            Neq::Timestamp { neq, column } => {
                let column = parse_column_name(column);
                Ok(column.not_eq(timestamp_literal(neq)?))
            }
            Neq::String { neq, column } => {
                let column = parse_column_name(column);
                Ok(column.not_eq(lit(neq)))
            }
        }
    }
}
