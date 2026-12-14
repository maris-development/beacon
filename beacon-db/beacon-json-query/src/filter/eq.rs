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
pub enum Eq {
    Number {
        #[serde(alias = "for_query_parameter")]
        column: String,
        eq: FilterNumber,
    },
    Timestamp {
        #[serde(alias = "for_query_parameter")]
        column: String,
        eq: NaiveDateTime,
    },
    String {
        #[serde(alias = "for_query_parameter")]
        column: String,
        eq: String,
    },
}

impl Eq {
    pub fn parse(
        &self,
        _session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        match self {
            Eq::Number { eq, column } => {
                let column_type = get_column_type(schema, column);
                let column = parse_column_name(column);

                match column_type {
                    Some(dtype) => Ok(column.eq(try_coerce_number_to_schema(eq, &dtype))),
                    None => Ok(column.eq(eq.to_expr())),
                }
            }
            Eq::Timestamp { eq, column } => {
                let column = parse_column_name(column);
                Ok(column.eq(timestamp_literal(eq)?))
            }
            Eq::String { eq, column } => {
                let column = parse_column_name(column);
                Ok(column.eq(lit(eq)))
            }
        }
    }
}
