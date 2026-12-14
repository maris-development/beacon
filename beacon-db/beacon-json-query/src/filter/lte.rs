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
pub enum Lteq {
    Number {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "max")]
        lt_eq: FilterNumber,
    },
    Timestamp {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "max")]
        lt_eq: NaiveDateTime,
    },
    String {
        #[serde(alias = "for_query_parameter")]
        column: String,
        #[serde(alias = "max")]
        lt_eq: String,
    },
}

impl Lteq {
    pub fn parse(
        &self,
        _session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        match self {
            Lteq::Number { lt_eq, column } => {
                let column_type = get_column_type(schema, column);
                let column = parse_column_name(column);

                match column_type {
                    Some(dtype) => Ok(column.lt_eq(try_coerce_number_to_schema(lt_eq, &dtype))),
                    None => Ok(column.lt_eq(lt_eq.to_expr())),
                }
            }
            Lteq::Timestamp { lt_eq, column } => {
                let column = parse_column_name(column);
                Ok(column.lt_eq(timestamp_literal(lt_eq)?))
            }
            Lteq::String { lt_eq, column } => {
                let column = parse_column_name(column);
                Ok(column.lt_eq(lit(lt_eq)))
            }
        }
    }
}
