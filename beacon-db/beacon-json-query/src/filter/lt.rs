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
pub enum Lt {
    Number {
        #[serde(alias = "for_query_parameter")]
        column: String,
        lt: FilterNumber,
    },
    Timestamp {
        #[serde(alias = "for_query_parameter")]
        column: String,
        lt: NaiveDateTime,
    },
    String {
        #[serde(alias = "for_query_parameter")]
        column: String,
        lt: String,
    },
}

impl Lt {
    pub fn parse(
        &self,
        _session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        match self {
            Lt::Number { lt, column } => {
                let column_type = get_column_type(schema, column);
                let column = parse_column_name(column);

                match column_type {
                    Some(dtype) => Ok(column.lt(try_coerce_number_to_schema(lt, &dtype))),
                    None => Ok(column.lt(lt.to_expr())),
                }
            }
            Lt::Timestamp { lt, column } => {
                let column = parse_column_name(column);
                Ok(column.lt(timestamp_literal(lt)?))
            }
            Lt::String { lt, column } => {
                let column = parse_column_name(column);
                Ok(column.lt(lit(lt)))
            }
        }
    }
}
