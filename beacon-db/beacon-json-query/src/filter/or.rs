use datafusion::{
    arrow::datatypes::Schema,
    execution::SessionState,
    logical_expr::Operator,
    prelude::{lit, Expr},
};

use super::Filter;

#[derive(Debug, Clone, utoipa::ToSchema, serde::Serialize, serde::Deserialize)]
// `Filter` -> `Or` -> `Filter` is a recursive cycle; break it so utoipa's schema
// generation does not inline forever and overflow the stack.
#[schema(no_recursion)]
pub struct Or(pub Vec<Filter>);

impl Or {
    pub fn parse(
        &self,
        session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        let mut exprs = Vec::with_capacity(self.0.len());
        for filter in &self.0 {
            exprs.push(filter.parse(session_state, schema)?);
        }
        Ok(super::balanced_tree(exprs, Operator::Or, lit(false)))
    }
}
