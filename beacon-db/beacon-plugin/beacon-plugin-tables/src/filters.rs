//! Decides which filters can cross to a plugin.
//!
//! The plugin decodes a filter with the DataFusion default functions only. A filter that
//! calls another function, such as a Beacon function, fails to decode in the plugin.

use std::collections::HashSet;
use std::sync::LazyLock;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, Operator};
use datafusion::prelude::SessionContext;

/// The function names of a default DataFusion session.
static DEFAULT_FUNCTIONS: LazyLock<HashSet<String>> = LazyLock::new(|| {
    let state = SessionContext::new().state();
    state
        .scalar_functions()
        .keys()
        .chain(state.aggregate_functions().keys())
        .chain(state.window_functions().keys())
        .cloned()
        .collect()
});

/// True when every function that `expr` calls is a DataFusion default function.
pub(crate) fn pushable(expr: &Expr) -> bool {
    let mut ok = true;
    let _ = expr.apply(|node| {
        let name = match node {
            Expr::ScalarFunction(call) => Some(call.func.name()),
            Expr::AggregateFunction(call) => Some(call.func.name()),
            Expr::WindowFunction(call) => Some(call.fun.name()),
            _ => None,
        };
        if name.is_some_and(|name| !DEFAULT_FUNCTIONS.contains(name)) {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}

/// True when `expr` cannot become true because an input changes to null.
///
/// Beacon can replace a column of an nd batch with nulls after the plugin scan. A
/// plugin that skips data on a filter then sees other values than Beacon. Only a
/// filter of comparisons, arithmetic, casts and `AND`, `OR`, `NOT` is safe: a null
/// input gives null or the same result, never a new true.
pub(crate) fn null_strict(expr: &Expr) -> bool {
    let mut ok = true;
    let _ = expr.apply(|node| {
        let strict = match node {
            Expr::Column(_)
            | Expr::Literal(..)
            | Expr::Alias(_)
            | Expr::Not(_)
            | Expr::Negative(_)
            | Expr::Between(_)
            | Expr::InList(_)
            | Expr::Like(_)
            | Expr::SimilarTo(_)
            | Expr::Cast(_)
            | Expr::TryCast(_) => true,
            Expr::BinaryExpr(binary) => !matches!(
                binary.op,
                Operator::IsDistinctFrom | Operator::IsNotDistinctFrom
            ),
            _ => false,
        };
        if !strict {
            ok = false;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    ok
}

#[cfg(test)]
mod tests {
    use datafusion::logical_expr::{Expr, col, lit, not};
    use datafusion::prelude::coalesce;

    use super::null_strict;

    #[test]
    fn comparisons_and_logic_are_null_strict() {
        let filters = [
            col("a").gt(lit(5)),
            col("a").gt(lit(5)).or(col("b").lt(lit(1))),
            not(col("a").eq(lit(5))),
            col("a").between(lit(1), lit(2)),
            col("a").in_list(vec![lit(1), lit(2)], false),
            col("s").like(lit("x%")),
            (col("a") + lit(1)).gt_eq(col("b")),
        ];
        for filter in filters {
            assert!(null_strict(&filter), "{filter}");
        }
    }

    #[test]
    fn a_filter_that_can_be_true_on_null_is_not_null_strict() {
        let filters = [
            col("a").is_null(),
            col("a").is_not_null(),
            col("a").gt(lit(5)).or(col("b").is_null()),
            not(col("a").is_not_null()),
            Expr::IsNotTrue(Box::new(col("a").gt(lit(5)))),
            coalesce(vec![col("a"), lit(0)]).eq(lit(0)),
            Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
                Box::new(col("a")),
                datafusion::logical_expr::Operator::IsDistinctFrom,
                Box::new(lit(1)),
            )),
        ];
        for filter in filters {
            assert!(!null_strict(&filter), "{filter}");
        }
    }
}
