//! Compiler that turns a JSON [`QueryBody`] into a DataFusion `LogicalPlan`.
//!
//! SQL-form client queries are not handled here — they go straight to the SQL
//! path of the runtime in `beacon-core`; only the JSON form is "compiled".

use datafusion::{
    arrow::datatypes::{Field, Schema},
    common::{
        tree_node::{Transformed, TransformedResult, TreeNode},
        DFSchema,
    },
    execution::SessionState,
    logical_expr::{ExprSchemable, LogicalPlan, Operator},
    prelude::{lit, Expr, SessionContext},
};

use crate::{QueryBody, Select};

/// The settings of the runtime that change how a JSON query compiles.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonQueryOptions {
    /// The table a query without a `from` reads.
    pub default_table: String,
    /// Whether the compiler pushes the selected columns into the scan.
    pub enable_pushdown_projection: bool,
}

impl Default for JsonQueryOptions {
    fn default() -> Self {
        Self {
            default_table: "default".to_string(),
            enable_pushdown_projection: true,
        }
    }
}

/// Compile a JSON query body into a DataFusion `LogicalPlan`.
pub async fn compile_json_query(
    mut query_body: QueryBody,
    session: &SessionContext,
    options: &JsonQueryOptions,
) -> anyhow::Result<LogicalPlan> {
    let enable_pushdown_projection = options.enable_pushdown_projection;
    let from = match query_body.from.take() {
        Some(from) => from,
        None => crate::from::From::Table(options.default_table.clone()),
    };

    let mut filters: Vec<_> = query_body.filter.take().into_iter().collect();
    if let Some(legacy) = query_body.filters.take() {
        filters.extend(legacy);
    }
    crate::filter::check_filter_terms(&filters)?;

    let session_state = session.state();

    let mut filter_columns = vec![];
    for filter in &filters {
        filter.collect_columns(&mut filter_columns);
    }
    let aliases = filter_aliases(&query_body.select, &filter_columns, &session_state)?;

    let mut builder = if enable_pushdown_projection {
        let all_columns = pushdown_columns(&query_body, filter_columns, &aliases);
        from.init_builder(session, Some(&all_columns)).await?
    } else {
        from.init_builder(session, None).await?
    };

    // Filter before the projection, so the filter sees every source column and every alias.
    // One balanced conjunction keeps the plan and the expression shallow.
    let df_schema = builder.schema().clone();
    let schema = filter_schema(&df_schema, &aliases)?;
    let mut predicates = Vec::with_capacity(filters.len());
    for filter in &filters {
        predicates.push(resolve_aliases(
            filter.parse(&session_state, &schema)?,
            &aliases,
        )?);
    }
    if !predicates.is_empty() {
        builder = builder.filter(crate::filter::balanced_tree(
            predicates,
            Operator::And,
            lit(true),
        ))?;
    }

    let select_exprs = query_body
        .select
        .iter()
        .map(|s| s.to_expr(&session.state()))
        .collect::<anyhow::Result<Vec<_>>>()?;

    if let Some(distinct) = query_body.distinct {
        // The distinct reads the source columns and selects its own output, so it runs before
        // the top-level select, which is optional here.
        let on_exprs = distinct
            .on
            .iter()
            .map(|s| s.to_expr(&session.state()))
            .collect::<anyhow::Result<Vec<_>>>()?;

        let distinct_exprs = distinct
            .select
            .iter()
            .map(|s| s.to_expr(&session.state()))
            .collect::<anyhow::Result<Vec<_>>>()?;

        builder = builder.distinct_on(on_exprs, distinct_exprs, None)?;
        if !select_exprs.is_empty() {
            builder = builder.project(select_exprs)?;
        }
    } else {
        builder = builder.project(select_exprs)?;
    }

    // Sort last, so the rows come out in the requested order.
    if let Some(sort_by) = query_body.sort_by {
        builder = builder.sort(sort_by.iter().map(|s| s.to_expr()))?;
    }

    let offset = query_body.offset.unwrap_or(0);
    builder = builder.limit(offset, query_body.limit)?;

    let plan = builder.build()?;
    Ok(plan)
}

/// The source columns that the scan must keep when the compiler pushes the projection down.
fn pushdown_columns(
    query_body: &QueryBody,
    filter_columns: Vec<String>,
    aliases: &[(String, Expr)],
) -> Vec<String> {
    let mut all_columns = vec![];
    for select in &query_body.select {
        select.collect_columns(&mut all_columns);
    }
    // A filter, a distinct and a sort can read a column that the select leaves out.
    // The select already collects the columns behind an alias.
    for column in filter_columns {
        if !is_alias(aliases, &column) {
            all_columns.push(column);
        }
    }
    if let Some(distinct) = &query_body.distinct {
        for select in distinct.on.iter().chain(&distinct.select) {
            select.collect_columns(&mut all_columns);
        }
    }
    if let Some(sort_by) = &query_body.sort_by {
        for sort in sort_by {
            let column = sort.column();
            if !is_alias(aliases, column) && !all_columns.contains(&column.to_string()) {
                all_columns.push(column.to_string());
            }
        }
    }
    all_columns
}

fn is_alias(aliases: &[(String, Expr)], column: &str) -> bool {
    for (alias, _) in aliases {
        if alias == column {
            return true;
        }
    }
    false
}

/// The select aliases that a filter names, each with the unaliased expression it stands for.
///
/// Only the aliases a filter names are planned here, so a query with no alias filter
/// keeps its select as it is.
fn filter_aliases(
    select: &[Select],
    filter_columns: &[String],
    session_state: &SessionState,
) -> anyhow::Result<Vec<(String, Expr)>> {
    let mut aliases: Vec<(String, Expr)> = vec![];
    for item in select {
        let alias = match item {
            Select::Column { alias, .. }
            | Select::Function { alias, .. }
            | Select::Literal { alias, .. } => alias,
            Select::ColumnName(_) => &None,
        };
        let Some(alias) = alias else { continue };
        if !filter_columns.contains(alias) || aliases.iter().any(|(name, _)| name == alias) {
            continue;
        }
        if let Expr::Alias(aliased) = item.to_expr(session_state)? {
            aliases.push((aliased.name, *aliased.expr));
        }
    }
    Ok(aliases)
}

/// The schema a filter reads: the source columns plus the aliases, typed by their expressions.
///
/// An alias replaces a source column of the same name.
fn filter_schema(source: &DFSchema, aliases: &[(String, Expr)]) -> anyhow::Result<Schema> {
    let mut fields: Vec<Field> = source
        .fields()
        .iter()
        .filter(|field| !aliases.iter().any(|(alias, _)| alias == field.name()))
        .map(|field| field.as_ref().clone())
        .collect();
    for (alias, expr) in aliases {
        fields.push(Field::new(alias, expr.get_type(source)?, true));
    }
    Ok(Schema::new(fields))
}

/// Replaces each column reference to an alias with the expression behind the alias.
fn resolve_aliases(predicate: Expr, aliases: &[(String, Expr)]) -> anyhow::Result<Expr> {
    if aliases.is_empty() {
        return Ok(predicate);
    }
    // A bottom-up pass does not visit a substituted expression again.
    let resolved = predicate
        .transform_up(|expr| {
            if let Expr::Column(column) = &expr {
                let target = aliases
                    .iter()
                    .find(|(alias, _)| column.relation.is_none() && *alias == column.name);
                if let Some((_, base)) = target {
                    return Ok(Transformed::yes(base.clone()));
                }
            }
            Ok(Transformed::no(expr))
        })
        .data()?;
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use datafusion::arrow::array::{Float64Array, Int32Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use serde_json::json;

    fn session() -> SessionContext {
        let schema = Arc::new(Schema::new(vec![
            Field::new("depth", DataType::Int32, true),
            Field::new("temperature", DataType::Float64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![0, 5, 20])),
                Arc::new(Float64Array::from(vec![10.0, 12.5, 4.0])),
                Arc::new(StringArray::from(vec!["a", "b", "b"])),
            ],
        )
        .unwrap();
        let session = SessionContext::new();
        session
            .register_table(
                "t",
                Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
            )
            .unwrap();
        session
    }

    async fn plan(session: &SessionContext, body: serde_json::Value) -> LogicalPlan {
        let body: QueryBody = serde_json::from_value(body).expect("body should deserialize");
        compile_json_query(body, session, &JsonQueryOptions::default())
            .await
            .expect("query should compile")
    }

    /// The `depth` values of the result, which has `depth` (or its alias) as its first column.
    async fn depths(body: serde_json::Value) -> Vec<i32> {
        let session = session();
        let plan = plan(&session, body).await;
        let batches = session
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .expect("expected Int32")
                    .clone();
                column.into_iter().flatten().collect::<Vec<_>>()
            })
            .collect()
    }

    #[tokio::test]
    async fn a_filter_can_name_a_column_alias() {
        let rows = depths(json!({
            "select": [{"column": "depth", "alias": "DEPTH"}],
            "from": "t",
            "filters": [
                {"column": "DEPTH", "gt_eq": 0, "lt_eq": 10},
                {"is_not_null": {"column": "DEPTH"}}
            ],
            "sort_by": [{"Asc": "DEPTH"}]
        }))
        .await;
        assert_eq!(rows, vec![0, 5]);
    }

    /// The number literal takes the type of the column behind the alias, so the filter does
    /// not cast the column.
    #[tokio::test]
    async fn an_alias_filter_coerces_to_the_base_column_type() {
        let session = session();
        let plan = plan(
            &session,
            json!({
                "select": [{"column": "depth", "alias": "DEPTH"}],
                "from": "t",
                "filter": {"column": "DEPTH", "gt": 3}
            }),
        )
        .await;
        let display = plan.display_indent().to_string();
        assert!(display.contains("t.depth > Int32(3)"), "{display}");
    }

    #[tokio::test]
    async fn a_filter_can_name_a_function_alias() {
        let rows = depths(json!({
            "select": ["depth", {"function": "upper", "args": ["name"], "alias": "NAME"}],
            "from": "t",
            "filter": {"column": "NAME", "eq": "B"},
            "sort_by": [{"Asc": "depth"}]
        }))
        .await;
        assert_eq!(rows, vec![5, 20]);
    }

    /// An alias with the name of a source column hides that column from the filter.
    #[tokio::test]
    async fn an_alias_wins_over_a_source_column_of_the_same_name() {
        let rows = depths(json!({
            "select": [{"column": "depth", "alias": "temperature"}],
            "from": "t",
            "filter": {"column": "temperature", "gt": 6}
        }))
        .await;
        assert_eq!(
            rows,
            vec![20],
            "the filter reads depth, not the source temperature"
        );
    }

    fn depth_filters(count: usize) -> Vec<serde_json::Value> {
        let mut filters = vec![];
        for _ in 0..count {
            filters.push(json!({"column": "depth", "gt_eq": 0}));
        }
        filters
    }

    async fn compile_error(body: serde_json::Value) -> String {
        let body: QueryBody = serde_json::from_value(body).expect("body should deserialize");
        compile_json_query(body, &session(), &JsonQueryOptions::default())
            .await
            .expect_err("the query must be refused")
            .to_string()
    }

    /// A flat list past the term limit is refused before DataFusion plans it.
    #[tokio::test]
    async fn a_filter_list_past_the_term_limit_is_refused() {
        let error = compile_error(json!({
            "select": ["depth"],
            "from": "t",
            "filter": {"and": depth_filters(5000)}
        }))
        .await;
        assert!(error.contains("limit"), "{error}");

        let error = compile_error(json!({
            "select": ["depth"],
            "from": "t",
            "filters": depth_filters(crate::filter::MAX_FILTER_TERMS + 1)
        }))
        .await;
        assert!(error.contains("limit"), "{error}");
    }

    /// A query at the term limit plans and runs on a server thread (16 MiB stack).
    #[test]
    fn a_filter_list_at_the_term_limit_runs_on_a_server_thread() {
        let worker = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn(run_filter_list_at_the_limit)
            .unwrap();
        assert_eq!(worker.join().unwrap(), vec![0, 5, 20]);
    }

    fn run_filter_list_at_the_limit() -> Vec<i32> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(depths(json!({
            "select": ["depth"],
            "from": "t",
            "filters": depth_filters(crate::filter::MAX_FILTER_TERMS),
            "sort_by": [{"Asc": "depth"}]
        })))
    }

    /// The legacy `filters` list becomes one filter node, not a chain of nodes.
    #[tokio::test]
    async fn a_legacy_filter_list_runs_as_one_filter() {
        let session = session();
        let plan = plan(
            &session,
            json!({"select": ["depth"], "from": "t", "filters": depth_filters(200)}),
        )
        .await;
        let display = plan.display_indent().to_string();
        assert_eq!(display.matches("Filter:").count(), 1, "{display}");

        let rows = depths(json!({
            "select": ["depth"],
            "from": "t",
            "filters": depth_filters(200),
            "sort_by": [{"Asc": "depth"}]
        }))
        .await;
        assert_eq!(rows, vec![0, 5, 20]);
    }

    /// The scan keeps a sort column that the select leaves out.
    #[test]
    fn pushdown_columns_keep_the_sort_columns() {
        let body: QueryBody = serde_json::from_value(json!({
            "select": ["depth"],
            "from": "t",
            "sort_by": [{"Desc": "temperature"}, {"Asc": "depth"}]
        }))
        .unwrap();
        assert_eq!(
            pushdown_columns(&body, vec![], &[]),
            vec!["depth".to_string(), "temperature".to_string()]
        );
    }

    #[tokio::test]
    async fn a_filter_can_still_name_an_unselected_source_column() {
        let rows = depths(json!({
            "select": [{"column": "depth", "alias": "DEPTH"}],
            "from": "t",
            "filter": {"column": "temperature", "lt": 5}
        }))
        .await;
        assert_eq!(rows, vec![20]);
    }
}
