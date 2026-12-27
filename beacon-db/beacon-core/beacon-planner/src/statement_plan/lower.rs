//! Lowering of parsed DataFusion statements into logical plans.
//!
//! Most statements are DataFusion-standard `LogicalPlan` nodes that the custom
//! [`BeaconQueryPlanner`](super::query_planner::BeaconQueryPlanner) turns into
//! beacon execution plans directly. Only a few are rewritten here:
//!
//! - `ALTER TABLE` — DataFusion cannot plan it, so it is built from the AST.
//! - `COMMENT ON` — the same: DataFusion parses it but cannot plan it.
//! - `DELETE`/`UPDATE` — lowered to a copy-on-write [`ReplaceTableContentsNode`].
//!   This must happen *before* optimization: the surviving/updated rows are
//!   derived from the predicate, which the optimizer may otherwise push into the
//!   table scan, changing the plan's shape.
//! - `EXPLAIN` of a statement that is not a query — Beacon plans the inner statement.
//! - `COPY` — only its output path is rewritten into the datasets object store.
//! - `CREATE TABLE` / `CREATE EXTERNAL TABLE` — the node gets the full statement
//!   text, which Beacon stores with the table.
//! - `SHOW CREATE TABLE` / `SHOW CREATE VIEW` — reads only the named table.
//! - `SHOW TABLES` / `SHOW CATALOGS` — reads the names of one catalog, see [`super::show`].
//! - `DESCRIBE <table>` / `DESCRIBE <query>` — the node keeps the described read
//!   as its input, so a plan validator checks it as a `SELECT`.
//! - `CREATE FUNCTION` / `DROP FUNCTION` / `SHOW CREATE FUNCTION` — SQL macro
//!   functions, see [`super::functions`].
//!
//! Everything else passes through unchanged.

use std::sync::Arc;

use beacon_datafusion_ext::listing_factory::ListingFactory;
use datafusion::{
    common::DFSchema,
    datasource::provider_as_source,
    logical_expr::{
        dml::CopyTo, not, when, DdlStatement, DmlStatement, DropFunction, Expr, Extension, Filter,
        LogicalPlan, LogicalPlanBuilder, Statement, WriteOp,
    },
    prelude::{lit, SessionContext},
    sql::{
        parser::Statement as DFStatement,
        planner::{object_name_to_table_reference, IdentNormalizer},
        sqlparser::ast::{
            CommentObject, DescribeAlias, Ident, ObjectName, ShowCreateObject,
            Statement as SqlAstStatement,
        },
    },
};

use super::alter_table::alter_table_plan;
use super::explain::{explain_plan, needs_beacon_plan};
use super::logical::{
    CommentOnNode, CommentTarget, CreateFunctionNode,
    CreateManagedTableNode, DescribeNode, Mutation, ReplaceTableContentsNode,
    ShowCreateFunctionNode, ShowCreateTableNode,
};

/// Render a DataFusion `Expr` back to a SQL string (best-effort). Used to derive
/// native Lance `DELETE`/`UPDATE` predicates and `SET` values; `None` if the
/// expression cannot be unparsed, in which case the caller falls back to the
/// copy-on-write path.
///
/// Column references are stripped of their table qualifier first: Lance parses
/// the predicate/value against the dataset schema, which has bare field names
/// (`id`), so a qualified `t.id` would not resolve.
fn unparse_expr(expr: &Expr) -> Option<String> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::common::Column;

    let unqualified = expr
        .clone()
        .transform(|e| {
            Ok(match e {
                Expr::Column(c) => Transformed::yes(Expr::Column(Column::new_unqualified(c.name))),
                other => Transformed::no(other),
            })
        })
        .ok()?
        .data;

    // Emit bare (unquoted) identifiers: `name = 'b'`, not `"name" = 'b'`. Lance's
    // predicate parser mis-evaluates a predicate that mixes a double-quoted
    // identifier with a single-quoted string literal (it matches zero rows),
    // whereas the bare form parses correctly. Column names are already simple
    // (dataset fields), so dropping the quotes is safe here.
    let dialect = datafusion::sql::unparser::dialect::CustomDialectBuilder::new().build();
    datafusion::sql::unparser::Unparser::new(&dialect)
        .expr_to_sql(&unqualified)
        .ok()
        .map(|ast| ast.to_string())
}

/// Apply DataFusion type coercion to `expr` against `schema`, then unparse it
/// with [`unparse_expr`]. Lance does not cast a string literal to a temporal
/// column type, so `time = '2024-09-02T11:00:00'` must reach it as
/// `time = CAST('2024-09-02T11:00:00' AS TIMESTAMP)`. `None` if either step fails.
fn coerce_and_unparse(expr: &Expr, schema: &DFSchema) -> Option<String> {
    use datafusion::common::tree_node::TreeNode;
    use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;

    let coerced = expr
        .clone()
        .rewrite(&mut TypeCoercionRewriter::new(schema))
        .ok()?
        .data;
    unparse_expr(&coerced)
}

/// Lower a parsed DataFusion statement to a logical plan. Permission checks are
/// applied later by `validate_query_plan`, once the plan is fully lowered.
pub async fn lower_df_statement(
    session_ctx: &Arc<SessionContext>,
    statement: datafusion::sql::parser::Statement,
) -> anyhow::Result<LogicalPlan> {
    let mut statement = match statement {
        DFStatement::Explain(explain) if needs_beacon_plan(&explain.statement) => {
            // The box ends the recursion of the future type.
            let inner = Box::pin(lower_df_statement(session_ctx, *explain.statement)).await?;
            return explain_plan(session_ctx, explain.options, inner).await;
        }
        other => other,
    };
    if let DFStatement::Statement(sql_stmt) = &statement {
        match sql_stmt.as_ref() {
            // DataFusion has no `ALTER TABLE` planning, so build the node from the AST.
            SqlAstStatement::AlterTable(alter) => {
                return alter_table_plan(&alter.name, &alter.operations);
            }
            // DataFusion answers from `information_schema.views`, which opens every table.
            SqlAstStatement::ShowCreate {
                obj_type: ShowCreateObject::Table | ShowCreateObject::View,
                obj_name,
            } => {
                let normalize = session_ctx
                    .state()
                    .config()
                    .options()
                    .sql_parser
                    .enable_ident_normalization;
                let table = object_name_to_table_reference(obj_name.clone(), normalize)?;
                return Ok(extension(Arc::new(ShowCreateTableNode { table })));
            }
            // DataFusion plans the body without the arguments, so the node keeps the text.
            SqlAstStatement::CreateFunction(_) => {
                return Ok(extension(Arc::new(CreateFunctionNode {
                    definition: sql_stmt.to_string(),
                })));
            }
            SqlAstStatement::DropFunction(drop) => {
                let [desc] = drop.func_desc.as_slice() else {
                    anyhow::bail!("DROP FUNCTION drops one function at a time");
                };
                return Ok(LogicalPlan::Ddl(DdlStatement::DropFunction(DropFunction {
                    name: function_name(session_ctx, &desc.name)?,
                    if_exists: drop.if_exists,
                    schema: Arc::new(DFSchema::empty()),
                })));
            }
            SqlAstStatement::ShowCreate {
                obj_type: ShowCreateObject::Function,
                obj_name,
            } => {
                let name = function_name(session_ctx, obj_name)?;
                return Ok(extension(Arc::new(ShowCreateFunctionNode { name })));
            }
            // DataFusion lists the tables of each catalog, and takes no `FROM`.
            SqlAstStatement::ShowTables {
                terse: false,
                history: false,
                extended: false,
                full: false,
                external: false,
                show_options,
            } => return super::show::show_tables(session_ctx, show_options).await,
            SqlAstStatement::ShowCatalogs {
                terse: false,
                history: false,
                show_options,
            } => return super::show::show_catalogs(session_ctx, show_options),
            // DataFusion parses `COMMENT ON` but cannot plan it.
            SqlAstStatement::Comment {
                object_type,
                object_name,
                comment,
                if_exists,
            } => {
                let target = comment_target(session_ctx, object_type, object_name)?;
                return Ok(extension(Arc::new(CommentOnNode {
                    target,
                    comment: comment.clone(),
                    if_exists: *if_exists,
                })));
            }
            // DataFusion keeps only a schema, so a plan validator sees no read to check.
            SqlAstStatement::ExplainTable {
                describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
                table_name,
                ..
            } => {
                let normalize = session_ctx
                    .state()
                    .config()
                    .options()
                    .sql_parser
                    .enable_ident_normalization;
                let table = object_name_to_table_reference(table_name.clone(), normalize)?;
                let provider = session_ctx.table_provider(table.clone()).await?;
                let scan =
                    LogicalPlanBuilder::scan(table, provider_as_source(provider), None)?.build()?;
                return Ok(extension(Arc::new(DescribeNode::new(scan))));
            }
            SqlAstStatement::Explain {
                describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
                statement: described,
                ..
            } if matches!(described.as_ref(), SqlAstStatement::Query(_)) => {
                let query = DFStatement::Statement(described.clone());
                let read = session_ctx.state().statement_to_plan(query).await?;
                return Ok(extension(Arc::new(DescribeNode::new(read))));
            }
            _ => {}
        }
    }

    let definition = statement_definition(&statement);
    let state = session_ctx.state();
    let factory = state.config().get_extension::<ListingFactory>();
    let name = hide_new_table_name(&mut statement);
    let mut plan = state.statement_to_plan(statement).await?;
    if let Some(name) = name {
        let normalize = state.config_options().sql_parser.enable_ident_normalization;
        let name = object_name_to_table_reference(name, normalize)?;
        match &mut plan {
            LogicalPlan::Ddl(DdlStatement::CreateExternalTable(create)) => create.name = name,
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create)) => create.name = name,
            other => anyhow::bail!("unexpected plan for a CREATE TABLE: {}", other.display()),
        }
    }
    refuse_nested_describe(&plan)?;
    refuse_default_catalog_change(&plan)?;
    rewrite_logical_plan(attach_definition(plan, definition), factory.as_deref())
}

/// Refuses `SET` and `RESET` of the default catalog.
///
/// `DETACH`, the grants and the short table names depend on a default catalog that stays the same.
fn refuse_default_catalog_change(plan: &LogicalPlan) -> anyhow::Result<()> {
    let variable = match plan {
        LogicalPlan::Statement(Statement::SetVariable(set)) => &set.variable,
        LogicalPlan::Statement(Statement::ResetVariable(reset)) => &reset.variable,
        _ => return Ok(()),
    };
    // DataFusion ignores the text after a complete key, so `default_catalog.x` sets the same value.
    let variable = format!("{}.", variable.to_ascii_lowercase());
    anyhow::ensure!(
        !variable.starts_with("datafusion.catalog.default_catalog."),
        "the default catalog cannot be changed"
    );
    Ok(())
}

/// Refuses a `DESCRIBE` inside another statement, such as `EXPLAIN DESCRIBE t`.
///
/// DataFusion plans it to a node that keeps no read, so a plan validator cannot
/// check it. A top-level `DESCRIBE` never gets here: it lowers to a Beacon node.
fn refuse_nested_describe(plan: &LogicalPlan) -> anyhow::Result<()> {
    use datafusion::common::tree_node::TreeNodeRecursion;

    let mut nested = false;
    plan.apply_with_subqueries(|node| {
        nested = matches!(node, LogicalPlan::DescribeTable(_));
        Ok(if nested {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    anyhow::ensure!(
        !nested,
        "DESCRIBE is not supported inside another statement; \
         use DESCRIBE <table> or DESCRIBE <query> as the statement"
    );
    Ok(())
}

/// The name of a function, normalized as the planner normalizes function calls.
fn function_name(session_ctx: &SessionContext, name: &ObjectName) -> anyhow::Result<String> {
    let [part] = name.0.as_slice() else {
        anyhow::bail!("function name '{name}' must not have a schema");
    };
    let ident = part
        .as_ident()
        .ok_or_else(|| anyhow::anyhow!("invalid function name '{name}'"))?;
    let normalize = session_ctx
        .state()
        .config()
        .options()
        .sql_parser
        .enable_ident_normalization;
    Ok(IdentNormalizer::new(normalize).normalize(ident.clone()))
}

/// Takes the name out of a `CREATE TABLE` or `CREATE EXTERNAL TABLE`, and puts a placeholder there.
///
/// DataFusion loads each table that a statement names. The load of the table that has the name now
/// can fail, but the catalog must decide what happens with it.
fn hide_new_table_name(statement: &mut DFStatement) -> Option<ObjectName> {
    let name = match statement {
        DFStatement::CreateExternalTable(create) => &mut create.name,
        DFStatement::Statement(statement) => match statement.as_mut() {
            SqlAstStatement::CreateTable(create) => &mut create.name,
            _ => return None,
        },
        _ => return None,
    };
    let placeholder = ObjectName::from(vec![Ident::new("__beacon_new_table")]);
    Some(std::mem::replace(name, placeholder))
}

/// The statement text to store with a table that `statement` creates, or `None`.
fn statement_definition(statement: &DFStatement) -> Option<String> {
    match statement {
        DFStatement::CreateExternalTable(create) => {
            Some(super::definition::render_create_external_table(create))
        }
        DFStatement::Statement(sql_stmt)
            if matches!(sql_stmt.as_ref(), SqlAstStatement::CreateTable(_)) =>
        {
            Some(sql_stmt.to_string())
        }
        _ => None,
    }
}

/// Put `definition` on the create node of `plan`. `CREATE TABLE` becomes a
/// [`CreateManagedTableNode`], because the DataFusion node has no text field.
fn attach_definition(plan: LogicalPlan, definition: Option<String>) -> LogicalPlan {
    match plan {
        LogicalPlan::Ddl(DdlStatement::CreateExternalTable(mut create)) => {
            if definition.is_some() {
                create.definition = definition;
            }
            LogicalPlan::Ddl(DdlStatement::CreateExternalTable(create))
        }
        LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(create)) => {
            let is_ctas = !matches!(create.input.as_ref(), LogicalPlan::EmptyRelation(_));
            extension(Arc::new(CreateManagedTableNode {
                name: create.name,
                if_not_exists: create.if_not_exists,
                is_ctas,
                input: Arc::unwrap_or_clone(create.input),
                definition,
            }))
        }
        other => other,
    }
}

/// Rewrite only the statements the planner cannot handle from their standard
/// form (copy-on-write `DELETE`/`UPDATE`, and `COPY`'s output path); pass
/// everything else (DDL, `INSERT`, `SELECT`, ...) through unchanged.
fn rewrite_logical_plan(
    plan: LogicalPlan,
    factory: Option<&ListingFactory>,
) -> anyhow::Result<LogicalPlan> {
    match plan {
        LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::Delete) => delete_plan(dml),
        LogicalPlan::Dml(dml) if matches!(dml.op, WriteOp::Update) => update_plan(dml),
        LogicalPlan::Copy(copy) => rewrite_copy(copy, factory),
        other => Ok(other),
    }
}

fn extension(node: Arc<dyn datafusion::logical_expr::UserDefinedLogicalNode>) -> LogicalPlan {
    LogicalPlan::Extension(Extension { node })
}

/// The table, column or function that a `COMMENT ON` statement names. Names keep their case.
fn comment_target(
    session_ctx: &SessionContext,
    object_type: &CommentObject,
    name: &ObjectName,
) -> anyhow::Result<CommentTarget> {
    match object_type {
        CommentObject::Function => Ok(CommentTarget::Function(function_name(session_ctx, name)?)),
        // Views take `COMMENT ON TABLE` too: the parser has no `COMMENT ON VIEW`.
        CommentObject::Table => Ok(CommentTarget::Table(
            crate::table_name::object_name_table_reference(name),
        )),
        CommentObject::Column => {
            let mut parts = name.0.clone();
            anyhow::ensure!(
                parts.len() >= 2,
                "COMMENT ON COLUMN needs <table>.<column>, but got '{name}'"
            );
            let column = parts.pop().expect("at least two parts");
            let column = match column.as_ident() {
                Some(ident) => ident.value.clone(),
                None => column.to_string(),
            };
            Ok(CommentTarget::Column {
                table: crate::table_name::object_name_table_reference(&ObjectName(parts)),
                column,
            })
        }
        other => anyhow::bail!(
            "COMMENT ON {other} is not supported; use COMMENT ON TABLE, COLUMN or FUNCTION"
        ),
    }
}

/// `DELETE FROM t [WHERE p]`: the surviving rows are `NOT p` (or none when there
/// is no `WHERE`), and they replace the table's contents.
fn delete_plan(dml: DmlStatement) -> anyhow::Result<LogicalPlan> {
    let (keep_plan, predicate) = match dml.input.as_ref() {
        LogicalPlan::Filter(filter) => {
            let keep = Filter::try_new(not(filter.predicate.clone()), filter.input.clone())?;
            (
                LogicalPlan::Filter(keep),
                Some((filter.predicate.clone(), filter.input.schema().clone())),
            )
        }
        scan @ LogicalPlan::TableScan(_) => {
            // No WHERE clause: delete every row -> keep nothing.
            let keep = Filter::try_new(lit(false), Arc::new(scan.clone()))?;
            (LogicalPlan::Filter(keep), None)
        }
        other => {
            return Err(anyhow::anyhow!(
                "Unsupported DELETE plan shape: {}",
                other.display()
            ));
        }
    };

    // Native delete spec (best-effort). A WHERE whose predicate cannot be
    // unparsed yields `None` -> copy-on-write (never a native delete-all).
    let mutation = match &predicate {
        Some((expr, schema)) => coerce_and_unparse(expr, schema).map(|sql| Mutation::Delete {
            predicate: Some(sql),
        }),
        None => Some(Mutation::Delete { predicate: None }),
    };

    Ok(replace_contents_plan(dml.table_name, keep_plan, mutation))
}

/// `UPDATE t SET col = expr [WHERE p]`: rebuild the full post-update table as a
/// single `CASE WHEN p THEN <new> ELSE <old> END` projection over the unfiltered
/// scan, which then replaces the table's contents.
fn update_plan(dml: DmlStatement) -> anyhow::Result<LogicalPlan> {
    let LogicalPlan::Projection(projection) = dml.input.as_ref() else {
        return Err(anyhow::anyhow!(
            "Unsupported UPDATE plan shape: {}",
            dml.input.display()
        ));
    };

    let new_contents = match projection.input.as_ref() {
        LogicalPlan::Filter(filter) => {
            let scan = filter.input.as_ref();
            // Positional column mapping assumes the scan's columns are exactly
            // the table's columns (no FROM/join).
            if projection.expr.len() != scan.schema().fields().len() {
                return Err(anyhow::anyhow!("UPDATE ... FROM / joins are not supported"));
            }
            let scan_cols = scan.schema().columns();
            let predicate = &filter.predicate;

            let case_exprs = projection
                .expr
                .iter()
                .enumerate()
                .map(|(i, expr)| {
                    let name = projection.schema.field(i).name().clone();
                    let new_value = expr.clone().unalias();
                    let old_value = Expr::Column(scan_cols[i].clone());
                    Ok(when(predicate.clone(), new_value)
                        .otherwise(old_value)?
                        .alias(name))
                })
                .collect::<anyhow::Result<Vec<_>>>()?;

            LogicalPlanBuilder::from(scan.clone())
                .project(case_exprs)?
                .build()?
        }
        // No WHERE clause: the projection already covers every row.
        _ => dml.input.as_ref().clone(),
    };

    let mutation = update_mutation(projection);
    Ok(replace_contents_plan(
        dml.table_name,
        new_contents,
        mutation,
    ))
}

/// Derive a native `UPDATE` spec from the planned projection (best-effort):
/// the changed columns become `SET` assignments and the filter becomes the
/// `WHERE`. Returns `None` (→ copy-on-write) if the shape is unexpected or any
/// expression cannot be unparsed.
fn update_mutation(projection: &datafusion::logical_expr::Projection) -> Option<Mutation> {
    let (scan, predicate) = match projection.input.as_ref() {
        LogicalPlan::Filter(filter) => (filter.input.as_ref(), Some(filter.predicate.clone())),
        scan => (scan, None),
    };
    if projection.expr.len() != scan.schema().fields().len() {
        return None;
    }
    let scan_cols = scan.schema().columns();

    let mut assignments = Vec::new();
    for (i, expr) in projection.expr.iter().enumerate() {
        let new_value = expr.clone().unalias();
        // Unchanged columns project the column through unchanged; skip those.
        if new_value == Expr::Column(scan_cols[i].clone()) {
            continue;
        }
        let name = projection.schema.field(i).name().clone();
        assignments.push((name, coerce_and_unparse(&new_value, scan.schema())?));
    }

    let predicate = match predicate {
        Some(expr) => Some(coerce_and_unparse(&expr, scan.schema())?),
        None => None,
    };
    Some(Mutation::Update {
        predicate,
        assignments,
    })
}

fn replace_contents_plan(
    table: datafusion::common::TableReference,
    input: LogicalPlan,
    mutation: Option<Mutation>,
) -> LogicalPlan {
    extension(Arc::new(ReplaceTableContentsNode {
        table,
        input,
        mutation,
    }))
}

/// `COPY ... TO` stays a standard DataFusion node (which it can plan + execute);
/// only the output path is rewritten, see [`ListingFactory::copy_target`].
fn rewrite_copy(mut copy: CopyTo, factory: Option<&ListingFactory>) -> anyhow::Result<LogicalPlan> {
    if let Some(factory) = factory {
        copy.output_url = factory.copy_target(&copy.output_url)?;
    }
    Ok(LogicalPlan::Copy(copy))
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::Arc as StdArc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::datasource::MemTable;
    use datafusion::prelude::col;

    use super::super::logical::ReplaceTableContentsNode;

    /// A session with a single `t(id BIGINT, name VARCHAR)` table, enough to plan
    /// the `DELETE`/`UPDATE` statements this module rewrites.
    fn session() -> SessionContext {
        let schema = StdArc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let ctx = SessionContext::new();
        ctx.register_table("t", StdArc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()))
            .unwrap();
        let ts_schema = StdArc::new(Schema::new(vec![
            Field::new(
                "time",
                DataType::Timestamp(arrow::datatypes::TimeUnit::Nanosecond, None),
                true,
            ),
            Field::new("v", DataType::Int32, true),
        ]));
        ctx.register_table(
            "ts",
            StdArc::new(MemTable::try_new(ts_schema, vec![vec![]]).unwrap()),
        )
        .unwrap();
        ctx
    }

    /// Plan `sql` and run it through the lowering rewrite, returning the resulting
    /// `ReplaceTableContentsNode` (every `DELETE`/`UPDATE` lowers to one).
    async fn replace_node(sql: &str) -> (LogicalPlan, Option<Mutation>) {
        let plan = session().state().create_logical_plan(sql).await.unwrap();
        let lowered = rewrite_logical_plan(plan, None).expect("statement should lower");
        let LogicalPlan::Extension(extension) = lowered else {
            panic!("`{sql}` did not lower to an extension node");
        };
        let node = extension
            .node
            .as_any()
            .downcast_ref::<ReplaceTableContentsNode>()
            .expect("expected a ReplaceTableContents node");
        (node.input.clone(), node.mutation.clone())
    }

    /// Lance parses the derived predicate against the *dataset* schema, whose
    /// fields are unqualified and unquoted. A qualified `t.id` would not resolve,
    /// and a double-quoted identifier makes Lance's parser match zero rows, so the
    /// unparsed SQL must be bare on both counts.
    #[test]
    fn unparsed_predicates_are_unqualified_and_unquoted() {
        let qualified = col("t.name").eq(lit("b"));
        assert_eq!(unparse_expr(&qualified).as_deref(), Some("(name = 'b')"));

        let compound = col("t.id").gt(lit(1i64)).and(col("t.name").is_not_null());
        assert_eq!(
            unparse_expr(&compound).as_deref(),
            Some("((id > 1) AND name IS NOT NULL)")
        );
    }

    /// `DELETE ... WHERE p` keeps the rows that do *not* match, and derives a
    /// native delete spec carrying the original predicate. Getting the negation
    /// backwards would delete exactly the wrong rows in the copy-on-write path.
    #[tokio::test]
    async fn delete_with_predicate_keeps_the_complement_and_derives_a_native_spec() {
        let (input, mutation) = replace_node("DELETE FROM t WHERE id = 1").await;

        let LogicalPlan::Filter(filter) = &input else {
            panic!("expected a filter over the scan, got {}", input.display());
        };
        assert!(
            matches!(&filter.predicate, Expr::Not(_)),
            "surviving rows must be the negated predicate, got {}",
            filter.predicate
        );
        assert_eq!(
            mutation,
            Some(Mutation::Delete {
                predicate: Some("(id = 1)".to_string())
            })
        );
    }

    /// `DELETE` with no `WHERE` removes every row: copy-on-write keeps nothing
    /// (`false` filter) and the native spec is an unconditional delete. A `None`
    /// predicate here must never be confused with "could not unparse".
    #[tokio::test]
    async fn delete_without_predicate_keeps_nothing() {
        let (input, mutation) = replace_node("DELETE FROM t").await;

        let LogicalPlan::Filter(filter) = &input else {
            panic!("expected a filter over the scan, got {}", input.display());
        };
        assert_eq!(filter.predicate, lit(false));
        assert_eq!(mutation, Some(Mutation::Delete { predicate: None }));
    }

    /// `UPDATE ... SET c = v WHERE p` rebuilds the whole table as one
    /// `CASE WHEN p THEN v ELSE c END` projection, and the native spec lists only
    /// the *changed* column — projecting an unchanged column through must not be
    /// mistaken for an assignment.
    #[tokio::test]
    async fn update_derives_only_the_changed_assignments() {
        let (input, mutation) = replace_node("UPDATE t SET name = 'b' WHERE id = 1").await;

        // The copy-on-write input projects every column over the *unfiltered* scan.
        let LogicalPlan::Projection(projection) = &input else {
            panic!("expected a projection, got {}", input.display());
        };
        assert_eq!(projection.expr.len(), 2);
        assert!(
            matches!(projection.input.as_ref(), LogicalPlan::TableScan(_)),
            "the projection must cover every row, not a filtered subset"
        );

        assert_eq!(
            mutation,
            Some(Mutation::Update {
                predicate: Some("(id = 1)".to_string()),
                assignments: vec![("name".to_string(), "'b'".to_string())],
            })
        );
    }

    /// `UPDATE` with no `WHERE` applies to every row, so there is no predicate to
    /// derive and the projection is used as planned.
    #[tokio::test]
    async fn update_without_predicate_has_no_native_predicate() {
        let (_, mutation) = replace_node("UPDATE t SET name = 'b'").await;
        assert_eq!(
            mutation,
            Some(Mutation::Update {
                predicate: None,
                assignments: vec![("name".to_string(), "'b'".to_string())],
            })
        );
    }

    /// Lance does not cast a string literal to a timestamp column, so the native
    /// predicates must carry the cast that DataFusion type coercion adds.
    #[tokio::test]
    async fn native_predicates_cast_string_literals_to_the_column_type() {
        let (_, mutation) = replace_node("DELETE FROM ts WHERE time = '2024-09-02T11:00:00'").await;
        assert_eq!(
            mutation,
            Some(Mutation::Delete {
                predicate: Some("(time = CAST('2024-09-02T11:00:00' AS TIMESTAMP))".to_string())
            })
        );

        let (_, mutation) =
            replace_node("UPDATE ts SET v = 2 WHERE time = '2024-09-02T11:00:00'").await;
        let Some(Mutation::Update { predicate, .. }) = mutation else {
            panic!("expected a native update, got {mutation:?}");
        };
        assert_eq!(
            predicate.as_deref(),
            Some("(time = CAST('2024-09-02T11:00:00' AS TIMESTAMP))")
        );
    }

    /// `DESCRIBE` lowers to a node over the described read. The optimizer keeps
    /// the node, and the plan has no DataFusion `DescribeTable` node.
    #[tokio::test]
    async fn describe_keeps_the_described_read_as_its_input() {
        use super::super::logical::DescribeNode;
        use super::super::plan_facts::{PlanFacts, PlanRead};

        let ctx = StdArc::new(session());
        for sql in ["DESCRIBE t", "DESC t", "DESCRIBE SELECT id FROM t WHERE id > 1"] {
            let statement = ctx.state().sql_to_statement(sql, &datafusion::config::Dialect::Generic).unwrap();
            let plan = lower_df_statement(&ctx, statement).await.unwrap();

            let facts = PlanFacts::new(&plan, &ctx);
            assert!(facts.verify_unprivileged().is_ok(), "{sql}");
            let reads = facts.reads();
            assert!(
                matches!(reads.as_slice(), [PlanRead::Table(table)] if table.name() == "t"),
                "{sql}: {reads:?}"
            );

            let optimized = ctx.state().optimize(&plan).unwrap();
            let LogicalPlan::Extension(extension) = &optimized else {
                panic!("`{sql}` lost its node: {}", optimized.display_indent());
            };
            assert!(extension.node.as_any().is::<DescribeNode>(), "{sql}");
        }
    }

    /// A `DESCRIBE` inside `EXPLAIN` has no read to check, so lowering refuses it.
    #[tokio::test]
    async fn a_describe_inside_another_statement_is_refused() {
        let ctx = StdArc::new(session());
        for sql in [
            "EXPLAIN DESCRIBE t",
            "EXPLAIN DESC t",
            "EXPLAIN DESCRIBE SELECT id FROM t",
            "EXPLAIN ANALYZE DESCRIBE t",
        ] {
            let statement = ctx
                .state()
                .sql_to_statement(sql, &datafusion::config::Dialect::Generic)
                .unwrap();

            let error = lower_df_statement(&ctx, statement)
                .await
                .expect_err("a nested DESCRIBE must not lower");

            assert!(
                error.to_string().contains("inside another statement"),
                "{sql}: {error}"
            );
        }
    }

    /// `EXPLAIN` of a table name or a query is not a `DESCRIBE`.
    #[tokio::test]
    async fn explain_does_not_lower_to_describe() {
        let ctx = StdArc::new(session());
        let statement = ctx
            .state()
            .sql_to_statement("EXPLAIN SELECT id FROM t", &datafusion::config::Dialect::Generic)
            .unwrap();

        let plan = lower_df_statement(&ctx, statement).await.unwrap();

        assert!(matches!(plan, LogicalPlan::Explain(_)), "{}", plan.display());
    }

    /// Only `DELETE`/`UPDATE`/`COPY` are rewritten; a `SELECT` must pass through
    /// untouched, or every ordinary query would be reshaped by the lowering pass.
    #[tokio::test]
    async fn other_statements_pass_through_unchanged() {
        let plan = session()
            .state()
            .create_logical_plan("SELECT id FROM t")
            .await
            .unwrap();
        let lowered = rewrite_logical_plan(plan.clone(), None).unwrap();
        assert_eq!(format!("{}", lowered.display_indent()), format!("{}", plan.display_indent()));
    }
}
