//! `COMMENT ON TABLE | COLUMN` and the internal table `__beacon_comments`.
//!
//! The table has one row for each comment, under the catalog, schema and table name. Comments
//! thus apply to each table type and to the tables of an attached catalog. The comments of an
//! attached catalog stay after a `DETACH`. The next catalog with that name gets them again, as
//! with grants.
//!
//! Each read and each write is a SQL statement. The start of Beacon creates the table.

use std::sync::Arc;

use anyhow::Context;
use arrow::array::{Array, AsArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatch;
use beacon_catalog::comments::{ensure_column, TableComments};
use datafusion::common::{ResolvedTableReference, TableReference};
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use futures::future::BoxFuture;

use super::{plan_sql, PlanSqlOptions};
use crate::metadata_names::is_metadata_schema;

/// The internal managed table that holds the comments.
const COMMENTS_TABLE: &str = "__beacon_comments";

/// The number of changes between two compactions of the table.
const COMPACT_INTERVAL: usize = 32;

/// Runs the comment changes of a session one by one. It holds the number of changes.
#[derive(Debug, Default)]
pub struct CommentWriter(tokio::sync::Mutex<usize>);

/// The columns of `beacon.system.comments`.
pub fn comments_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("table_catalog", DataType::Utf8, false),
        Field::new("table_schema", DataType::Utf8, false),
        Field::new("table_name", DataType::Utf8, false),
        Field::new("column_name", DataType::Utf8, true),
        Field::new("comment", DataType::Utf8, false),
    ]))
}

/// Create the comments table if it does not exist.
pub async fn ensure_comments_table(session: &Arc<SessionContext>) -> anyhow::Result<()> {
    let store = store_name(session);
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {store} (table_catalog VARCHAR, table_schema VARCHAR, \
         table_name VARCHAR, column_name VARCHAR, comment VARCHAR)"
    );
    run(session, sql).await?;
    Ok(())
}

/// Every stored comment in [`comments_schema`], sorted by table and then column.
///
/// The table comment comes first.
pub async fn all_comments(session: &Arc<SessionContext>) -> anyhow::Result<RecordBatch> {
    let schema = comments_schema();
    let Some(store) = comments_table(session) else {
        return Ok(RecordBatch::new_empty(schema));
    };
    let sql = format!(
        "SELECT table_catalog, table_schema, table_name, column_name, comment FROM {store} \
         ORDER BY table_catalog, table_schema, table_name, column_name NULLS FIRST"
    );
    let mut batches = Vec::new();
    for batch in run(session, sql).await? {
        // The stored columns are nullable, so the batch gets the schema of the system table.
        batches.push(RecordBatch::try_new(
            schema.clone(),
            batch.columns().to_vec(),
        )?);
    }
    Ok(arrow::compute::concat_batches(&schema, &batches)?)
}

/// The comments stored for `table`, or none. Does not check that the table exists.
pub async fn load_comments(
    session: &Arc<SessionContext>,
    table: &TableReference,
) -> anyhow::Result<TableComments> {
    let mut comments = TableComments::default();
    let Some(store) = comments_table(session) else {
        return Ok(comments);
    };
    let filter = table_filter(&full_name(session, table));
    let sql = format!("SELECT column_name, comment FROM {store} WHERE {filter}");
    for batch in run(session, sql).await? {
        let columns = text_column(&batch, 0)?;
        let texts = text_column(&batch, 1)?;
        for row in 0..batch.num_rows() {
            let text = Some(texts.value(row).to_string());
            if columns.is_null(row) {
                comments.set_table(text);
            } else {
                comments.set_column(columns.value(row), text);
            }
        }
    }
    Ok(comments)
}

/// `COMMENT ON TABLE <table> IS '<text>' | NULL`.
pub(crate) async fn comment_on_table(
    session: &Arc<SessionContext>,
    table: &TableReference,
    comment: Option<String>,
    if_exists: bool,
) -> anyhow::Result<()> {
    if !can_comment(session, table, comment.is_none(), if_exists).await? {
        return Ok(());
    }
    change(session, table, &[Change::Set(None, comment)]).await
}

/// `COMMENT ON COLUMN <table>.<column> IS '<text>' | NULL`.
///
/// A `NULL` comment skips the column check, so it also removes the comment of a
/// column that no longer exists.
pub(crate) async fn comment_on_column(
    session: &Arc<SessionContext>,
    table: &TableReference,
    column: &str,
    comment: Option<String>,
    if_exists: bool,
) -> anyhow::Result<()> {
    if !can_comment(session, table, comment.is_none(), if_exists).await? {
        return Ok(());
    }
    if comment.is_some() {
        let provider = session.table_provider(table.clone()).await?;
        ensure_column(&provider.schema(), column)?;
    }
    change(
        session,
        table,
        &[Change::Set(Some(column.to_string()), comment)],
    )
    .await
}

/// Remove all comments of a dropped table or view.
///
/// The drop is complete at this point, so a failure is logged.
pub(crate) async fn remove_dropped(session: &Arc<SessionContext>, table: &TableReference) {
    if let Err(error) = change(session, table, &[Change::RemoveAll]).await {
        tracing::warn!(%table, "the table is dropped, but its comments stay: {error:#}");
    }
}

/// Whether `COMMENT ON` can continue for `table`.
///
/// `removes` permits a table that does not exist but has comments, so a user can delete the
/// comments of a catalog that is gone.
async fn can_comment(
    session: &Arc<SessionContext>,
    table: &TableReference,
    removes: bool,
    if_exists: bool,
) -> anyhow::Result<bool> {
    if let Some(schema) = table.schema() {
        anyhow::ensure!(
            !is_metadata_schema(schema),
            "table '{table}' is in a metadata schema, so it cannot have comments"
        );
    }
    // The check fails for a catalog that is not attached.
    if session.table_exist(table.clone()).unwrap_or(false) {
        return Ok(true);
    }
    if removes && !load_comments(session, table).await?.is_empty() {
        return Ok(true);
    }
    anyhow::ensure!(if_exists, "table '{table}' not found");
    Ok(false)
}

/// One change of the comments of a table. A column of `None` is the table itself.
pub(crate) enum Change {
    /// Set or remove one comment.
    Set(Option<String>, Option<String>),
    /// Move the comment of a column to its new name.
    Rename { from: String, to: String },
    /// Remove all comments of the table.
    RemoveAll,
}

/// Apply `changes` to the comments of `table`, in order.
pub(crate) async fn change(
    session: &Arc<SessionContext>,
    table: &TableReference,
    changes: &[Change],
) -> anyhow::Result<()> {
    let writer = session
        .state()
        .config()
        .get_extension::<CommentWriter>()
        .context("the comment writer is not registered on the session")?;
    let mut count = writer.0.lock().await;

    let mut current = load_comments(session, table).await?;
    let mut statements = Vec::new();
    let name = full_name(session, table);
    for change in changes {
        change.add_statements(&name, &mut current, &mut statements);
    }
    if statements.is_empty() {
        return Ok(());
    }
    let store = store_name(session);
    // The super-user can drop the table while Beacon runs.
    ensure_comments_table(session).await?;
    for statement in statements {
        run(session, statement.sql(&store)).await?;
    }

    // The first change of a process also compacts, so many short runs do not pile up versions.
    if *count % COMPACT_INTERVAL == 0 {
        // A read that runs now can use an old version for some time.
        let sql = format!("COMPACT TABLE {COMMENTS_TABLE} WITH ('cleanup_older_than' '1h')");
        if let Err(error) = run(session, sql).await {
            tracing::warn!("Failed to compact {COMMENTS_TABLE}: {error:#}");
        }
    }
    *count += 1;
    Ok(())
}

/// A write to the comments table. Each one is atomic.
enum Statement {
    Insert(String),
    Update { set: String, filter: String },
    Delete(String),
}

impl Statement {
    fn sql(self, store: &str) -> String {
        match self {
            Statement::Insert(values) => format!("INSERT INTO {store} VALUES ({values})"),
            Statement::Update { set, filter } => {
                format!("UPDATE {store} SET {set} WHERE {filter}")
            }
            Statement::Delete(filter) => format!("DELETE FROM {store} WHERE {filter}"),
        }
    }
}

impl Change {
    /// Add the statements of this change, and apply the change to `current`.
    fn add_statements(
        &self,
        table: &ResolvedTableReference,
        current: &mut TableComments,
        statements: &mut Vec<Statement>,
    ) {
        match self {
            Change::Set(column, comment) => {
                let before = comment_of(current, column.as_deref()).cloned();
                match column {
                    Some(column) => current.set_column(column, comment.clone()),
                    None => current.set_table(comment.clone()),
                }
                let after = comment_of(current, column.as_deref());
                let filter = row_filter(table, column.as_deref());
                match (before, after) {
                    (None, Some(text)) => statements.push(Statement::Insert(format!(
                        "{}, {}, {}, {}, {}",
                        literal(&table.catalog),
                        literal(&table.schema),
                        literal(&table.table),
                        match column {
                            Some(column) => literal(column),
                            None => "NULL".to_string(),
                        },
                        literal(text)
                    ))),
                    (Some(old), Some(text)) if old != *text => statements.push(Statement::Update {
                        set: format!("comment = {}", literal(text)),
                        filter,
                    }),
                    (Some(_), None) => statements.push(Statement::Delete(filter)),
                    _ => {}
                }
            }
            Change::Rename { from, to } => {
                if !current.columns.contains_key(from) {
                    return;
                }
                if current.columns.contains_key(to) {
                    statements.push(Statement::Delete(row_filter(table, Some(to))));
                }
                statements.push(Statement::Update {
                    set: format!("column_name = {}", literal(to)),
                    filter: row_filter(table, Some(from)),
                });
                current.rename_column(from, to);
            }
            Change::RemoveAll => {
                if !current.is_empty() {
                    statements.push(Statement::Delete(table_filter(table)));
                    *current = TableComments::default();
                }
            }
        }
    }
}

fn comment_of<'a>(comments: &'a TableComments, column: Option<&str>) -> Option<&'a String> {
    match column {
        Some(column) => comments.columns.get(column),
        None => comments.table.as_ref(),
    }
}

/// The full name of `table`. A missing part gets the default catalog or schema.
fn full_name(session: &SessionContext, table: &TableReference) -> ResolvedTableReference {
    let config = session.copied_config();
    let options = &config.options().catalog;
    table
        .clone()
        .resolve(&options.default_catalog, &options.default_schema)
}

/// The full SQL name of the comments table.
fn store_name(session: &SessionContext) -> String {
    let name = full_name(session, &TableReference::bare(COMMENTS_TABLE));
    format!(
        "\"{}\".\"{}\".\"{}\"",
        name.catalog, name.schema, name.table
    )
}

/// The SQL name of the comments table, or `None` after the super-user drops it.
fn comments_table(session: &SessionContext) -> Option<String> {
    session
        .table_exist(COMMENTS_TABLE)
        .unwrap_or(false)
        .then(|| store_name(session))
}

fn table_filter(table: &ResolvedTableReference) -> String {
    format!(
        "table_catalog = {} AND table_schema = {} AND table_name = {}",
        literal(&table.catalog),
        literal(&table.schema),
        literal(&table.table)
    )
}

fn row_filter(table: &ResolvedTableReference, column: Option<&str>) -> String {
    let column = match column {
        Some(column) => format!("column_name = {}", literal(column)),
        None => "column_name IS NULL".to_string(),
    };
    format!("{} AND {column}", table_filter(table))
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn text_column(batch: &RecordBatch, index: usize) -> anyhow::Result<&StringArray> {
    batch
        .column(index)
        .as_string_opt::<i32>()
        .with_context(|| format!("column {index} of {COMMENTS_TABLE} is not a text column"))
}

/// Run one internal statement. It is not a user query, so it has no metrics and no access check.
///
/// The future is boxed because `COMMENT ON` runs inside a plan that this function can make.
fn run(
    session: &Arc<SessionContext>,
    sql: String,
) -> BoxFuture<'_, anyhow::Result<Vec<RecordBatch>>> {
    Box::pin(async move {
        let plan = plan_sql(session, &sql, &PlanSqlOptions::default()).await?;
        let plan = session.state().create_physical_plan(&plan).await?;
        Ok(collect(plan, session.task_ctx()).await?)
    })
}
