//! Admin endpoints for the comments of a table.
//!
//! The handlers wrap the SQL surface: `beacon.system.comments` for the read and
//! `COMMENT ON` for each write, so authorization stays in one place.

use std::sync::Arc;

use ::axum::{
    extract::{Path, State},
    http::StatusCode,
    Extension, Json,
};
use beacon_core::comments::TableComments;
use beacon_auth::AuthIdentity;
use beacon_core::TableReference;
use serde_json::Value;

use crate::server::{
    catalog,
    sql::{execute, query_rows, quote_ident, quote_literal},
    Server,
};

use super::bad_request;

/// The table that the path parameter `name` names: `table`, `schema.table` or
/// `catalog.schema.table`.
///
/// Double quotes keep a dot inside one part. A table of an earlier version can have a dot in its
/// name, so an existing table with exactly this name comes first.
async fn named_table(
    state: &Arc<Server>,
    name: &str,
    identity: AuthIdentity,
) -> anyhow::Result<TableReference> {
    let whole = TableReference::bare(name);
    if !name.contains('.') || table_exists(state, &whole, identity).await? {
        return Ok(whole);
    }
    if name.contains('"') {
        return Ok(TableReference::parse_str_normalized(name, true));
    }
    let parts: Vec<&str> = name.split('.').collect();
    Ok(match parts[..] {
        [schema, table] => TableReference::partial(schema, table),
        [catalog, schema, table] => TableReference::full(catalog, schema, table),
        _ => whole,
    })
}

async fn table_exists(
    state: &Arc<Server>,
    table: &TableReference,
    identity: AuthIdentity,
) -> anyhow::Result<bool> {
    let schema = catalog::table_schema(state, table.clone(), identity).await?;
    Ok(schema.is_some())
}

/// The stored comments of `table`, read from `beacon.system.comments`.
async fn stored_comments(
    state: &Arc<Server>,
    table: &TableReference,
    identity: AuthIdentity,
) -> anyhow::Result<TableComments> {
    let (default_catalog, default_schema) = catalog::default_catalog_and_schema(state);
    let full = table.clone().resolve(&default_catalog, &default_schema);
    let rows = query_rows(
        state,
        format!(
            "SELECT column_name, comment FROM beacon.system.comments \
             WHERE table_catalog = {} AND table_schema = {} AND table_name = {}",
            quote_literal(&full.catalog),
            quote_literal(&full.schema),
            quote_literal(&full.table)
        ),
        identity,
    )
    .await?;
    let mut comments = TableComments::default();
    for row in rows {
        let text = row.get("comment").and_then(Value::as_str).map(String::from);
        match row.get("column_name").and_then(Value::as_str) {
            Some(column) => comments.set_column(column, text),
            None => comments.set_table(text),
        }
    }
    Ok(comments)
}

/// `table` as SQL, with each part in quotes.
fn quote_table(table: &TableReference) -> String {
    let mut parts = Vec::new();
    for part in [table.catalog(), table.schema(), Some(table.table())]
        .into_iter()
        .flatten()
    {
        parts.push(quote_ident(part));
    }
    parts.join(".")
}

/// Replace all comments of `table` with `comments`.
///
/// Beacon checks every column before the first write, so an unknown column
/// changes nothing.
async fn replace_comments(
    state: &Arc<Server>,
    table: &TableReference,
    comments: &TableComments,
    identity: AuthIdentity,
) -> anyhow::Result<()> {
    let schema = catalog::table_schema(state, table.clone(), identity.clone())
        .await?
        .ok_or_else(|| anyhow::anyhow!("table '{table}' not found"))?;
    comments.validate(&schema)?;
    let current = stored_comments(state, table, identity.clone()).await?;
    write_comments(state, table, &current, comments, identity).await
}

/// Run the `COMMENT ON` statements that change `current` to `comments`.
async fn write_comments(
    state: &Arc<Server>,
    table: &TableReference,
    current: &TableComments,
    comments: &TableComments,
    identity: AuthIdentity,
) -> anyhow::Result<()> {
    let quoted_table = quote_table(table);
    let mut statements = Vec::new();
    if current.table != comments.table {
        let text = match &comments.table {
            Some(text) => quote_literal(text),
            None => "NULL".to_string(),
        };
        statements.push(format!("COMMENT ON TABLE {quoted_table} IS {text}"));
    }
    for column in current.columns.keys() {
        if !comments.columns.contains_key(column) {
            statements.push(format!(
                "COMMENT ON COLUMN {quoted_table}.{} IS NULL",
                quote_ident(column)
            ));
        }
    }
    for (column, text) in &comments.columns {
        if current.columns.get(column) != Some(text) {
            statements.push(format!(
                "COMMENT ON COLUMN {quoted_table}.{} IS {}",
                quote_ident(column),
                quote_literal(text)
            ));
        }
    }
    for sql in statements {
        execute(state, sql, identity.clone()).await?;
    }
    Ok(())
}

/// Remove all comments of `table`. The table can be gone, for example after a `DETACH`.
async fn delete_comments(
    state: &Arc<Server>,
    table: &TableReference,
    identity: AuthIdentity,
) -> anyhow::Result<()> {
    let current = stored_comments(state, table, identity.clone()).await?;
    if current.is_empty() {
        let exists = table_exists(state, table, identity).await?;
        anyhow::ensure!(exists, "table '{table}' not found");
        return Ok(());
    }
    write_comments(state, table, &current, &TableComments::default(), identity).await
}

/// Returns the comments of the named table. A table without comments returns
/// an empty object.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/table-comments/{table_name}",
    params(("table_name" = String, Path, description = "Table name: `table`, `schema.table` or `catalog.schema.table`")),
    responses(
        (status = 200, description = "The table's comments", body = TableComments),
        (status = 404, description = "Table not found")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn get_table_comments(
    State(state): State<Arc<Server>>,
    Extension(identity): Extension<AuthIdentity>,
    Path(table_name): Path<String>,
) -> Result<Json<TableComments>, (StatusCode, String)> {
    let table = named_table(&state, &table_name, identity.clone())
        .await
        .map_err(bad_request)?;
    let exists = table_exists(&state, &table, identity.clone())
        .await
        .map_err(bad_request)?;
    if !exists {
        return Err((
            StatusCode::NOT_FOUND,
            format!("Table {table_name} not found"),
        ));
    }
    stored_comments(&state, &table, identity)
        .await
        .map(Json)
        .map_err(bad_request)
}

/// Replaces all comments of the named table. Beacon checks each column against
/// the table schema. An empty body (`{}`) removes all comments.
#[tracing::instrument(level = "info", skip(state, comments))]
#[utoipa::path(
    tag = "admin",
    put,
    path = "/api/admin/table-comments/{table_name}",
    params(("table_name" = String, Path, description = "Table name: `table`, `schema.table` or `catalog.schema.table`")),
    request_body = TableComments,
    responses(
        (status = 200, description = "Comments replaced"),
        (status = 400, description = "Unknown column, unknown table, or write failed")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn set_table_comments(
    State(state): State<Arc<Server>>,
    Extension(identity): Extension<AuthIdentity>,
    Path(table_name): Path<String>,
    Json(comments): Json<TableComments>,
) -> Result<(), (StatusCode, String)> {
    let table = named_table(&state, &table_name, identity.clone())
        .await
        .map_err(bad_request)?;
    replace_comments(&state, &table, &comments, identity)
        .await
        .map_err(bad_request)
}

/// Removes all comments of the named table.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    delete,
    path = "/api/admin/table-comments/{table_name}",
    params(("table_name" = String, Path, description = "Table name: `table`, `schema.table` or `catalog.schema.table`")),
    responses(
        (status = 200, description = "Comments removed"),
        (status = 400, description = "Unknown table or write failed")
    ),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn delete_table_comments(
    State(state): State<Arc<Server>>,
    Extension(identity): Extension<AuthIdentity>,
    Path(table_name): Path<String>,
) -> Result<(), (StatusCode, String)> {
    let table = named_table(&state, &table_name, identity.clone())
        .await
        .map_err(bad_request)?;
    delete_comments(&state, &table, identity)
        .await
        .map_err(bad_request)
}
