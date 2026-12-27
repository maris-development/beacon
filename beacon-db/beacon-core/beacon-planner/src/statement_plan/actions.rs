//! The side effects performed by beacon's DDL/DML execution-plan nodes. The
//! statements that change one name of a catalog are in [`super::catalog_statement`].
//!
//! Each function holds the logic that used to live in the `DFStatementHandler`
//! match arms; the exec nodes in [`super::physical`] recover the
//! [`SessionContext`] from the planner's weak cell and call these.

use std::sync::Arc;

use anyhow::Context;
use beacon_catalog::attached_catalogs::beacon_catalog;
use beacon_catalog::operations::{CreateIndex, CreateTable};
use beacon_local_catalog::local_catalog::lance_warehouse;
use beacon_object_store::secrets::secret_store;
use datafusion::{
    common::TableReference,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::dml::InsertOp,
    physical_plan::{execute_stream, ExecutionPlan},
    prelude::SessionContext,
};

use super::logical::Mutation;

/// `CREATE [PERSISTENT] SECRET <name> (...)`: register object-store credentials.
///
/// A session (non-persistent) secret is added to the in-memory store only. A `PERSISTENT` secret is
/// additionally written, encrypted, into the database file — which requires a master key and a
/// file-backed database; beacon refuses to write a plaintext secret or to persist to `:memory:`.
pub(crate) async fn create_secret(
    session: &Arc<SessionContext>,
    name: String,
    secret_type: beacon_datafusion_ext::secrets::SecretType,
    scope: String,
    options: Vec<(String, String)>,
    persistent: bool,
) -> anyhow::Result<()> {
    let store = secret_store(session)?;
    let secret = beacon_datafusion_ext::secrets::Secret {
        name,
        secret_type,
        scope,
        options: options.into_iter().collect(),
        persistent,
    };
    if persistent {
        let key = store.master_key().ok_or_else(|| {
            anyhow::anyhow!(
                "cannot persist secret '{}': no encryption key is configured (set \
                 BEACON_SECRETS_KEY to a base64 32-byte key)",
                secret.name
            )
        })?;
        let persistence = store.persistence_store().ok_or_else(|| {
            anyhow::anyhow!(
                "cannot persist secret '{}': persistent secrets require a file-backed database, \
                 not an in-memory one",
                secret.name
            )
        })?;
        crate::secret_persistence::persist_secret(persistence, &secret, key).await?;
    }
    store.add(secret);
    Ok(())
}

/// `DROP SECRET [IF EXISTS] <name>`. Also removes the persisted copy if the secret was persistent.
pub(crate) async fn drop_secret(
    session: &Arc<SessionContext>,
    name: &str,
    if_exists: bool,
) -> anyhow::Result<()> {
    let store = secret_store(session)?;
    match store.remove(name) {
        Some(secret) => {
            if secret.persistent {
                if let Some(persistence) = store.persistence_store() {
                    crate::secret_persistence::remove_persisted_secret(persistence, name).await?;
                }
            }
            Ok(())
        }
        None if if_exists => Ok(()),
        None => anyhow::bail!("secret '{name}' does not exist"),
    }
}

/// `SHOW SECRETS`: one row per secret — name, type, scope, and option *keys* (never values).
pub(crate) async fn show_secrets(
    session: &Arc<SessionContext>,
) -> anyhow::Result<arrow::array::RecordBatch> {
    use arrow::array::{ArrayRef, BooleanArray, StringArray};

    let store = secret_store(session)?;
    let mut secrets = store.list();
    secrets.sort_by(|a, b| a.name.cmp(&b.name));

    let names: Vec<&str> = secrets.iter().map(|s| s.name.as_str()).collect();
    let types: Vec<&str> = secrets.iter().map(|s| s.secret_type.as_str()).collect();
    let scopes: Vec<&str> = secrets.iter().map(|s| s.scope.as_str()).collect();
    let option_keys: Vec<String> = secrets
        .iter()
        .map(|s| {
            let mut keys: Vec<&str> = s.options.keys().map(String::as_str).collect();
            keys.sort_unstable();
            keys.join(",")
        })
        .collect();
    let persistent: Vec<bool> = secrets.iter().map(|s| s.persistent).collect();

    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(names)),
        Arc::new(StringArray::from(types)),
        Arc::new(StringArray::from(scopes)),
        Arc::new(StringArray::from(option_keys)),
        Arc::new(BooleanArray::from(persistent)),
    ];
    Ok(arrow::array::RecordBatch::try_new(
        super::logical::show_secrets_arrow_schema(),
        columns,
    )?)
}

/// `CREATE TABLE AS SELECT`: creates a managed table with the columns of `child`, inserts the rows of
/// `child`, and returns the stream of the row count.
///
/// `definition` is the statement text that is stored with the table. The name is locked until the
/// empty table is registered, not during the insert.
pub(crate) async fn create_table_as(
    session: &Arc<SessionContext>,
    name: &TableReference,
    child: Arc<dyn ExecutionPlan>,
    if_not_exists: bool,
    definition: Option<String>,
) -> anyhow::Result<Option<SendableRecordBatchStream>> {
    let schema = child.schema();
    let request = CreateTable {
        schema: schema.clone(),
        definition,
    };
    let created = beacon_catalog(session, name)
        .await?
        .create_table(name, request, if_not_exists)
        .await?;
    let Some(table) = created else {
        return Ok(None);
    };
    let insert = table
        .insert_into(&session.state(), child, InsertOp::Append)
        .await?;
    let stream = execute_stream(insert, session.task_ctx())?;
    let Some(lance) = table.downcast_ref::<beacon_lance::LanceTable>() else {
        return Ok(Some(stream));
    };
    Ok(Some(build_default_indexes_after(
        stream,
        lance_warehouse(session)?,
        lance.definition().location.clone(),
        schema,
    )))
}

/// Run `stream` to completion, then build the table's default indexes.
///
/// The indexes have to be built after the rows exist, and CTAS hands its insert
/// stream back to the caller rather than draining it here, so the build is
/// chained onto the end of that stream instead of awaited inline.
///
/// A failure here is logged and swallowed: indexes are an optimisation, and a
/// `CREATE TABLE AS SELECT` that wrote its rows correctly must not report failure
/// because an index could not be built.
fn build_default_indexes_after(
    stream: SendableRecordBatchStream,
    warehouse: Arc<beacon_lance::LanceWarehouse>,
    location: String,
    schema: datafusion::arrow::datatypes::SchemaRef,
) -> SendableRecordBatchStream {
    use futures::StreamExt;

    let stream_schema = stream.schema();
    let tail = futures::stream::once(async move {
        if let Err(e) = beacon_lance::create_default_indexes(&warehouse, &location, &schema).await {
            tracing::warn!(uri = %location, error = %e, "failed to build default indexes");
        }
    })
    .filter_map(|()| std::future::ready(None));

    Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            stream_schema,
            stream.chain(tail),
        ),
    )
}

/// Insert the rows produced by `child` into an existing table, returning the
/// inserted-row count stream.
pub(crate) async fn insert_into(
    session: &Arc<SessionContext>,
    table: &TableReference,
    op: InsertOp,
    child: Arc<dyn ExecutionPlan>,
) -> anyhow::Result<SendableRecordBatchStream> {
    let provider = session.table_provider(table.clone()).await?;
    let state = session.state();
    let insert_plan = provider.insert_into(&state, child, op).await?;
    let stream = execute_stream(insert_plan, session.task_ctx())?;
    Ok(stream)
}

/// Apply a `DELETE`/`UPDATE` to a managed (Lance) table: native row mutations
/// (deletion vectors / fragment rewrite) when a [`Mutation`] spec was derived,
/// else copy-on-write overwrite with `child`'s rows. Rejects non-managed targets.
pub(crate) async fn replace_table_contents(
    session: &Arc<SessionContext>,
    table: &TableReference,
    child: Arc<dyn ExecutionPlan>,
    mutation: Option<Mutation>,
    task_ctx: &Arc<TaskContext>,
) -> anyhow::Result<()> {
    let provider = session.table_provider(table.clone()).await?;

    // Lance: prefer native delete/update; fall back to overwrite with the
    // surviving/updated rows. The provider reopens the latest dataset version on
    // each scan, so no rebuild is needed.
    if let Some(lance) = provider.downcast_ref::<beacon_lance::LanceTable>() {
        let location = lance.definition().location.clone();
        let warehouse = lance_warehouse(session)?;
        match mutation {
            Some(Mutation::Delete { predicate }) => {
                beacon_lance::delete_rows(&warehouse, &location, predicate.as_deref()).await?;
            }
            Some(Mutation::Update {
                predicate,
                assignments,
            }) => {
                beacon_lance::update_rows(
                    &warehouse,
                    &location,
                    predicate.as_deref(),
                    &assignments,
                )
                .await?;
            }
            None => {
                let stream = execute_stream(child, task_ctx.clone())?;
                beacon_lance::replace_table_contents(&warehouse, &location, stream).await?;
            }
        }
        return Ok(());
    }

    Err(anyhow::anyhow!(
        "Row mutations are only supported on managed (Lance) tables, but '{}' is not one",
        table.table()
    ))
}

/// `CREATE INDEX [<name>] ON <table> (<column>) [USING <type>]`. `name` defaults to
/// `<table>_<column>_idx`.
pub(crate) async fn create_index(
    session: &Arc<SessionContext>,
    table: &TableReference,
    column: String,
    name: Option<String>,
    using: Option<String>,
) -> anyhow::Result<()> {
    let name = match name {
        Some(name) => name,
        None => format!("{table}_{column}_idx"),
    };
    let index = CreateIndex {
        column,
        name,
        using,
    };
    beacon_catalog(session, table)
        .await?
        .create_index(table, index)
        .await
}

/// `DROP INDEX <name> ON <table>`.
pub(crate) async fn drop_index(
    session: &Arc<SessionContext>,
    table: &TableReference,
    name: &str,
) -> anyhow::Result<()> {
    beacon_catalog(session, table)
        .await?
        .drop_index(table, name)
        .await
}

/// `SHOW INDEXES ON <table>`: the indexes as rows of `(index_name, columns)`.
pub(crate) async fn list_indexes(
    session: &Arc<SessionContext>,
    table: &TableReference,
) -> anyhow::Result<arrow::record_batch::RecordBatch> {
    let indices = beacon_catalog(session, table)
        .await?
        .list_indexes(table)
        .await?;

    let names = indices.iter().map(|i| i.name.clone()).collect::<Vec<_>>();
    let columns = indices
        .iter()
        .map(|i| i.columns.join(", "))
        .collect::<Vec<_>>();

    let batch = arrow::record_batch::RecordBatch::try_new(
        super::logical::show_indexes_arrow_schema(),
        vec![
            Arc::new(arrow::array::StringArray::from_iter_values(names)),
            Arc::new(arrow::array::StringArray::from_iter_values(columns)),
        ],
    )?;
    Ok(batch)
}

/// `SHOW CREATE TABLE <table>`: one row with the table's resolved name and the
/// statement that created it. The definition is null when no statement is stored.
pub(crate) async fn show_create_table(
    session: &Arc<SessionContext>,
    table: &TableReference,
) -> anyhow::Result<arrow::record_batch::RecordBatch> {
    let state = session.state();
    let catalog_options = &state.config().options().catalog;
    let resolved = table
        .clone()
        .resolve(&catalog_options.default_catalog, &catalog_options.default_schema);
    let provider = session.table_provider(table.clone()).await?;
    let definition = provider.get_table_definition().map(str::to_string);

    let batch = arrow::record_batch::RecordBatch::try_new(
        super::logical::show_create_table_arrow_schema(),
        vec![
            Arc::new(arrow::array::StringArray::from(vec![resolved.catalog.to_string()])),
            Arc::new(arrow::array::StringArray::from(vec![resolved.schema.to_string()])),
            Arc::new(arrow::array::StringArray::from(vec![resolved.table.to_string()])),
            Arc::new(arrow::array::StringArray::from(vec![definition])),
        ],
    )?;
    Ok(batch)
}

/// `ANALYZE FILES [<table>]`: request a background refresh of the file
/// statistics of `table`, or of each table with statistics when `table` is `None`.
///
/// A refresh can run for hours, so this does not wait for it.
///
/// # Returns
///
/// One row for each table: `started`, or `queued` behind a refresh that runs now.
///
/// # Errors
///
/// Returns an error when file statistics are off, or `table` has no statistics.
pub(crate) async fn analyze_files(
    session: &Arc<SessionContext>,
    table: Option<&str>,
) -> anyhow::Result<arrow::record_batch::RecordBatch> {
    use arrow::array::{ArrayRef, StringArray};

    let engine = session
        .state()
        .config()
        .get_extension::<beacon_file_statistics::FileStatistics>()
        .context(
            "file statistics are not enabled on this runtime; set BEACON_FILE_STATS_ENABLE=true",
        )?;
    let tables = match table {
        Some(table) => vec![statistics_name(session, &engine, table).await?],
        None => engine.tables(),
    };
    let statuses = tables
        .iter()
        .map(|table| Ok(engine.request_refresh(table)?.as_str()))
        .collect::<anyhow::Result<Vec<&str>>>()?;

    let batch = arrow::record_batch::RecordBatch::try_new(
        super::logical::analyze_files_arrow_schema(),
        vec![
            Arc::new(StringArray::from(tables)) as ArrayRef,
            Arc::new(StringArray::from(statuses)),
        ],
    )?;
    Ok(batch)
}

/// The name the statistics of the external table `table` are registered under:
/// the name of its `CREATE EXTERNAL TABLE` statement.
async fn statistics_name(
    session: &Arc<SessionContext>,
    engine: &beacon_file_statistics::FileStatistics,
    table: &str,
) -> anyhow::Result<String> {
    let provider = session
        .table_provider(crate::table_name::table_reference(table))
        .await?;
    let external = provider
        .downcast_ref::<beacon_external_table::ExternalTable>()
        .with_context(|| {
            format!("'{table}' is not an external table, so it has no file statistics")
        })?;
    let name = external.definition().name;
    if !engine.tables().contains(&name) {
        anyhow::bail!(
            "the table '{table}' has no file statistics; set the table option \
             '{}' to 'true'",
            beacon_external_table::definition::USE_STATISTICS_PRUNING_OPTION
        );
    }
    Ok(name)
}

/// `COMPACT TABLE <table> [WITH (...)]`. Returns the report as a single row.
pub(crate) async fn compact_table(
    session: &Arc<SessionContext>,
    table: &TableReference,
    options: &[(String, String)],
) -> anyhow::Result<arrow::record_batch::RecordBatch> {
    use arrow::array::{ArrayRef, UInt64Array};

    let report = beacon_catalog(session, table)
        .await?
        .compact_table(table, options)
        .await?;

    let batch = arrow::record_batch::RecordBatch::try_new(
        super::logical::compact_table_arrow_schema(),
        vec![
            Arc::new(UInt64Array::from(vec![report.fragments_removed])) as ArrayRef,
            Arc::new(UInt64Array::from(vec![report.fragments_added])),
            Arc::new(UInt64Array::from(vec![report.files_removed])),
            Arc::new(UInt64Array::from(vec![report.files_added])),
            Arc::new(UInt64Array::from(vec![report.versions_removed])),
            Arc::new(UInt64Array::from(vec![report.bytes_removed])),
        ],
    )?;
    Ok(batch)
}
