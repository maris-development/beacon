//! Views, materialized views and `REFRESH`.
//!
//! A materialized view keeps the rows of its query as Parquet in the tables store, below the
//! reserved prefix `__materialized__/`.

use std::sync::Arc;

use arrow::{datatypes::SchemaRef, record_batch::RecordBatch};
use beacon_datafusion_ext::consts::DEFAULT_DB_STORE_URL_OBJECT_URL;
use beacon_datafusion_ext::table_ext::{
    MaterializedView, MaterializedViewDefinition, TableDefinition, MATERIALIZED_VIEW_PREFIX,
};
use beacon_external_table::ExternalTable;
use datafusion::common::TableReference;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::ViewTable;
use datafusion::logical_expr::CreateView;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::prelude::{DataFrame, SessionContext};
use futures::StreamExt;
use object_store::{GetOptions, ObjectStore, ObjectStoreExt};

/// Registers a view, which plans its query again on each scan.
pub(super) fn create_view(session: &SessionContext, command: &CreateView) -> anyhow::Result<()> {
    let view = ViewTable::new(command.input.as_ref().clone(), command.definition.clone());
    session.register_table(command.name.clone(), Arc::new(view))?;
    Ok(())
}

/// Runs `query`, stores its rows and registers the view.
pub(super) async fn create_materialized_view(
    session: &Arc<SessionContext>,
    table: &TableReference,
    query: &str,
) -> anyhow::Result<()> {
    store_materialized_view(session, table, query, None).await?;
    tracing::info!("Created materialized view '{table}'");
    Ok(())
}

/// Reads the schema of an external table again, or runs the query of a materialized view again.
pub(super) async fn refresh_table(
    session: &Arc<SessionContext>,
    table: &TableReference,
) -> anyhow::Result<()> {
    let provider = session.table_provider(table.clone()).await?;
    if let Some(external) = provider.downcast_ref::<ExternalTable>() {
        external.refresh(&session.state()).await?;
        // This stores the new schema.
        session.register_table(table.clone(), provider)?;
        return Ok(());
    }
    let Some(view) = provider.downcast_ref::<MaterializedView>() else {
        anyhow::bail!(
            "'{table}' is not a materialized view or external table; REFRESH is only supported for those"
        );
    };
    let old = view.definition();
    store_materialized_view(session, table, &old.definition, Some(old.created_at)).await?;
    // A query on the old rows can fail from here, but a failure above keeps them.
    delete_tables_prefix(session, &old.storage_location).await;
    tracing::info!("Refreshed materialized view '{table}'");
    Ok(())
}

/// Stores the rows of `query` in a new folder, and registers `table` on it.
///
/// `created_at` is the time of the `CREATE` statement, or `None` for now.
async fn store_materialized_view(
    session: &Arc<SessionContext>,
    table: &TableReference,
    query: &str,
    created_at: Option<i64>,
) -> anyhow::Result<()> {
    let rows = session.sql(query).await?;
    let folder = format!(
        "{MATERIALIZED_VIEW_PREFIX}/{table}/{}",
        uuid::Uuid::new_v4()
    );
    let schema = write_query_to_tables_parquet(session, rows, &folder).await?;
    let now = now_millis();
    let definition = MaterializedViewDefinition {
        name: table.to_string(),
        definition: query.to_string(),
        schema,
        storage_location: format!("{folder}/"),
        created_at: created_at.unwrap_or(now),
        last_refreshed: Some(now),
    };
    let provider = definition.build_provider(session.clone()).await?;
    session.register_table(table.clone(), provider)?;
    Ok(())
}

/// Current time as Unix epoch milliseconds (0 if the clock is before the epoch).
fn now_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Writes a query's result as a single Parquet file inside `dir_path` (relative to
/// the tables store) and returns the output schema.
///
/// Uses [`DataFrame::write_parquet`] with single-file output, so the directory
/// holds exactly one `part.parquet` rather than a fan of part files. The view
/// reads it back by listing `dir_path/`.
async fn write_query_to_tables_parquet(
    session_ctx: &SessionContext,
    df: DataFrame,
    dir_path: &str,
) -> anyhow::Result<SchemaRef> {
    let output_schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
    let store_url = DEFAULT_DB_STORE_URL_OBJECT_URL.clone();
    // Write the result as a single Parquet file inside the version directory. The
    // view reads it back by listing `dir_path/`, which round-trips cleanly (unlike
    // a bare single-file path).
    let file_path = format!("{}/part.parquet", dir_path.trim_end_matches('/'));
    let file_url = format!("{store_url}{file_path}");
    df.write_parquet(
        &file_url,
        DataFrameWriteOptions::new().with_single_file_output(true),
        None,
    )
    .await?;

    // A zero-row result produces no file (DataFusion writes nothing for an empty
    // stream). Write an empty Parquet (schema only) so the view always has a file to
    // read and infer its schema from; reads then return zero rows.
    let store = session_ctx.runtime_env().object_store(&store_url)?;
    let path = object_store::path::Path::from(file_path);
    let exists = store
        .get_opts(
            &path,
            GetOptions {
                head: true,
                ..Default::default()
            },
        )
        .await
        .is_ok();
    if !exists {
        let mut buffer: Vec<u8> = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, output_schema.clone(), None)?;
        writer.write(&RecordBatch::new_empty(output_schema.clone()))?;
        writer.close()?;
        store.put(&path, buffer.into()).await?;
    }

    Ok(output_schema)
}

/// Best-effort recursive delete of every object under `prefix` in the tables
/// store. Failures are logged rather than propagated, since this is only used to
/// reclaim space for replaced/dropped materialized-view data.
pub(super) async fn delete_tables_prefix(session_ctx: &SessionContext, prefix: &str) {
    let store_url = DEFAULT_DB_STORE_URL_OBJECT_URL.clone();
    let store = match session_ctx.runtime_env().object_store(&store_url) {
        Ok(store) => store,
        Err(error) => {
            tracing::warn!(
                "Failed to resolve tables object store for cleanup of '{prefix}': {error}"
            );
            return;
        }
    };

    let path = object_store::path::Path::from(prefix.trim_end_matches('/'));
    let mut listing = store.list(Some(&path));
    while let Some(entry) = listing.next().await {
        match entry {
            Ok(meta) => {
                if let Err(error) = store.delete(&meta.location).await {
                    tracing::warn!(
                        "Failed to delete '{}' during cleanup: {error}",
                        meta.location
                    );
                }
            }
            Err(error) => {
                tracing::warn!("Failed to list '{prefix}' during cleanup: {error}");
            }
        }
    }
}
