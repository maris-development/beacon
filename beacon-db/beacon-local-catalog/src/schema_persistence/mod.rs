//! Schema management: the persistent catalog and everything that rebuilds it.
//!
//! Beacon's catalog is the source of truth for which tables exist. This module owns:
//! - [`PersistentSchemaProvider`] — the `beacon.public` schema provider that persists
//!   a table's definition on registration and removes it on deregistration;
//! - [`DefaultTablePlaceholder`] — the empty stand-in that holds the configured
//!   default-table name until a real table takes it;
//! - [`SchemaPersistenceService`] — the durable `db://<name>/table.json` read/write path;
//! - [`init_tables`] — startup recovery that rebuilds every provider from those files;
//! - the private `loading`/`ordering` helpers `init_tables` drives.

use std::{collections::HashMap, sync::Arc};

use beacon_datafusion_ext::table_ext::TableDefinition;
use datafusion::{
    common::TableReference, datasource::TableType, execution::object_store::ObjectStoreUrl,
    prelude::SessionContext,
};

use beacon_catalog::attached_catalogs::default_catalog;

pub mod default_table;
mod loading;
mod ordering;
pub mod provider;
pub mod service;

pub use default_table::DefaultTablePlaceholder;
pub use provider::PersistentSchemaProvider;
pub use service::{definition_from_provider, SchemaPersistenceService};

/// Whether `table` is a stored view of the default catalog that did not load.
pub fn is_unloaded_view(session: &SessionContext, table: &TableReference) -> bool {
    let config = session.copied_config();
    let options = &config.options().catalog;
    let name = table
        .clone()
        .resolve(&options.default_catalog, &options.default_schema);
    let Some(catalog) = session.catalog(&name.catalog) else {
        return false;
    };
    let Some(schema) = catalog.schema(&name.schema) else {
        return false;
    };
    match schema.downcast_ref::<PersistentSchemaProvider>() {
        Some(schema) => schema.is_unloaded_view(&name.table),
        None => false,
    }
}

/// Try to load the stored views that did not load at the start.
///
/// A view can read an attached catalog, or a view that loads after it.
pub async fn load_unloaded_views(session: &SessionContext) {
    let Some(catalog) = session.catalog(&default_catalog(session)) else {
        return;
    };
    for name in catalog.schema_names() {
        let Some(schema) = catalog.schema(&name) else {
            continue;
        };
        if let Some(schema) = schema.downcast_ref::<PersistentSchemaProvider>() {
            schema.load_unloaded_views().await;
        }
    }
}

/// Rebuild the catalog from the persisted table definitions.
///
/// Loads every `db://<name>/table.json`, orders the definitions so a table
/// is registered after the tables it depends on (base tables, then temporary
/// definitions, then views in dependency order), builds each provider against
/// the live session — so a view's defining query resolves the tables already
/// registered ahead of it — and inserts it into `schema` without re-persisting.
/// Finishes by registering the empty stand-in for the configured default table,
/// but only when no loaded table already holds that name.
///
/// `tables_store_url` is the store the persisted `<name>/table.json` definitions
/// are read from (the caller supplies it — the runtime uses its tables store).
///
/// `datasets_url` is the store a persisted definition's relative location is
/// resolved against; it must match the URL the definition was created under, or
/// the rebuilt provider lists a different (likely empty) set of files.
pub async fn init_tables(
    session_ctx: &Arc<SessionContext>,
    schema: &PersistentSchemaProvider,
    tables_store_url: &ObjectStoreUrl,
) -> anyhow::Result<()> {
    tracing::info!("Initializing tables from object store");
    let tables_object_store = session_ctx
        .runtime_env()
        .object_store(tables_store_url)
        .map_err(|error| anyhow::anyhow!("Failed to get tables object store: {}", error))?;

    let discovered = loading::load_tables_from_object_store(tables_object_store).await;
    let table_map = discovered
        .into_iter()
        .map(|table| (table.table_name().to_string(), table))
        .collect::<HashMap<String, Arc<dyn TableDefinition>>>();
    let ordered = ordering::order_tables(&table_map).await;

    for definition in ordered {
        let table_name = definition.table_name().to_string();
        match definition.build_provider(session_ctx.clone()).await {
            Ok(provider) => {
                let _ = schema.insert_loaded(table_name.clone(), provider);
                tracing::info!("Registered table '{}'", table_name);
            }
            Err(error) if definition.table_type() == TableType::View => {
                tracing::warn!(
                    "The view '{table_name}' does not load now, and Beacon tries again later: {error:#}"
                );
                schema.keep_unloaded_view(table_name, definition);
            }
            Err(error) => {
                tracing::error!(
                    "Failed to build provider for table '{}': {}. Skipping registration of this table.",
                    table_name,
                    error
                );
            }
        }
    }

    let default_table = crate::settings::SqlSettings::from_session(session_ctx).default_table;
    schema.ensure_default_table(&default_table);
    Ok(())
}
