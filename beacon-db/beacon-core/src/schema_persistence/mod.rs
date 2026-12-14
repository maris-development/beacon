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
use datafusion::{execution::object_store::ObjectStoreUrl, prelude::SessionContext};

pub mod default_table;
mod loading;
mod ordering;
pub mod provider;
pub mod service;

pub use default_table::DefaultTablePlaceholder;
pub use provider::PersistentSchemaProvider;
pub use service::{definition_from_provider, SchemaPersistenceService};

/// Top-level folders of the tables store that hold JSON files other than `table.json`:
/// crawlers, secrets and SQL functions.
const DEFINITION_FOLDERS: [&str; 3] = ["__crawlers__", "__beacon_secrets__", "__functions"];

/// Top-level folders of the tables store that hold the data of many tables:
/// Lance tables and materialized views.
const DATA_FOLDERS: [&str; 2] = ["lance", "__materialized__"];

/// Whether the first path segment of `name` is one of `folders`. Windows stores
/// ignore case, so the match ignores case too.
fn first_segment_in(name: &str, folders: &[&str]) -> bool {
    let first = name.split('/').next().unwrap_or_default();
    for folder in folders {
        if first.eq_ignore_ascii_case(folder) {
            return true;
        }
    }
    false
}

/// Whether `path` lies in a folder of crawler, secret or function files.
pub(crate) fn in_definition_folder(path: &str) -> bool {
    first_segment_in(path, &DEFINITION_FOLDERS)
}

/// Whether a table named `name` cannot own the folder `<name>/` of the tables store.
///
/// An empty first segment is the store root. A reserved folder holds data of other
/// objects, so a table there must not write its definition or delete the folder.
pub(crate) fn is_reserved_table_folder(name: &str) -> bool {
    let first = name.split('/').next().unwrap_or_default();
    first.trim().is_empty()
        || first_segment_in(name, &DEFINITION_FOLDERS)
        || first_segment_in(name, &DATA_FOLDERS)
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
