//! `CREATE EXTERNAL TABLE`: the table for each `STORED AS` type.

use std::collections::BTreeMap;
use std::sync::Arc;

use beacon_datafusion_ext::create_external::single_location;
use beacon_datafusion_ext::table_ext::TableDefinition;
use beacon_external_table::{ExternalTable, ExternalTableFactory};
use beacon_object_store::{secrets::secret_store, EncryptedSecret};
use beacon_remote_catalog::RemoteTableDefinition;
use beacon_sql_databases::{SqlDatabaseTableDefinition, SqlEngine};
use datafusion::catalog::{TableProvider, TableProviderFactory};
use datafusion::logical_expr::CreateExternalTable;
use datafusion::prelude::SessionContext;

/// Registers the table of `command` in the place of `old`, the table that has the name now.
///
/// It deletes the file statistics of `old` when the new table keeps none. A new table with
/// statistics takes over the rows of the old one.
pub(super) async fn create_external_table(
    session: &Arc<SessionContext>,
    command: &CreateExternalTable,
    old: Option<Arc<dyn TableProvider>>,
) -> anyhow::Result<()> {
    let new = external_table(session, command).await?;
    session.register_table(command.name.clone(), new.clone())?;

    let Some(old) = old
        .as_ref()
        .and_then(|old| old.downcast_ref::<ExternalTable>())
    else {
        return Ok(());
    };
    let keeps_statistics = match new.downcast_ref::<ExternalTable>() {
        Some(new) => new.definition().use_statistics_pruning,
        None => false,
    };
    if !keeps_statistics {
        if let Err(error) = old.drop_statistics().await {
            tracing::warn!(
                table = %command.name,
                "the table is replaced, but the file statistics of the old table stay: {error:#}"
            );
        }
    }
    Ok(())
}

/// Builds the table of `command` for its `STORED AS` type.
///
/// A `build_provider` reads the schema from the source, and the registration stores it.
async fn external_table(
    session: &Arc<SessionContext>,
    command: &CreateExternalTable,
) -> anyhow::Result<Arc<dyn TableProvider>> {
    let definition: Box<dyn TableDefinition> = match command.file_type.to_uppercase().as_str() {
        // A federated table of another Beacon.
        "REMOTE" => Box::new(remote_table(command)?),
        // Each of these is a directory with its own metadata, not a set of files.
        "DELTA" => Box::new(beacon_delta::DeltaTableDefinition {
            name: command.name.to_string(),
            location: single_location(command)?.to_string(),
            options: command.options.clone(),
            definition: command.definition.clone(),
        }),
        "ICEBERG" => Box::new(beacon_iceberg::IcebergTableDefinition {
            name: command.name.to_string(),
            location: single_location(command)?.to_string(),
            options: command.options.clone(),
            definition: command.definition.clone(),
        }),
        "ICECHUNK" => Box::new(beacon_icechunk::IcechunkTableDefinition {
            name: command.name.to_string(),
            location: single_location(command)?.to_string(),
            options: command.options.clone(),
            definition: command.definition.clone(),
        }),
        // LOCATION is the URL of the dataset.
        "ERDDAP" => {
            anyhow::ensure!(
                command.schema.fields().is_empty(),
                "ERDDAP tables take their columns from the dataset; remove the column list"
            );
            Box::new(beacon_erddap::ErddapTableDefinition {
                name: command.name.to_string(),
                location: single_location(command)?.to_string(),
                options: command.options.clone(),
                definition: command.definition.clone(),
                resolved: None,
            })
        }
        _ => match SqlEngine::from_stored_as(&command.file_type) {
            Some(engine) => Box::new(sql_database_table(session, command, engine)?),
            None => return file_table(session, command).await,
        },
    };
    definition.build_provider(session.clone()).await
}

/// The table of a plugin type, or else a table over files.
async fn file_table(
    session: &SessionContext,
    command: &CreateExternalTable,
) -> anyhow::Result<Arc<dyn TableProvider>> {
    let state = session.state();
    let types = state
        .config()
        .get_extension::<beacon_plugin_tables::InstalledTableTypes>();
    if let Some(types) = types {
        let table = beacon_plugin_tables::create_plugin_table(&state, &types, command).await?;
        if let Some(table) = table {
            return Ok(table);
        }
    }
    let factory = state
        .config()
        .get_extension::<ExternalTableFactory>()
        .ok_or_else(|| anyhow::anyhow!("Listing-table factory is not registered on the session"))?;
    Ok(factory.create(&state, command).await?)
}

/// The definition of `STORED AS REMOTE LOCATION 'beacon://host:port/table' OPTIONS ('tls' 'true')`.
///
/// It has no credentials, so the other Beacon must allow anonymous Flight SQL access.
fn remote_table(command: &CreateExternalTable) -> anyhow::Result<RemoteTableDefinition> {
    // DataFusion adds `format.` to a key without a `.`.
    let tls = command
        .options
        .get("tls")
        .or_else(|| command.options.get("format.tls"));
    let (url, remote_table) = parse_remote_location(single_location(command)?, tls)?;
    // Without a column list, the schema comes from the other Beacon.
    let schema = if command.schema.fields().is_empty() {
        beacon_remote_catalog::unresolved_schema()
    } else {
        command.schema.inner().clone()
    };
    Ok(RemoteTableDefinition {
        name: command.name.to_string(),
        url,
        remote_table,
        schema,
    })
}

/// Parse `beacon://host:port/table` into the tonic endpoint URL and the remote
/// table name. `OPTIONS ('tls' 'true')` selects `https` over the default `http`.
fn parse_remote_location(
    location: &str,
    tls_option: Option<&String>,
) -> anyhow::Result<(String, String)> {
    let rest = location
        .strip_prefix("beacon://")
        .or_else(|| location.strip_prefix("grpc://"))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "remote table LOCATION must be 'beacon://host:port/table', got '{location}'"
            )
        })?;

    let (authority, table) = rest.split_once('/').ok_or_else(|| {
        anyhow::anyhow!(
            "remote table LOCATION must include a table name: 'beacon://host:port/table', got '{location}'"
        )
    })?;

    anyhow::ensure!(
        !authority.is_empty(),
        "remote table LOCATION missing host:port"
    );
    anyhow::ensure!(
        !table.is_empty(),
        "remote table LOCATION missing table name"
    );

    let scheme = match tls_option {
        Some(tls) if tls.eq_ignore_ascii_case("true") => "https",
        _ => "http",
    };
    Ok((format!("{scheme}://{authority}"), table.to_string()))
}

/// The definition of `STORED AS POSTGRES LOCATION 'public.orders' OPTIONS ('host' '…', …)`.
///
/// `LOCATION` is the table name in the database. The master key (`BEACON_SECRETS_KEY`) encrypts the
/// password, so a password without a key is an error.
fn sql_database_table(
    session: &SessionContext,
    command: &CreateExternalTable,
    engine: SqlEngine,
) -> anyhow::Result<SqlDatabaseTableDefinition> {
    // DataFusion adds `format.` to a key without a `.`. The clear text `options` never has the
    // password.
    let mut options: BTreeMap<String, String> = BTreeMap::new();
    let mut password: Option<String> = None;
    for (key, value) in &command.options {
        let key = key.strip_prefix("format.").unwrap_or(key);
        match key {
            "password" | "pass" => password = Some(value.clone()),
            other => {
                options.insert(other.to_string(), value.clone());
            }
        }
    }

    let remote_table = single_location(command)?.to_string();
    anyhow::ensure!(
        !remote_table.is_empty(),
        "{} table LOCATION must be the remote table name, e.g. 'public.orders'",
        engine.as_str()
    );

    let secret = match password {
        Some(password) => {
            let secrets = secret_store(session)?;
            let key = secrets.master_key().ok_or_else(|| {
                anyhow::anyhow!(
                    "Cannot store credentials for '{}': no secrets encryption key is configured \
                     (set BEACON_SECRETS_KEY to a base64 32-byte key) to enable encrypted \
                     external-database credentials",
                    command.name
                )
            })?;
            Some(EncryptedSecret::encrypt(&password, key)?)
        }
        None => None,
    };

    // Without a column list, the schema comes from the database.
    let schema = if command.schema.fields().is_empty() {
        beacon_sql_databases::unresolved_schema()
    } else {
        command.schema.inner().clone()
    };
    Ok(SqlDatabaseTableDefinition {
        name: command.name.to_string(),
        engine,
        remote_table,
        schema,
        options,
        secret,
    })
}

#[cfg(test)]
mod tests {
    use super::parse_remote_location;

    #[test]
    fn parses_beacon_scheme_into_http_endpoint_and_table() {
        let (url, table) = parse_remote_location("beacon://host:50051/obs", None).unwrap();
        assert_eq!(url, "http://host:50051");
        assert_eq!(table, "obs");
    }

    #[test]
    fn tls_option_selects_https() {
        let tls = "true".to_string();
        let (url, _) = parse_remote_location("beacon://host:50051/obs", Some(&tls)).unwrap();
        assert_eq!(url, "https://host:50051");
    }

    #[test]
    fn rejects_missing_scheme_or_table() {
        assert!(parse_remote_location("host:50051/obs", None).is_err());
        assert!(parse_remote_location("beacon://host:50051", None).is_err());
    }
}
