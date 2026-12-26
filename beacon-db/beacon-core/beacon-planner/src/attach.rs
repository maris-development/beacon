//! `ATTACH`, `DETACH` and the attach of the stored catalogs at the start.
//!
//! The SQL statements and the embedded API share these functions. Each change of the catalog list
//! also changes the internal table `__beacon_catalogs`, under one lock.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use beacon_catalog::attached_catalogs::{
    attach_catalog, attach_lock, check_catalog_name, default_catalog, detach_catalog,
    replace_catalog,
};
use beacon_catalog::catalog_definition::{find_secret, CatalogDefinition, StoredCredential};
use beacon_catalog::catalog_type::{catalog_types, open_catalog, CatalogSource};
use beacon_catalog::stored_catalog::{ConnectLimits, StoredCatalog};
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use beacon_local_catalog::schema_persistence::load_unloaded_views;
use beacon_object_store::secrets::secret_store;
use datafusion::catalog::CatalogProvider;
use datafusion::prelude::SessionContext;
use futures::future::join_all;

use crate::definition_table::DefinitionTable;

const CATALOGS: DefinitionTable = DefinitionTable("__beacon_catalogs");

/// Create the catalogs table if it does not exist.
pub async fn ensure_catalogs_table(session: &Arc<SessionContext>) -> anyhow::Result<()> {
    CATALOGS.ensure(session).await
}

/// What an `ATTACH` asks for. `Debug` shows no secret value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct AttachRequest {
    pub(crate) name: String,
    pub(crate) catalog_type: String,
    pub(crate) source: CatalogSource,
    /// The name of the secret in the options.
    secret: Option<String>,
}

impl AttachRequest {
    /// The request of `ATTACH '<url>' AS <name> WITH (<options>)`.
    ///
    /// The option `type` selects the catalog type. Without it, the catalog is a remote Beacon. The
    /// type reads the other options, except `secret`.
    ///
    /// # Errors
    ///
    /// Returns an error for an unknown type, for a URL or an option that the type refuses, and for
    /// a `secret` together with another credential.
    pub fn new(
        session: &SessionContext,
        name: &str,
        url: &str,
        options: HashMap<String, String>,
    ) -> anyhow::Result<Self> {
        let mut lower = BTreeMap::new();
        for (option, value) in options {
            let option = option.to_ascii_lowercase();
            anyhow::ensure!(
                !lower.contains_key(&option),
                "the ATTACH has the option '{option}' two times"
            );
            lower.insert(option, value);
        }
        let types = catalog_types(session)?;
        let catalog_type = types.select(lower.remove("type").as_deref())?;
        let secret = lower.remove("secret");
        let source = catalog_type.source(url, lower)?;
        anyhow::ensure!(
            secret.is_none() || source.credential.is_empty(),
            "ATTACH takes either a `secret` or inline credentials, not both"
        );
        Ok(Self {
            name: name.to_string(),
            catalog_type: catalog_type.name().to_string(),
            source,
            secret,
        })
    }
}

/// Attaches a catalog and stores its definition, so the next start attaches it again.
///
/// The same `ATTACH` again connects again and stores its credential. The name, the URL and the
/// options must be equal to those of the stored catalog.
///
/// # Errors
///
/// Returns an error when the name is not valid, when another catalog has the name, when the secret
/// does not exist, when the catalog does not open, or when the row does not store.
pub async fn attach(session: &Arc<SessionContext>, request: AttachRequest) -> anyhow::Result<()> {
    let AttachRequest {
        name,
        catalog_type,
        mut source,
        secret,
    } = request;
    let types = catalog_types(session)?;
    let catalog_type = types.select(Some(&catalog_type))?;
    let secrets = secret_store(session)?;
    let mut definition = CatalogDefinition::new(catalog_type.name(), &source);

    let stored = CATALOGS.load(session, &name).await?;
    let same = name != default_catalog(session)
        && session.catalog(&name).is_some()
        && has_target(stored.as_deref(), &definition);
    if !same {
        check_catalog_name(session, &name)?;
    }

    let mut persistent = false;
    if let Some(secret) = &secret {
        let found = find_secret(catalog_type.as_ref(), &secrets, secret)?;
        persistent = found.persistent;
        source.credential = found.options.into();
    }
    definition.credential = match secret {
        Some(secret) if persistent => StoredCredential::Secret(secret),
        // A session secret is gone after a restart, so the row holds its credential.
        _ => StoredCredential::new(&source, secrets.master_key())?,
    };
    // The connect runs without the lock, so a slow remote does not stop another `ATTACH`.
    let catalog = open_catalog(catalog_type.as_ref(), &source).await?;

    // A task of its own completes when the query is cancelled, so the list and the row agree.
    tokio::spawn(register(session.clone(), name, definition, catalog, same))
        .await
        .context("the ATTACH did not complete")?
}

/// Adds or replaces the opened catalog, and stores its row.
async fn register(
    session: Arc<SessionContext>,
    name: String,
    definition: CatalogDefinition,
    catalog: Arc<dyn CatalogProvider>,
    same: bool,
) -> anyhow::Result<()> {
    let lock = attach_lock(&session)?;
    let _guard = lock.0.lock().await;
    let json = serde_json::to_string(&definition)?;
    if same {
        // A `DETACH` during the connect deleted the row.
        let stored = CATALOGS.load(&session, &name).await?;
        let changed =
            format!("the catalog '{name}' changed during the ATTACH; run the statement again");
        anyhow::ensure!(has_target(stored.as_deref(), &definition), "{changed}");
        CATALOGS.save(&session, &name, &json).await?;
        anyhow::ensure!(replace_catalog(&session, &name, catalog)?, "{changed}");
    } else {
        attach_catalog(&session, &name, catalog)?;
        if let Err(error) = CATALOGS.save(&session, &name, &json).await {
            detach_catalog(&session, &name)?;
            return Err(error.context(format!("failed to store the catalog '{name}'")));
        }
    }
    if matches!(definition.credential, StoredCredential::ClearText(_)) {
        tracing::warn!(
            "the credential of the catalog '{name}' is stored as clear text, because no master key is set"
        );
    }
    Ok(())
}

/// Whether `stored` is the readable JSON of a row with the target of `definition`.
fn has_target(stored: Option<&str>, definition: &CatalogDefinition) -> bool {
    let Some(stored) = stored else {
        return false;
    };
    match serde_json::from_str::<CatalogDefinition>(stored) {
        Ok(stored) => stored.same_target(definition),
        Err(_) => false,
    }
}

/// Detaches the catalog `name` and deletes its row. Returns whether there was a catalog or a row.
///
/// # Errors
///
/// Returns an error for the default catalog, and when the row does not go. The catalog then stays.
pub async fn detach(session: &Arc<SessionContext>, name: &str) -> anyhow::Result<bool> {
    if name == default_catalog(session) {
        return detach_catalog(session, name);
    }
    let lock = attach_lock(session)?;
    let _guard = lock.0.lock().await;
    // The row goes first, so a second `DETACH` completes a cancelled one.
    let stored = CATALOGS
        .delete(session, name)
        .await
        .with_context(|| format!("failed to remove the stored catalog '{name}'"))?;
    let attached = detach_catalog(session, name)?;
    Ok(stored || attached)
}

/// Attaches each stored catalog again, and then loads the views that need one. A catalog that does
/// not connect keeps its name.
///
/// The connects run in parallel on `runtime`. This waits at most `limits.start` for all of this, and
/// work that takes longer continues.
pub async fn attach_stored_catalogs(
    session: &Arc<SessionContext>,
    cell: &SessionCell,
    runtime: &tokio::runtime::Handle,
    limits: ConnectLimits,
) {
    let rows = match CATALOGS.rows(session).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::error!("Beacon starts without its stored catalogs: {error:#}");
            Vec::new()
        }
    };
    let mut catalogs = Vec::new();
    for (name, definition) in rows {
        let catalog = StoredCatalog::new(&name, &definition, cell.clone(), limits);
        match attach_catalog(session, &name, catalog.clone()) {
            Ok(()) => catalogs.push(catalog),
            Err(error) => tracing::error!("Skipped the stored catalog '{name}': {error:#}"),
        }
    }
    let connects = runtime.spawn(connect_all(catalogs, cell.clone(), limits.attempt));
    // A dropped handle does not stop its task.
    let _ = tokio::time::timeout(limits.start, connects).await;
}

/// Connects each of `catalogs`, and then loads the views that did not load before them.
async fn connect_all(catalogs: Vec<Arc<StoredCatalog>>, cell: SessionCell, limit: Duration) {
    let mut connects = Vec::new();
    for catalog in &catalogs {
        connects.push(catalog.connect());
    }
    // Each catalog logs its own failure.
    join_all(connects).await;
    // No session is held before this point, so a closed database frees its file.
    let Ok(session) = upgrade_session(&cell, "stored views") else {
        return;
    };
    let _ = tokio::time::timeout(limit, load_unloaded_views(&session)).await;
}
