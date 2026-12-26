//! `ATTACH`, `DETACH` and the attach of the stored catalogs at the start.
//!
//! The SQL statements and the embedded API share these functions. Each change of the catalog list
//! also changes the internal table `__beacon_catalogs`, under one lock.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use beacon_catalog::attached_catalogs::{
    attach_catalog, attach_lock, check_catalog_name, default_catalog, detach_catalog,
    replace_catalog,
};
use beacon_catalog::catalog_definition::{split_attach_url, CatalogDefinition, StoredCredential};
use beacon_catalog::remote_catalog::open_catalog;
use beacon_catalog::schema_persistence::load_unloaded_views;
use beacon_catalog::secret_persistence::secret_store;
pub use beacon_catalog::stored_catalog::ConnectLimits;
use beacon_catalog::stored_catalog::StoredCatalog;
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use beacon_remote_catalog::RemoteCredential;
use datafusion::catalog::CatalogProvider;
use datafusion::prelude::SessionContext;
use tokio::task::JoinHandle;

pub use crate::catalog_table::ensure_catalogs_table;
use crate::catalog_table::{self, CatalogRow};

/// The credential of an `ATTACH`.
#[derive(Debug, Clone)]
pub enum AttachCredential {
    /// From the statement itself, or anonymous.
    Inline(RemoteCredential),
    /// The name of a `TYPE BEACON` secret.
    Secret(String),
}

impl From<RemoteCredential> for AttachCredential {
    fn from(credential: RemoteCredential) -> Self {
        Self::Inline(credential)
    }
}

/// What an `ATTACH` asks for.
#[derive(Debug, Clone)]
pub struct AttachRequest {
    pub name: String,
    pub url: String,
    pub credential: AttachCredential,
    pub tls: bool,
}

/// Moves the credential of `url` out of it.
///
/// # Errors
///
/// Returns an error for a URL that is not valid, and when the URL and `credential` both have a
/// credential.
pub(crate) fn split_credential(
    url: &str,
    credential: AttachCredential,
) -> anyhow::Result<(String, AttachCredential)> {
    let (url, in_url) = split_attach_url(url)?;
    if in_url == RemoteCredential::Anonymous {
        return Ok((url, credential));
    }
    anyhow::ensure!(
        matches!(
            credential,
            AttachCredential::Inline(RemoteCredential::Anonymous)
        ),
        "the ATTACH has credentials in its URL and in its options; use one of them"
    );
    Ok((url, AttachCredential::Inline(in_url)))
}

/// Attaches a remote Beacon as a catalog and stores its definition, so the next start attaches it
/// again.
///
/// The same `ATTACH` again connects again and stores its credential. The name, the URL and the
/// options must be equal to those of the stored catalog.
///
/// # Errors
///
/// Returns an error when the name or the URL is not valid, when another catalog has the name, when
/// the secret does not exist, when the remote does not answer, or when the row does not store.
pub async fn attach(session: &Arc<SessionContext>, request: AttachRequest) -> anyhow::Result<()> {
    let AttachRequest {
        name,
        url,
        credential,
        tls,
    } = request;
    let (url, credential) = split_credential(&url, credential)?;
    let secrets = secret_store(session)?;
    let mut definition = CatalogDefinition::remote(&url, StoredCredential::None, tls);

    let row = catalog_table::load(session, &name).await?;
    let same = name != default_catalog(session)
        && session.catalog(&name).is_some()
        && has_target(row.as_ref(), &definition);
    if !same {
        check_catalog_name(session, &name)?;
    }

    let (credential, persistent) = match credential {
        AttachCredential::Inline(inline) => (inline, None),
        AttachCredential::Secret(secret) => {
            let found = secrets
                .get(&secret)
                .with_context(|| format!("no secret named '{secret}'"))?;
            let credential = RemoteCredential::from_secret(&found)?;
            (credential, found.persistent.then_some(secret))
        }
    };
    definition.credential = match persistent {
        Some(secret) => StoredCredential::Secret(secret),
        // A session secret is gone after a restart, so the row holds its credential.
        None => StoredCredential::from_inline(&credential, &url, tls, secrets.master_key())?,
    };
    // The connect runs without the lock, so a slow remote does not stop another `ATTACH`.
    let catalog = open_catalog(&definition, credential).await?;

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
    let _guard = lock.lock().await;
    if same {
        // A `DETACH` during the connect deleted the row.
        let row = catalog_table::load(&session, &name).await?;
        let changed =
            format!("the catalog '{name}' changed during the ATTACH; run the statement again");
        anyhow::ensure!(has_target(row.as_ref(), &definition), "{changed}");
        catalog_table::save(&session, &name, &definition).await?;
        anyhow::ensure!(replace_catalog(&session, &name, catalog)?, "{changed}");
    } else {
        attach_catalog(&session, &name, catalog)?;
        if let Err(error) = catalog_table::save(&session, &name, &definition).await {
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

/// Whether `row` is a readable row with the target of `definition`.
fn has_target(row: Option<&CatalogRow>, definition: &CatalogDefinition) -> bool {
    let Some(row) = row else {
        return false;
    };
    match CatalogDefinition::from_row(&row.catalog_type, &row.definition) {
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
    // A task of its own completes when the query is cancelled, so the list and the row agree.
    tokio::spawn(unregister(session.clone(), name.to_string()))
        .await
        .context("the DETACH did not complete")?
}

async fn unregister(session: Arc<SessionContext>, name: String) -> anyhow::Result<bool> {
    if name == default_catalog(&session) {
        return detach_catalog(&session, &name);
    }
    let lock = attach_lock(&session)?;
    let _guard = lock.lock().await;
    let stored = catalog_table::delete(&session, &name)
        .await
        .with_context(|| format!("failed to remove the stored catalog '{name}'"))?;
    let attached = detach_catalog(&session, &name)?;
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
    let rows = match catalog_table::load_all(session).await {
        Ok(rows) => rows,
        Err(error) => {
            tracing::error!("Beacon starts without its stored catalogs: {error:#}");
            Vec::new()
        }
    };
    let mut connects = Vec::new();
    for row in rows {
        let definition = CatalogDefinition::from_row(&row.catalog_type, &row.definition);
        let catalog = StoredCatalog::new(row.name.clone(), definition, cell.clone(), limits);
        if let Err(error) = attach_catalog(session, &row.name, catalog.clone()) {
            tracing::error!("Skipped the stored catalog '{}': {error:#}", row.name);
            continue;
        }
        connects.push(runtime.spawn(connect(catalog)));
    }
    let views = runtime.spawn(load_views(connects, cell.clone(), limits.attempt));
    // A dropped handle does not stop its task.
    let _ = tokio::time::timeout(limits.start, views).await;
}

/// Loads the views that did not load before the catalogs, after the end of each connect.
async fn load_views(connects: Vec<JoinHandle<()>>, cell: SessionCell, limit: Duration) {
    for task in connects {
        let _ = task.await;
    }
    // No session is held before this point, so a closed database frees its file.
    let Ok(session) = upgrade_session(&cell, "stored views") else {
        return;
    };
    let _ = tokio::time::timeout(limit, load_unloaded_views(&session)).await;
}

/// Connects `catalog`. It logs its own failure.
async fn connect(catalog: Arc<StoredCatalog>) {
    let _ = catalog.connect().await;
}
