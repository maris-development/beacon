//! A stored catalog that has no connection yet.
//!
//! The start of Beacon adds one for each stored catalog, so a remote that is down keeps its name.
//! The first query that names the catalog connects it again.

use std::fmt;
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use beacon_remote::RemoteCredential;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result as DFResult};
use parking_lot::Mutex;
use tokio::time::Instant;

use crate::attached_catalogs::replace_catalog;
use crate::catalog_definition::{CatalogDefinition, StoredCredential, REMOTE_CATALOG_TYPE};
use crate::remote_catalog::open_catalog;
use crate::secret_persistence::secret_store;

const NOT_READABLE: &str = "its stored definition is not readable";
const UNKNOWN_TYPE: &str = "its type is unknown";
const NO_SECRET: &str = "its secret does not exist";
const NOT_USABLE: &str = "its credential is not usable; run the same ATTACH again";
const CONNECTION_FAILED: &str = "the connection to the remote failed";

/// The time limits for the connection of the stored catalogs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectLimits {
    /// How long the start of Beacon waits for all catalogs together.
    pub start: Duration,
    /// How long one try can take.
    pub attempt: Duration,
    /// The time between a failed connection and the next try.
    pub retry: Duration,
}

impl Default for ConnectLimits {
    fn default() -> Self {
        Self {
            start: Duration::from_secs(5),
            attempt: Duration::from_secs(30),
            retry: Duration::from_secs(10),
        }
    }
}

/// The last failure of a catalog.
struct Failure {
    /// The text for each user. It has no address and no name of a secret.
    short: &'static str,
    /// The full text, for the super-user.
    reason: String,
    /// `None` permits the next try at once.
    next_try: Option<Instant>,
}

/// A stored catalog without a connection. [`Self::connect`] puts the real catalog in its place.
pub struct UnavailableCatalog {
    name: String,
    definition: Result<CatalogDefinition, String>,
    /// Weak, so a connect does not keep a closed database open.
    session: SessionCell,
    limits: ConnectLimits,
    /// For the schemas, which hold this catalog.
    this: Weak<Self>,
    /// Held during a try, so other queries wait for its result.
    attempt: tokio::sync::Mutex<()>,
    failure: Mutex<Option<Failure>>,
}

impl fmt::Debug for UnavailableCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UnavailableCatalog")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl UnavailableCatalog {
    /// The catalog `name`. A row that is not readable gives an `Err` as its `definition`.
    pub fn new(
        name: String,
        definition: anyhow::Result<CatalogDefinition>,
        session: SessionCell,
        limits: ConnectLimits,
    ) -> Arc<Self> {
        let definition = match definition {
            Ok(definition) => Ok(definition),
            Err(error) => Err(format!("{error:#}")),
        };
        Arc::new_cyclic(|this| Self {
            name,
            definition,
            session,
            limits,
            this: this.clone(),
            attempt: tokio::sync::Mutex::new(()),
            failure: Mutex::new(None),
        })
    }

    /// The full reason of the last failure. It can hold an address, so only the super-user sees it.
    pub fn reason(&self) -> Option<String> {
        self.failure
            .lock()
            .as_ref()
            .map(|failure| failure.reason.clone())
    }

    /// Opens the catalog, puts it in the place of this one and returns it.
    ///
    /// # Errors
    ///
    /// Returns an error with a short reason when the catalog does not open, and also during the
    /// wait after a failed connection. Returns an error when the catalog is detached.
    pub async fn connect(&self) -> anyhow::Result<Arc<dyn CatalogProvider>> {
        let this = self.this.upgrade().with_context(|| self.detached())?;
        // A task of its own completes when the query is cancelled, so its failure starts the wait.
        tokio::spawn(this.try_connect())
            .await
            .context("the connection did not complete")?
    }

    async fn try_connect(self: Arc<Self>) -> anyhow::Result<Arc<dyn CatalogProvider>> {
        let _attempt = self.attempt.lock().await;
        if let Some(present) = self.present()? {
            return Ok(present);
        }
        if let Some(error) = self.recent_failure() {
            return Err(error);
        }
        let (definition, credential) = self.prepare()?;
        // The session is not held here, because a remote can take the full limit.
        let opened =
            tokio::time::timeout(self.limits.attempt, open_catalog(definition, credential)).await;
        let next_try = Some(Instant::now() + self.limits.retry);
        let catalog = match opened {
            Ok(Ok(catalog)) => catalog,
            Ok(Err(error)) => {
                return Err(self.fail(CONNECTION_FAILED, format!("{error:#}"), next_try))
            }
            Err(_) => {
                let reason = format!(
                    "the remote '{}' did not answer in {:?}",
                    definition.url, self.limits.attempt
                );
                return Err(self.fail(CONNECTION_FAILED, reason, next_try));
            }
        };
        let session = upgrade_session(&self.session, "attached catalog")?;
        if replace_catalog(&session, &self.name, Some(self.address()), catalog.clone())? {
            tracing::info!(catalog = %self.name, "the stored catalog is attached");
            return Ok(catalog);
        }
        self.present()?.with_context(|| self.detached())
    }

    /// The catalog that has the name of this one now, or `None` when it is still this one.
    fn present(&self) -> anyhow::Result<Option<Arc<dyn CatalogProvider>>> {
        let session = upgrade_session(&self.session, "attached catalog")?;
        let catalog = session
            .catalog(&self.name)
            .with_context(|| self.detached())?;
        if std::ptr::addr_eq(Arc::as_ptr(&catalog), self.address()) {
            return Ok(None);
        }
        Ok(Some(catalog))
    }

    fn address(&self) -> *const () {
        std::ptr::from_ref(self).cast()
    }

    fn detached(&self) -> String {
        format!("no catalog named '{}'", self.name)
    }

    /// The definition and its credential. Each failure here needs no network, so it has no wait.
    fn prepare(&self) -> anyhow::Result<(&CatalogDefinition, RemoteCredential)> {
        let definition = match &self.definition {
            Ok(definition) => definition,
            Err(reason) => return Err(self.fail(NOT_READABLE, reason.clone(), None)),
        };
        if definition.catalog_type != REMOTE_CATALOG_TYPE {
            let reason = format!("unknown catalog type '{}'", definition.catalog_type);
            return Err(self.fail(UNKNOWN_TYPE, reason, None));
        }
        let session = upgrade_session(&self.session, "attached catalog")?;
        let secrets = secret_store(&session)?;
        match definition
            .credential
            .resolve(&secrets, &definition.url, definition.tls())
        {
            Ok(credential) => Ok((definition, credential)),
            Err(error) => {
                let short = match &definition.credential {
                    StoredCredential::Secret(name) if secrets.get(name).is_none() => NO_SECRET,
                    _ => NOT_USABLE,
                };
                Err(self.fail(short, format!("{error:#}"), None))
            }
        }
    }

    /// Stores and logs a failure, and returns its short error.
    fn fail(
        &self,
        short: &'static str,
        reason: String,
        next_try: Option<Instant>,
    ) -> anyhow::Error {
        tracing::warn!(catalog = %self.name, "the stored catalog is not available: {reason}");
        *self.failure.lock() = Some(Failure {
            short,
            reason,
            next_try,
        });
        self.short_error(short)
    }

    /// The error of the last try, during the wait before the next one.
    fn recent_failure(&self) -> Option<anyhow::Error> {
        let failure = self.failure.lock();
        let failure = failure.as_ref()?;
        if Instant::now() < failure.next_try? {
            return Some(self.short_error(failure.short));
        }
        None
    }

    fn short_error(&self, short: &str) -> anyhow::Error {
        anyhow::anyhow!("the catalog '{}' is not available: {short}", self.name)
    }
}

impl CatalogProvider for UnavailableCatalog {
    fn schema_names(&self) -> Vec<String> {
        Vec::new()
    }

    /// A schema for each name, because the real names are not known.
    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        Some(Arc::new(UnavailableSchema {
            catalog: self.this.upgrade()?,
            name: name.to_string(),
        }))
    }
}

/// A schema of an [`UnavailableCatalog`]. A table load connects the catalog.
#[derive(Debug)]
struct UnavailableSchema {
    catalog: Arc<UnavailableCatalog>,
    name: String,
}

#[async_trait]
impl SchemaProvider for UnavailableSchema {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let catalog = self
            .catalog
            .connect()
            .await
            .map_err(|error| DataFusionError::External(error.into()))?;
        match catalog.schema(&self.name) {
            Some(schema) => schema.table(name).await,
            None => Ok(None),
        }
    }

    fn table_exist(&self, _name: &str) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;

    use beacon_datafusion_ext::secrets::SecretStore;
    use datafusion::catalog::MemoryCatalogProvider;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;
    use crate::attached_catalogs::{attach_catalog, detach_catalog};

    fn session() -> (Arc<SessionContext>, SessionCell) {
        let config = SessionConfig::new()
            .with_default_catalog_and_schema("beacon", "public")
            .with_extension(Arc::new(SecretStore::new()));
        let session = Arc::new(SessionContext::new_with_config(config));
        let cell: SessionCell = Arc::new(OnceLock::new());
        cell.set(Arc::downgrade(&session)).unwrap();
        (session, cell)
    }

    fn attach_unavailable(
        session: &SessionContext,
        cell: SessionCell,
        url: &str,
        attempt: Duration,
    ) -> Arc<UnavailableCatalog> {
        let definition = CatalogDefinition::remote(url, StoredCredential::None, false);
        let limits = ConnectLimits {
            attempt,
            ..ConnectLimits::default()
        };
        let catalog = UnavailableCatalog::new("lake".to_string(), Ok(definition), cell, limits);
        attach_catalog(session, "lake", catalog.clone()).unwrap();
        catalog
    }

    /// A listener that never accepts. The system still completes the TCP connect.
    fn silent_remote() -> (std::net::TcpListener, String) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("beacon://{}", listener.local_addr().unwrap());
        (listener, url)
    }

    #[test]
    fn the_default_limits_are_those_of_the_design() {
        let limits = ConnectLimits::default();
        assert_eq!(limits.start, Duration::from_secs(5));
        assert_eq!(limits.attempt, Duration::from_secs(30));
        assert_eq!(limits.retry, Duration::from_secs(10));
    }

    #[tokio::test]
    async fn only_the_full_reason_has_the_address() {
        let (session, cell) = session();
        let (_listener, url) = silent_remote();
        let limit = Duration::from_millis(100);
        let catalog = attach_unavailable(&session, cell, &url, limit);
        let error = catalog.connect().await.unwrap_err().to_string();
        assert_eq!(
            error,
            "the catalog 'lake' is not available: the connection to the remote failed"
        );
        assert!(catalog.reason().unwrap().contains(&url));
    }

    #[tokio::test]
    async fn a_connect_holds_no_session() {
        let (session, cell) = session();
        let (_listener, url) = silent_remote();
        let catalog = attach_unavailable(&session, cell.clone(), &url, Duration::from_secs(60));
        let connect = tokio::spawn(async move { catalog.connect().await.map(|_| ()) });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!connect.is_finished());
        drop(session);
        assert!(cell.get().unwrap().upgrade().is_none());
        connect.abort();
    }

    #[tokio::test]
    async fn a_connect_returns_the_catalog_that_has_the_name_now() {
        let (session, cell) = session();
        let limit = Duration::from_millis(100);
        let catalog = attach_unavailable(&session, cell, "beacon://127.0.0.1:1", limit);

        let real: Arc<dyn CatalogProvider> = Arc::new(MemoryCatalogProvider::new());
        assert!(replace_catalog(&session, "lake", None, real.clone()).unwrap());
        assert!(Arc::ptr_eq(&catalog.connect().await.unwrap(), &real));

        detach_catalog(&session, "lake").unwrap();
        let error = catalog.connect().await.unwrap_err().to_string();
        assert_eq!(error, "no catalog named 'lake'");
        assert!(session.catalog("lake").is_none());
    }
}
