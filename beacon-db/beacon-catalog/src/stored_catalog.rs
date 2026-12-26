//! A stored catalog, which connects one time.
//!
//! The start of Beacon adds one for each stored catalog, so a remote that is down keeps its name.
//! The start then connects each one, and a query that names the catalog connects it when the start
//! did not.

use std::fmt;
use std::sync::{Arc, Weak};
use std::time::Duration;

use anyhow::Context as _;
use async_trait::async_trait;
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};
use beacon_object_store::secrets::secret_store;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::error::{DataFusionError, Result as DFResult};
use parking_lot::Mutex;
use tokio::sync::OnceCell;
use tokio::time::Instant;

use crate::catalog_definition::{CatalogDefinition, StoredCredential};
use crate::catalog_type::{catalog_types, open_catalog, CatalogSource, CatalogType};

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

/// A stored catalog. It stays in the catalog list, and [`Self::connect`] fills in the real catalog.
pub struct StoredCatalog {
    name: String,
    definition: Result<CatalogDefinition, String>,
    /// Weak, so a connect does not keep a closed database open.
    session: SessionCell,
    limits: ConnectLimits,
    /// For the schemas, which hold this catalog.
    this: Weak<Self>,
    /// Empty until a connect succeeds. A failure leaves it empty, so a later query tries again.
    connected: OnceCell<Arc<dyn CatalogProvider>>,
    failure: Mutex<Option<Failure>>,
}

impl fmt::Debug for StoredCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredCatalog")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl StoredCatalog {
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
            connected: OnceCell::new(),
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

    /// Whether the catalog has its connection.
    pub fn is_connected(&self) -> bool {
        self.connected.initialized()
    }

    /// The real catalog. The first call opens it, and the other calls wait for the result.
    ///
    /// # Errors
    ///
    /// Returns an error with a short reason when the catalog does not open, and also during the
    /// wait after a failed connection.
    pub async fn connect(&self) -> anyhow::Result<Arc<dyn CatalogProvider>> {
        if let Some(catalog) = self.connected.get() {
            return Ok(catalog.clone());
        }
        let this = self.this.upgrade().context("the catalog is gone")?;
        // A task of its own completes when the query is cancelled, so its failure starts the wait.
        tokio::spawn(this.open_once())
            .await
            .context("the connection did not complete")?
    }

    async fn open_once(self: Arc<Self>) -> anyhow::Result<Arc<dyn CatalogProvider>> {
        let catalog = self.connected.get_or_try_init(|| self.open()).await?;
        Ok(catalog.clone())
    }

    async fn open(&self) -> anyhow::Result<Arc<dyn CatalogProvider>> {
        if let Some(error) = self.recent_failure() {
            return Err(error);
        }
        let (catalog_type, source) = self.prepare()?;
        // The session is not held here, because a remote can take the full limit.
        let opened = tokio::time::timeout(
            self.limits.attempt,
            open_catalog(catalog_type.as_ref(), &source),
        )
        .await;
        let next_try = Some(Instant::now() + self.limits.retry);
        match opened {
            Ok(Ok(catalog)) => {
                tracing::info!(catalog = %self.name, "the stored catalog is attached");
                *self.failure.lock() = None;
                Ok(catalog)
            }
            Ok(Err(error)) => Err(self.fail(CONNECTION_FAILED, format!("{error:#}"), next_try)),
            Err(_) => {
                let reason = format!(
                    "the remote '{}' did not answer in {:?}",
                    source.url, self.limits.attempt
                );
                Err(self.fail(CONNECTION_FAILED, reason, next_try))
            }
        }
    }

    /// The type and the source of the catalog. Each failure here needs no network, so it has no wait.
    fn prepare(&self) -> anyhow::Result<(Arc<dyn CatalogType>, CatalogSource)> {
        let definition = match &self.definition {
            Ok(definition) => definition,
            Err(reason) => return Err(self.fail(NOT_READABLE, reason.clone(), None)),
        };
        let session = upgrade_session(&self.session, "attached catalog")?;
        let types = catalog_types(&session)?;
        let Some(catalog_type) = types.by_name(&definition.catalog_type) else {
            let reason = format!("unknown catalog type '{}'", definition.catalog_type);
            return Err(self.fail(UNKNOWN_TYPE, reason, None));
        };
        let mut source = match catalog_type.source(&definition.url, definition.options.clone()) {
            Ok(source) => source,
            Err(error) => return Err(self.fail(NOT_READABLE, format!("{error:#}"), None)),
        };
        if !source.credential.is_empty() {
            let reason = "the URL or the options have a credential".to_string();
            return Err(self.fail(NOT_READABLE, reason, None));
        }
        let secrets = secret_store(&session)?;
        let credential = &definition.credential;
        match credential.resolve(catalog_type.as_ref(), &source, &secrets) {
            Ok(credential) => source.credential = credential,
            Err(error) => {
                let short = match credential {
                    StoredCredential::Secret(name) if secrets.get(name).is_none() => NO_SECRET,
                    _ => NOT_USABLE,
                };
                return Err(self.fail(short, format!("{error:#}"), None));
            }
        }
        Ok((catalog_type.clone(), source))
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

impl CatalogProvider for StoredCatalog {
    /// The listings start no connect, so there are no names before it.
    fn schema_names(&self) -> Vec<String> {
        match self.connected.get() {
            Some(catalog) => catalog.schema_names(),
            None => Vec::new(),
        }
    }

    /// Before the connect there is a schema for each name, because the real names are not known.
    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        if let Some(catalog) = self.connected.get() {
            return catalog.schema(name);
        }
        Some(Arc::new(StoredSchema {
            catalog: self.this.upgrade()?,
            name: name.to_string(),
        }))
    }
}

/// A schema of a [`StoredCatalog`] before its connect. A table load connects the catalog.
#[derive(Debug)]
struct StoredSchema {
    catalog: Arc<StoredCatalog>,
    name: String,
}

#[async_trait]
impl SchemaProvider for StoredSchema {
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

    use beacon_object_store::SecretStore;
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;
    use crate::attached_catalogs::attach_catalog;
    use crate::catalog_type::tests::Silent;
    use crate::catalog_type::CatalogTypes;

    const URL: &str = "silent://h:1";

    fn session() -> (Arc<SessionContext>, SessionCell) {
        let config = SessionConfig::new()
            .with_default_catalog_and_schema("beacon", "public")
            .with_extension(Arc::new(SecretStore::new()))
            .with_extension(Arc::new(CatalogTypes::new(Arc::new(Silent("silent", &[])))));
        let session = Arc::new(SessionContext::new_with_config(config));
        let cell: SessionCell = Arc::new(OnceLock::new());
        cell.set(Arc::downgrade(&session)).unwrap();
        (session, cell)
    }

    fn attach_stored(
        session: &SessionContext,
        cell: SessionCell,
        attempt: Duration,
    ) -> Arc<StoredCatalog> {
        let definition = CatalogDefinition::new("silent", &CatalogSource::new(URL));
        let limits = ConnectLimits {
            attempt,
            ..ConnectLimits::default()
        };
        let catalog = StoredCatalog::new("lake".to_string(), Ok(definition), cell, limits);
        attach_catalog(session, "lake", catalog.clone()).unwrap();
        catalog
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
        let catalog = attach_stored(&session, cell, Duration::from_millis(100));
        let error = catalog.connect().await.unwrap_err().to_string();
        assert_eq!(
            error,
            "the catalog 'lake' is not available: the connection to the remote failed"
        );
        assert!(catalog.reason().unwrap().contains(URL));
    }

    #[tokio::test]
    async fn a_connect_holds_no_session() {
        let (session, cell) = session();
        let catalog = attach_stored(&session, cell.clone(), Duration::from_secs(60));
        let connect = tokio::spawn(async move { catalog.connect().await.map(|_| ()) });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!connect.is_finished());
        drop(session);
        assert!(cell.get().unwrap().upgrade().is_none());
        connect.abort();
    }
}
