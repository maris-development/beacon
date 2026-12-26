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
    /// Set after a failed connection. Before this time, `connect` does not try again.
    next_try: Mutex<Option<Instant>>,
}

impl fmt::Debug for StoredCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredCatalog")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl StoredCatalog {
    /// The catalog `name` with the JSON of its row. A JSON that is not readable fails the connect.
    pub fn new(
        name: &str,
        definition: &str,
        session: SessionCell,
        limits: ConnectLimits,
    ) -> Arc<Self> {
        let definition = match serde_json::from_str(definition) {
            Ok(definition) => Ok(definition),
            Err(error) => Err(error.to_string()),
        };
        Arc::new_cyclic(|this| Self {
            name: name.to_string(),
            definition,
            session,
            limits,
            this: this.clone(),
            connected: OnceCell::new(),
            next_try: Mutex::new(None),
        })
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
        if self.waits_for_next_try() {
            return Err(self.unavailable(CONNECTION_FAILED));
        }
        let (catalog_type, source) = self.prepare()?;
        // The session is not held here, because a remote can take the full limit.
        let opened = tokio::time::timeout(
            self.limits.attempt,
            open_catalog(catalog_type.as_ref(), &source),
        )
        .await;
        let reason = match opened {
            Ok(Ok(catalog)) => {
                tracing::info!(catalog = %self.name, "the stored catalog is attached");
                return Ok(catalog);
            }
            Ok(Err(error)) => format!("{error:#}"),
            Err(_) => format!(
                "the remote '{}' did not answer in {:?}",
                source.url, self.limits.attempt
            ),
        };
        *self.next_try.lock() = Some(Instant::now() + self.limits.retry);
        Err(self.fail(CONNECTION_FAILED, &reason))
    }

    /// The type and the source of the catalog. Each failure here needs no network, so it has no wait.
    fn prepare(&self) -> anyhow::Result<(Arc<dyn CatalogType>, CatalogSource)> {
        let definition = match &self.definition {
            Ok(definition) => definition,
            Err(reason) => return Err(self.fail(NOT_READABLE, reason)),
        };
        let session = upgrade_session(&self.session, "attached catalog")?;
        let types = catalog_types(&session)?;
        let Some(catalog_type) = types.by_name(&definition.catalog_type) else {
            let reason = format!("unknown catalog type '{}'", definition.catalog_type);
            return Err(self.fail(UNKNOWN_TYPE, &reason));
        };
        let mut source = match catalog_type.source(&definition.url, definition.options.clone()) {
            Ok(source) => source,
            Err(error) => return Err(self.fail(NOT_READABLE, &format!("{error:#}"))),
        };
        if !source.credential.is_empty() {
            return Err(self.fail(NOT_READABLE, "the URL or the options have a credential"));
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
                return Err(self.fail(short, &format!("{error:#}")));
            }
        }
        Ok((catalog_type.clone(), source))
    }

    /// Logs the full `reason`, which can hold an address, and returns the error with the short one.
    fn fail(&self, short: &str, reason: &str) -> anyhow::Error {
        tracing::warn!(catalog = %self.name, "the stored catalog is not available: {reason}");
        self.unavailable(short)
    }

    fn waits_for_next_try(&self) -> bool {
        match *self.next_try.lock() {
            Some(next_try) => Instant::now() < next_try,
            None => false,
        }
    }

    fn unavailable(&self, short: &str) -> anyhow::Error {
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
