//! One lock for each table name of a catalog.

use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use datafusion::common::TableReference;
use parking_lot::Mutex;
use tokio::sync::OwnedMutexGuard;
use tokio::time::timeout;

/// A longer wait goes to the log.
const LONG_WAIT: Duration = Duration::from_secs(1);

/// A table name that no other statement can change. The drop of this value frees the name.
///
/// The lock is not re-entrant: a statement that has a name must not lock it again.
pub(crate) type LockedName = OwnedMutexGuard<()>;

/// The locks of a catalog. A clone shares them.
///
/// The key is the table name without its schema, because the default schema of a session is not
/// known here. Two tables with one name in two schemas then wait for each other.
#[derive(Debug, Clone, Default)]
pub(crate) struct NameLocks(Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>);

impl NameLocks {
    /// Waits until no other statement changes `table`, and locks its name.
    pub(crate) async fn lock(&self, table: &TableReference) -> LockedName {
        let lock = self
            .0
            .lock()
            .entry(table.table().to_string())
            .or_default()
            .clone();
        let mut locked = pin!(lock.lock_owned());
        if let Ok(name) = timeout(LONG_WAIT, &mut locked).await {
            return name;
        }
        tracing::info!(%table, "the statement waits for another statement on the same table name");
        locked.await
    }
}
