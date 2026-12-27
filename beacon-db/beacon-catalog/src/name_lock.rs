//! One lock for each table name of a catalog.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::common::TableReference;
use parking_lot::Mutex;
use tokio::sync::OwnedMutexGuard;

/// The locks of a catalog. A clone shares them.
///
/// The key is the table name without its schema, because the default schema of a session is not
/// known here. Two tables with one name in two schemas then wait for each other.
#[derive(Debug, Clone, Default)]
pub(crate) struct NameLocks(Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>);

impl NameLocks {
    pub(crate) async fn lock(&self, table: &TableReference) -> LockedName {
        let lock = self
            .0
            .lock()
            .entry(table.table().to_string())
            .or_default()
            .clone();
        LockedName {
            _guard: lock.lock_owned().await,
        }
    }
}

/// A table name that no other statement can change. The drop of this value frees the name.
///
/// The lock is not re-entrant: a statement that has a name must not lock it again.
#[must_use]
#[derive(Debug)]
pub struct LockedName {
    _guard: OwnedMutexGuard<()>,
}
