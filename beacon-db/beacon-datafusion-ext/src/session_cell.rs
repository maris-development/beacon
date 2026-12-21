//! A late-filled, weak handle to the [`SessionContext`].
//!
//! The session state owns the planner, the catalog services and the system
//! tables, and each of those needs the full `SessionContext` for its work
//! (`register_table`, catalog access). So each one gets an empty cell at
//! construction, and the runtime fills the cell right after the context exists.
//! The reference is weak: a strong one forms a context -> state -> service ->
//! context cycle that keeps the database file open.

use std::sync::{Arc, OnceLock, Weak};

use datafusion::prelude::SessionContext;

/// A late-filled, weak reference to the session.
pub type SessionCell = Arc<OnceLock<Weak<SessionContext>>>;

/// Create an empty [`SessionCell`] to be filled once the context exists.
pub fn new_session_cell() -> SessionCell {
    Arc::new(OnceLock::new())
}

/// The session in `cell`, or an error that names `who` when it is gone.
///
/// # Errors
///
/// Returns an error when the cell is empty or the session was dropped.
pub fn upgrade_session(cell: &SessionCell, who: &str) -> anyhow::Result<Arc<SessionContext>> {
    cell.get()
        .and_then(Weak::upgrade)
        .ok_or_else(|| anyhow::anyhow!("{who}: beacon session context is unavailable"))
}
