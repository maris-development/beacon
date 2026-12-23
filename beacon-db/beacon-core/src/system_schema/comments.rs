//! `beacon.system.comments` — every table and column comment as SQL.
//!
//! One row for each comment. A table comment has a `NULL` `column_name`. A comment on a column
//! that no longer exists, or on a table of a detached catalog, still shows here and can be
//! removed with `COMMENT ON ... IS NULL`.

use std::sync::Arc;

use datafusion::error::DataFusionError;

use super::table::{Snapshot, SystemTable};
use crate::statement_plan::comments::{all_comments, comments_schema};
use beacon_datafusion_ext::session_cell::{upgrade_session, SessionCell};

/// `beacon.system.comments` — read from the internal table `__beacon_comments` at scan time.
pub(super) fn comments_table(session: SessionCell) -> SystemTable {
    let snapshot: Snapshot = Arc::new(move || {
        let session = session.clone();
        Box::pin(async move {
            let ctx = upgrade_session(&session, "beacon.system.comments")
                .map_err(|error| DataFusionError::External(error.into()))?;
            all_comments(&ctx)
                .await
                .map_err(|error| DataFusionError::External(error.into()))
        })
    });
    SystemTable::new(comments_schema(), snapshot)
}
