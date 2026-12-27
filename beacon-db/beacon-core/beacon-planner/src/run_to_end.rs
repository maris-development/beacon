//! Work that a cancel of its statement does not stop.

use std::future::Future;

use anyhow::Context;
use tracing::Instrument;

/// Runs `work` to its end in a task of its own, also when the statement is cancelled.
///
/// # Errors
///
/// Returns the error of `work`, or an error when it panics.
pub(crate) async fn run_to_end<T: Send + 'static>(
    work: impl Future<Output = anyhow::Result<T>> + Send + 'static,
) -> anyhow::Result<T> {
    // The span keeps the query id in the log lines of the task.
    tokio::spawn(work.in_current_span())
        .await
        .context("the statement did not complete")?
}
