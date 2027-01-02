//! The queries that run now, and the way to cancel one.
//!
//! [`Runtime::run_query`](crate::runtime::Runtime::run_query) registers each
//! query before it plans it. The entry lives as long as its [`LiveQueryGuard`].
//! A read of the registry takes one lock and no `await`, so it answers also
//! when every query worker is busy.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;

use crate::metrics::MetricsTracker;
use crate::query_cpu::QueryCpuMeter;

/// Where a live query is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum QueryState {
    /// The query has no physical plan yet.
    Planning,
    /// The query executes, or its client drains the result.
    Running,
    /// The token fired and the query has not ended yet.
    Cancelling,
}

impl QueryState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Planning => "planning",
            Self::Running => "running",
            Self::Cancelling => "cancelling",
        }
    }

    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Planning,
            1 => Self::Running,
            _ => Self::Cancelling,
        }
    }
}

/// One live query at the moment of the read.
#[derive(Clone, Debug, serde::Serialize)]
pub struct RunningQuery {
    pub query_id: uuid::Uuid,
    /// The principal that runs the query. `anonymous` without an identity.
    pub username: String,
    pub state: QueryState,
    pub started_at: chrono::DateTime<chrono::Utc>,
    pub elapsed_ms: u64,
    pub cpu_time_ms: u64,
    /// The rows that the scans have read.
    pub input_rows: u64,
    /// The bytes that the scans have read, for scans that count them.
    pub input_bytes: u64,
    /// The rows that the client has received.
    pub result_num_rows: u64,
    pub query: serde_json::Value,
}

/// The state of one live query that the registry shares with its guard.
#[derive(Debug)]
struct LiveQuery {
    query_id: uuid::Uuid,
    username: String,
    query: serde_json::Value,
    started_at: chrono::DateTime<chrono::Utc>,
    start: Instant,
    state: AtomicU8,
    cpu_meter: Arc<QueryCpuMeter>,
    tracker: OnceLock<Arc<MetricsTracker>>,
    /// True for a write statement, which completes when its caller leaves.
    outlives_caller: AtomicBool,
}

impl LiveQuery {
    fn cancel(&self) {
        self.state
            .store(QueryState::Cancelling as u8, Ordering::Release);
        self.cpu_meter.cancellation().cancel();
    }

    fn snapshot(&self) -> RunningQuery {
        let (input_rows, input_bytes) = self
            .tracker
            .get()
            .map_or((0, 0), |tracker| tracker.live_input());
        RunningQuery {
            query_id: self.query_id,
            username: self.username.clone(),
            state: QueryState::from_u8(self.state.load(Ordering::Acquire)),
            started_at: self.started_at,
            elapsed_ms: self.start.elapsed().as_millis() as u64,
            cpu_time_ms: self.cpu_meter.used().as_millis() as u64,
            input_rows,
            input_bytes,
            result_num_rows: self
                .tracker
                .get()
                .map_or(0, |tracker| tracker.result_rows.load(Ordering::Relaxed)),
            query: self.query.clone(),
        }
    }
}

/// The live queries of one runtime.
#[derive(Debug, Default)]
pub struct QueryRegistry {
    queries: RwLock<HashMap<uuid::Uuid, Arc<LiveQuery>>>,
}

impl QueryRegistry {
    /// Adds the query. The guard removes it and fires its token on drop.
    pub(crate) fn register(
        self: &Arc<Self>,
        query_id: uuid::Uuid,
        username: &str,
        query: serde_json::Value,
        cpu_meter: Arc<QueryCpuMeter>,
    ) -> LiveQueryGuard {
        let username = if username.is_empty() {
            "anonymous"
        } else {
            username
        };
        let query = Arc::new(LiveQuery {
            query_id,
            username: username.to_string(),
            query,
            started_at: chrono::Utc::now(),
            start: Instant::now(),
            state: AtomicU8::new(QueryState::Planning as u8),
            cpu_meter,
            tracker: OnceLock::new(),
            outlives_caller: AtomicBool::new(false),
        });
        self.queries.write().insert(query_id, query.clone());
        LiveQueryGuard {
            registry: self.clone(),
            query,
            finished: false,
        }
    }

    /// The live queries, oldest first.
    pub fn list(&self) -> Vec<RunningQuery> {
        // A snapshot walks the plan, so it runs without the lock.
        let live: Vec<Arc<LiveQuery>> = self.queries.read().values().cloned().collect();
        let mut queries: Vec<RunningQuery> = live.iter().map(|query| query.snapshot()).collect();
        queries.sort_by_key(|query| query.started_at);
        queries
    }

    /// The live query `query_id`, or `None` when it ended or never existed.
    pub fn get(&self, query_id: uuid::Uuid) -> Option<RunningQuery> {
        let query = self.queries.read().get(&query_id).cloned()?;
        Some(query.snapshot())
    }

    /// Fires the token of `query_id`. Returns `false` for an id that is not live.
    pub fn cancel(&self, query_id: uuid::Uuid) -> bool {
        let Some(query) = self.queries.read().get(&query_id).cloned() else {
            return false;
        };
        query.cancel();
        true
    }

    /// Cancels `query_id` because its caller left. A write statement continues,
    /// so a lost connection never leaves it half applied.
    pub(crate) fn cancel_abandoned(&self, query_id: uuid::Uuid) {
        let Some(query) = self.queries.read().get(&query_id).cloned() else {
            return;
        };
        if !query.outlives_caller.load(Ordering::Acquire) {
            query.cancel();
        }
    }
}

/// Keeps one query in the registry.
#[derive(Debug)]
pub(crate) struct LiveQueryGuard {
    registry: Arc<QueryRegistry>,
    query: Arc<LiveQuery>,
    /// True when the query completed, so its token stays unfired.
    finished: bool,
}

impl LiveQueryGuard {
    /// Removes a query that completed. Work after its end, such as the
    /// metrics write, is then safe from a late cancel.
    pub(crate) fn finish(mut self) {
        self.finished = true;
    }

    /// The token that cancels the query.
    pub(crate) fn cancellation(&self) -> &CancellationToken {
        self.query.cpu_meter.cancellation()
    }

    /// The id of the query.
    pub(crate) fn query_id(&self) -> uuid::Uuid {
        self.query.query_id
    }

    /// Marks the query as a write statement: it continues when its caller leaves.
    pub(crate) fn set_outlives_caller(&self) {
        self.query.outlives_caller.store(true, Ordering::Release);
    }

    /// Marks the plan step as done and connects the counters of the query.
    pub(crate) fn set_running(&self, tracker: Arc<MetricsTracker>) {
        let _ = self.query.tracker.set(tracker);
        self.mark_running();
    }

    /// Marks the plan step as done.
    pub(crate) fn mark_running(&self) {
        // A cancel that came first keeps its state.
        let _ = self.query.state.compare_exchange(
            QueryState::Planning as u8,
            QueryState::Running as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

impl Drop for LiveQueryGuard {
    fn drop(&mut self) {
        self.registry.queries.write().remove(&self.query.query_id);
        if !self.finished {
            // Work that outlives the guard stops too.
            self.query.cpu_meter.cancellation().cancel();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::query_cpu::CpuBudget;

    fn registered(registry: &Arc<QueryRegistry>) -> (uuid::Uuid, LiveQueryGuard) {
        let id = uuid::Uuid::new_v4();
        let meter =
            QueryCpuMeter::with_cancellation(CpuBudget::Unlimited, CancellationToken::new());
        let guard = registry.register(id, "", serde_json::json!({"sql": "SELECT 1"}), meter);
        (id, guard)
    }

    #[test]
    fn a_registered_query_is_listed_until_its_guard_drops() {
        let registry = Arc::new(QueryRegistry::default());
        let (id, guard) = registered(&registry);
        let row = registry.get(id).unwrap();
        assert_eq!(row.username, "anonymous");
        assert_eq!(row.state, QueryState::Planning);
        assert_eq!(row.query, serde_json::json!({"sql": "SELECT 1"}));
        assert_eq!(registry.list().len(), 1);
        drop(guard);
        assert!(registry.get(id).is_none());
        assert!(registry.list().is_empty());
    }

    #[test]
    fn cancel_fires_the_token_and_is_safe_to_repeat() {
        let registry = Arc::new(QueryRegistry::default());
        let (id, guard) = registered(&registry);
        assert!(registry.cancel(id));
        assert!(guard.cancellation().is_cancelled());
        assert_eq!(registry.get(id).unwrap().state, QueryState::Cancelling);
        assert!(registry.cancel(id), "a second cancel of a live query is accepted");
        drop(guard);
        assert!(!registry.cancel(id), "an ended query is unknown");
        assert!(!registry.cancel(uuid::Uuid::new_v4()));
    }

    #[test]
    fn a_lost_caller_cancels_a_read_and_keeps_a_write() {
        let registry = Arc::new(QueryRegistry::default());
        let (read, read_guard) = registered(&registry);
        let (write, write_guard) = registered(&registry);
        write_guard.set_outlives_caller();

        registry.cancel_abandoned(read);
        registry.cancel_abandoned(write);

        assert!(read_guard.cancellation().is_cancelled());
        assert!(!write_guard.cancellation().is_cancelled());
        assert!(registry.cancel(write), "an admin still cancels the write");
        assert!(write_guard.cancellation().is_cancelled());
    }

    #[test]
    fn a_finished_query_leaves_the_list_and_keeps_its_token() {
        let registry = Arc::new(QueryRegistry::default());
        let (id, guard) = registered(&registry);
        let token = guard.cancellation().clone();

        guard.finish();

        assert!(registry.get(id).is_none());
        assert!(!registry.cancel(id), "a finished query takes no cancel");
        registry.cancel_abandoned(id);
        assert!(!token.is_cancelled(), "work after the end is not stopped");
    }

    #[test]
    fn a_dropped_guard_fires_the_token() {
        let registry = Arc::new(QueryRegistry::default());
        let (_, guard) = registered(&registry);
        let token = guard.cancellation().clone();
        drop(guard);
        assert!(token.is_cancelled());
    }

    #[test]
    fn set_running_does_not_hide_a_cancel() {
        let registry = Arc::new(QueryRegistry::default());
        let (id, guard) = registered(&registry);
        registry.cancel(id);
        guard.set_running(MetricsTracker::new(serde_json::Value::Null, id, ""));
        assert_eq!(registry.get(id).unwrap().state, QueryState::Cancelling);
    }

    #[test]
    fn the_state_serializes_in_lower_case() {
        assert_eq!(
            serde_json::to_value(QueryState::Cancelling).unwrap(),
            "cancelling"
        );
    }
}
