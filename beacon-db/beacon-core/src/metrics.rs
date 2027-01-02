//! Metrics tracking for query execution.
//!
//! This module provides structures and utilities to track and consolidate
//! metrics during query planning and execution, including input/output statistics,
//! logical/physical plans, and per-node metrics.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64},
    },
};

use datafusion::{
    datasource::{physical_plan::FileScanConfig, source::DataSourceExec},
    logical_expr::LogicalPlan,
    physical_plan::ExecutionPlan,
};
use parking_lot::{Mutex, RwLock};

/// Consolidated metrics for a query execution.
///
/// This struct is serializable and contains all relevant metrics and plans
/// for a completed query.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ConsolidatedMetrics {
    /// Number of input rows processed.
    pub input_rows: u64,
    /// Number of input bytes processed.
    pub input_bytes: u64,
    /// Number of rows in the result.
    pub result_num_rows: u64,
    /// Size of the result in bytes.
    pub result_size_in_bytes: u64,
    /// List of file paths accessed.
    pub file_paths: Vec<String>,
    /// Total execution time in milliseconds.
    pub execution_time_ms: u64,
    /// CPU time the query used for planning and execution, in milliseconds.
    /// `None` when the query was not metered.
    #[serde(default)]
    pub cpu_time_ms: Option<u64>,
    /// The original query as JSON.
    pub query: serde_json::Value,
    /// Unique identifier for the query.
    pub query_id: uuid::Uuid,
    /// The principal that ran the query. `anonymous` when the caller presented no
    /// identity of their own.
    pub username: String,
    /// When the query finished, in UTC — the moment these metrics were
    /// consolidated. What makes "the last hour of queries" expressible.
    pub finished_at: chrono::DateTime<chrono::Utc>,
    /// Parsed logical plan as JSON.
    pub parsed_logical_plan: serde_json::Value,
    /// Optimized logical plan as JSON.
    pub optimized_logical_plan: serde_json::Value,
    /// Metrics for each node in the physical plan.
    pub node_metrics: NodeMetrics,
}

/// The name that the records show for a caller. An empty name means that nobody
/// authenticated.
fn recorded_username(username: String) -> String {
    if username.is_empty() {
        "anonymous".to_string()
    } else {
        username
    }
}

/// A query that ended with an error.
#[derive(Debug, Clone)]
pub(crate) struct FailedQuery {
    pub(crate) query_id: uuid::Uuid,
    pub(crate) username: String,
    pub(crate) failed_at: chrono::DateTime<chrono::Utc>,
    pub(crate) query: serde_json::Value,
    pub(crate) execution_time_ms: u64,
    /// The error message, cut to the length of a log text.
    pub(crate) error: String,
}

impl FailedQuery {
    /// The record of a query that fails now and started at `start`.
    pub(crate) fn new(
        query_id: uuid::Uuid,
        username: String,
        query: serde_json::Value,
        start: std::time::Instant,
        error: &dyn std::fmt::Display,
    ) -> Self {
        Self {
            query_id,
            username: recorded_username(username),
            failed_at: chrono::Utc::now(),
            query,
            execution_time_ms: start.elapsed().as_millis() as u64,
            // An error can name each column of a wide table.
            error: crate::query_log_text::cut(error.to_string()),
        }
    }
}

/// Tracks metrics during query execution.
///
/// This struct is thread-safe and allows concurrent updates to metrics.
#[derive(Debug)]
pub struct MetricsTracker {
    pub input_rows: AtomicU64,
    pub input_bytes: AtomicU64,
    pub result_rows: AtomicU64,
    pub result_size_in_bytes: AtomicU64,
    pub start_time: std::time::Instant,
    pub query: serde_json::Value,
    pub query_id: uuid::Uuid,
    /// The principal this query runs as; recorded with its metrics.
    pub username: String,
    pub parsed_logical_plan: Arc<Mutex<Option<LogicalPlan>>>,
    pub optimized_logical_plan: Arc<Mutex<Option<LogicalPlan>>>,
    pub file_paths: Arc<Mutex<Vec<String>>>,
    pub physical_plan: Arc<RwLock<Option<Arc<dyn ExecutionPlan>>>>,
    pub cpu_meter: Mutex<Option<Arc<crate::query_cpu::QueryCpuMeter>>>,
    /// The span of the query. The end event goes into it, also from the runtime that drains the result.
    span: tracing::Span,
    /// The end event of the query is written. A query writes one end event only.
    ended: AtomicBool,
}

impl MetricsTracker {
    /// Create a new metrics tracker for a query.
    pub fn new(
        input_query: serde_json::Value,
        query_id: uuid::Uuid,
        username: impl Into<String>,
    ) -> Arc<Self> {
        let username = recorded_username(username.into());
        Arc::new(Self {
            start_time: std::time::Instant::now(),
            query: input_query,
            query_id,
            username,
            input_rows: AtomicU64::new(0),
            input_bytes: AtomicU64::new(0),
            result_rows: AtomicU64::new(0),
            result_size_in_bytes: AtomicU64::new(0),
            file_paths: Arc::new(Mutex::new(vec![])),
            parsed_logical_plan: Arc::new(Mutex::new(None)),
            optimized_logical_plan: Arc::new(Mutex::new(None)),
            physical_plan: Arc::new(RwLock::new(None)),
            cpu_meter: Mutex::new(None),
            span: tracing::Span::current(),
            ended: AtomicBool::new(false),
        })
    }

    /// Logs the end of a query that completed, with its numbers.
    pub fn log_finished(&self, metrics: &ConsolidatedMetrics) {
        if self.ended.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        tracing::info!(
            parent: &self.span,
            duration_ms = metrics.execution_time_ms,
            cpu_ms = metrics.cpu_time_ms,
            rows = metrics.result_num_rows,
            bytes = metrics.result_size_in_bytes,
            input_rows = metrics.input_rows,
            input_bytes = metrics.input_bytes,
            files = metrics.file_paths.len(),
            "query finished"
        );
    }

    /// Logs the end of a query that failed during execution.
    pub fn log_failed(&self, error: &dyn std::fmt::Display) {
        if self.ended.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        tracing::warn!(
            parent: &self.span,
            duration_ms = self.start_time.elapsed().as_millis() as u64,
            rows = self.result_rows.load(std::sync::atomic::Ordering::Relaxed),
            error = %error,
            "query failed"
        );
    }

    /// The record of this query when it fails now with `error`.
    pub(crate) fn failed_query(&self, error: &dyn std::fmt::Display) -> FailedQuery {
        FailedQuery::new(
            self.query_id,
            self.username.clone(),
            self.query.clone(),
            self.start_time,
            error,
        )
    }

    /// Logs the end of a query whose result the caller dropped before its end.
    pub fn log_cancelled(&self) {
        if self.ended.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        tracing::info!(
            parent: &self.span,
            duration_ms = self.start_time.elapsed().as_millis() as u64,
            rows = self.result_rows.load(std::sync::atomic::Ordering::Relaxed),
            "query cancelled"
        );
    }

    /// Set the parsed logical plan.
    pub fn set_logical_plan(&self, plan: &LogicalPlan) {
        *self.parsed_logical_plan.lock() = Some(plan.clone());
    }

    /// Set the optimized logical plan.
    pub fn set_optimized_logical_plan(&self, plan: &LogicalPlan) {
        *self.optimized_logical_plan.lock() = Some(plan.clone());
    }

    /// Set the physical execution plan.
    pub fn set_physical_plan(&self, plan: Arc<dyn ExecutionPlan>) {
        *self.physical_plan.write() = Some(plan);
    }

    /// Set the meter that counts the CPU time of the query.
    pub fn set_cpu_meter(&self, meter: Arc<crate::query_cpu::QueryCpuMeter>) {
        *self.cpu_meter.lock() = Some(meter);
    }

    /// Add to the count of input rows.
    pub fn add_input_rows(&self, rows: u64) {
        self.input_rows
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
    }

    /// Add to the count of input bytes.
    pub fn add_input_bytes(&self, bytes: u64) {
        self.input_bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// Add to the count of output rows.
    pub fn add_output_rows(&self, rows: u64) {
        self.result_rows
            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
    }

    /// Add to the count of output bytes.
    pub fn add_output_bytes(&self, bytes: u64) {
        self.result_size_in_bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// Add file paths accessed during execution.
    pub fn add_file_paths(&self, paths: Vec<String>) {
        self.file_paths.lock().extend(paths);
    }

    /// The rows and bytes that the scans have read at this moment.
    ///
    /// The bytes cover only scans with a `bytes_scanned` metric. The size of an open
    /// file says nothing about how much of it the scan has read.
    pub fn live_input(&self) -> (u64, u64) {
        let physical_plan = self.physical_plan.read().clone();
        let mut rows = self.input_rows.load(std::sync::atomic::Ordering::Relaxed);
        let mut bytes = self.input_bytes.load(std::sync::atomic::Ordering::Relaxed);
        if let Some(plan) = physical_plan {
            add_live_input(plan.as_ref(), &mut rows, &mut bytes);
        }
        (rows, bytes)
    }

    /// Consolidate all metrics into a serializable struct.
    pub fn get_consolidated_metrics(&self) -> ConsolidatedMetrics {
        // The physical plan is optional: callers that only track output
        // rows/bytes (e.g. the unified query path) never register one.
        let physical_plan = self.physical_plan.read().clone();
        let mut scans = ScanTotals::default();
        if let Some(plan) = &physical_plan {
            collect_scan_totals(plan.as_ref(), &mut scans);
        }
        let mut file_paths = self.file_paths.lock().clone();
        file_paths.extend(scans.files);

        let logical_plan_json = self
            .parsed_logical_plan
            .lock()
            .as_ref()
            .map(short_pg_json)
            .unwrap_or_default();

        let optimized_logical_plan_json = self
            .optimized_logical_plan
            .lock()
            .as_ref()
            .map(short_pg_json)
            .unwrap_or_default();

        ConsolidatedMetrics {
            query_id: self.query_id,
            query: self.query.clone(),
            username: self.username.clone(),
            finished_at: chrono::Utc::now(),
            input_rows: self.input_rows.load(std::sync::atomic::Ordering::Relaxed) + scans.rows,
            input_bytes: self.input_bytes.load(std::sync::atomic::Ordering::Relaxed)
                + scans.bytes,
            result_num_rows: self.result_rows.load(std::sync::atomic::Ordering::Relaxed),
            result_size_in_bytes: self
                .result_size_in_bytes
                .load(std::sync::atomic::Ordering::Relaxed),
            file_paths,
            parsed_logical_plan: logical_plan_json,
            optimized_logical_plan: optimized_logical_plan_json,
            node_metrics: physical_plan
                .as_ref()
                .map(|plan| collect_metrics_json(plan.as_ref()))
                .unwrap_or_default(),
            execution_time_ms: self.start_time.elapsed().as_millis() as u64,
            cpu_time_ms: self
                .cpu_meter
                .lock()
                .as_ref()
                .map(|meter| meter.used().as_millis() as u64),
        }
    }
}

/// The pgjson form of `plan`, with each long list cut as `EXPLAIN` cuts it.
fn short_pg_json(plan: &LogicalPlan) -> serde_json::Value {
    let mut json: serde_json::Value =
        serde_json::from_str(&format!("{}", plan.display_pg_json())).unwrap();
    crate::short_lists::shorten_plan_json(&mut json);
    json
}

/// Metrics for a node in the physical execution plan.
///
/// Includes operator name, metrics, and child nodes.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct NodeMetrics {
    /// Operator name.
    pub operator: String,
    /// Metrics for this node.
    pub metrics: HashMap<String, serde_json::Value>,
    /// Metrics for child nodes.
    pub children: Vec<NodeMetrics>,
}

/// What the leaf scans of an executed plan read.
#[derive(Debug, Default, PartialEq)]
struct ScanTotals {
    rows: u64,
    bytes: u64,
    files: Vec<String>,
}

/// Adds the rows, bytes and files of every leaf node under `plan` to `totals`.
///
/// A leaf is a scan, so its output rows are the query's input rows. A leaf without a
/// `bytes_scanned` metric counts the size of the files it opened.
fn collect_scan_totals(plan: &dyn ExecutionPlan, totals: &mut ScanTotals) {
    let children = plan.children();
    if !children.is_empty() {
        for child in children {
            collect_scan_totals(child.as_ref(), totals);
        }
        return;
    }

    let metrics = plan.metrics().map(|metrics| metrics.aggregate_by_name());
    if let Some(rows) = metrics.as_ref().and_then(|metrics| metrics.output_rows()) {
        totals.rows += rows as u64;
    }
    let bytes_scanned = metrics
        .as_ref()
        .and_then(|metrics| metrics.sum_by_name("bytes_scanned"))
        .map(|value| value.as_usize() as u64);

    let files: Vec<&object_store::ObjectMeta> = crate::query_cpu::unwrap_metered(plan)
        .downcast_ref::<DataSourceExec>()
        .and_then(|exec| exec.data_source().downcast_ref::<FileScanConfig>())
        .map(|config| {
            config
                .file_groups
                .iter()
                .flat_map(|group| group.files())
                .map(|file| &file.object_meta)
                .collect()
        })
        .unwrap_or_default();
    // A scan can read one file in several slices. Each slice repeats its location.
    let mut seen = std::collections::HashSet::new();
    let files: Vec<&object_store::ObjectMeta> = files
        .into_iter()
        .filter(|file| seen.insert(&file.location))
        .collect();

    totals.bytes += bytes_scanned.unwrap_or_else(|| files.iter().map(|file| file.size).sum());
    totals
        .files
        .extend(files.iter().map(|file| file.location.to_string()));
}

/// Adds the counters of every leaf scan under `plan`.
fn add_live_input(plan: &dyn ExecutionPlan, rows: &mut u64, bytes: &mut u64) {
    let children = plan.children();
    if !children.is_empty() {
        for child in children {
            add_live_input(child.as_ref(), rows, bytes);
        }
        return;
    }
    if let Some(metrics) = plan.metrics() {
        *rows += metrics.output_rows().unwrap_or(0) as u64;
        *bytes += metrics
            .sum_by_name("bytes_scanned")
            .map_or(0, |value| value.as_usize() as u64);
    }
}

/// Recursively collect metrics from an execution plan node.
fn collect_metrics_json(plan: &dyn ExecutionPlan) -> NodeMetrics {
    let mut metrics_map = HashMap::new();

    if let Some(metrics_set) = plan.metrics() {
        // Each partition has its own metric, so the node needs their total.
        for metric in metrics_set.aggregate_by_name().iter() {
            metrics_map.insert(
                metric.value().name().to_string(),
                serde_json::to_value(metric.value().as_usize()).unwrap(),
            );
        }
    }

    let children = plan
        .children()
        .into_iter()
        .map(|child| collect_metrics_json(child.as_ref()))
        .collect();

    NodeMetrics {
        operator: plan.name().to_string(),
        metrics: metrics_map,
        children,
    }
}

/// Render an executed physical plan as PostgreSQL-style pgjson annotated with
/// per-node runtime metrics — DataFusion's "Plan with Metrics" shape.
///
/// The output is the array form consumed by pgjson visualizers (e.g. dalibo):
/// a single-element array wrapping the root `"Plan"` node, with children nested
/// recursively under `"Plans"`. Newer DataFusion produces this natively via
/// `EXPLAIN (ANALYZE, FORMAT pgjson)`, which the pinned DataFusion 54 rejects;
/// this backports the same shape by walking the already-executed plan.
///
/// The plan must have been run to completion first so its metrics are populated.
pub fn explain_analyze_pg_json(plan: &dyn ExecutionPlan) -> serde_json::Value {
    serde_json::json!([{ "Plan": node_to_pg_json(plan) }])
}

/// Convert a single physical plan node (and its subtree) into a pgjson node.
fn node_to_pg_json(plan: &dyn ExecutionPlan) -> serde_json::Value {
    let details = format!(
        "{}",
        datafusion::physical_plan::displayable(plan).one_line()
    );

    let mut node = serde_json::json!({
        "Node Type": plan.name(),
        // `one_line` renders with a trailing newline; trim it for a clean detail.
        "Details": crate::short_lists::shorten_plan_text(details.trim_end()),
    });

    if let Some(metrics_set) = plan.metrics() {
        // Aggregate across partitions, mirroring how `AnalyzeExec` reports metrics.
        let metrics_set = metrics_set.aggregate_by_name();

        if let Some(rows) = metrics_set.output_rows() {
            node["Actual Rows"] = serde_json::json!(rows);
        }
        // `elapsed_compute` is nanoseconds; PostgreSQL's "Actual Total Time" is ms.
        if let Some(nanos) = metrics_set.elapsed_compute() {
            node["Actual Total Time"] = serde_json::json!(nanos as f64 / 1_000_000.0);
        }

        // Every remaining metric goes under `Extras` (the two promoted above are
        // excluded so they are not duplicated).
        let mut extras = serde_json::Map::new();
        for metric in metrics_set.iter() {
            let name = metric.value().name();
            if name == "output_rows" || name == "elapsed_compute" {
                continue;
            }
            extras.insert(name.to_string(), serde_json::json!(metric.value().as_usize()));
        }
        if !extras.is_empty() {
            node["Extras"] = serde_json::Value::Object(extras);
        }
    }

    let children: Vec<serde_json::Value> = plan
        .children()
        .into_iter()
        .map(|child| node_to_pg_json(child.as_ref()))
        .collect();
    node["Plans"] = serde_json::Value::Array(children);

    node
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::prelude::SessionContext;

    /// A file that a scan reads in slices counts once in the totals.
    #[test]
    fn a_sliced_file_counts_once() {
        use arrow::datatypes::{DataType, Field, Schema};
        use beacon_arrow_netcdf::nd::NetcdfOpener;
        use beacon_nd_scan::{NdScanOptions, NdSource};
        use datafusion::datasource::listing::PartitionedFile;
        use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder};
        use datafusion::datasource::table_schema::TableSchema;
        use datafusion::execution::object_store::ObjectStoreUrl;

        let schema = Arc::new(Schema::new(vec![Field::new("V0", DataType::Float64, true)]));
        let source = NdSource::new(
            Arc::new(NetcdfOpener),
            NdScanOptions::default(),
            TableSchema::from_file_schema(schema),
        );
        // Four entries of one file, as four slices give.
        let groups = (0..4)
            .map(|_| FileGroup::new(vec![PartitionedFile::new("data/a.nc", 1000)]))
            .collect();
        let config =
            FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
                .with_file_groups(groups)
                .build();
        let plan = DataSourceExec::from_data_source(config);

        let mut totals = ScanTotals::default();
        collect_scan_totals(plan.as_ref(), &mut totals);

        assert_eq!(totals.bytes, 1000);
        assert_eq!(totals.files, vec!["data/a.nc".to_string()]);
    }

    /// Run a small query to completion and return its (metrics-populated)
    /// physical plan. `explain_analyze_pg_json` documents that the plan must have
    /// been executed first, so the tests exercise it in that state.
    async fn executed_plan() -> Arc<dyn ExecutionPlan> {
        let ctx = SessionContext::new();
        let df = ctx
            .sql("SELECT a, count(*) FROM (VALUES (1), (1), (2)) AS t(a) GROUP BY a")
            .await
            .unwrap();
        let plan = df.create_physical_plan().await.unwrap();
        datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx())
            .await
            .unwrap();
        plan
    }

    /// The stored metrics of a node cover all its partitions.
    #[tokio::test]
    async fn node_metrics_add_up_the_partitions() {
        use datafusion::physical_plan::ExecutionPlanProperties;
        use datafusion::prelude::SessionConfig;

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(8));
        let df = ctx
            .sql("SELECT value, count(*) FROM generate_series(1, 1000) GROUP BY value")
            .await
            .unwrap();
        let plan = df.create_physical_plan().await.unwrap();
        datafusion::physical_plan::collect(plan.clone(), ctx.task_ctx())
            .await
            .unwrap();

        let node = collect_metrics_json(plan.as_ref());
        assert!(plan.output_partitioning().partition_count() > 1);
        assert_eq!(node.metrics["output_rows"], serde_json::json!(1000));
    }

    /// The pgjson output must be the array-wrapped `"Plan"` shape that pgjson
    /// visualizers expect, with children nested under `"Plans"` — this backports a
    /// format the pinned DataFusion cannot emit itself, so nothing else pins it.
    #[tokio::test]
    async fn explain_analyze_pg_json_has_the_visualizer_shape() {
        let plan = executed_plan().await;
        let json = explain_analyze_pg_json(plan.as_ref());

        let root = json
            .as_array()
            .and_then(|array| array.first())
            .and_then(|entry| entry.get("Plan"))
            .expect("output must be [{\"Plan\": ...}]");
        assert_eq!(root["Node Type"], plan.name());
        // `one_line` renders with a trailing newline; the detail must be trimmed.
        let details = root["Details"].as_str().unwrap();
        assert!(!details.ends_with('\n'), "details not trimmed: {details:?}");
        // The subtree is present and recursively shaped the same way.
        let children = root["Plans"].as_array().expect("Plans must be an array");
        assert_eq!(children.len(), plan.children().len());
        assert!(children.iter().all(|child| child.get("Plans").is_some()));
    }

    /// `elapsed_compute` is reported in nanoseconds but PostgreSQL's "Actual Total
    /// Time" is milliseconds, and the two promoted metrics must not be duplicated
    /// into `Extras` — both are easy to get wrong and invisible in the output.
    #[tokio::test]
    async fn promoted_metrics_are_converted_and_not_duplicated() {
        let plan = executed_plan().await;
        let json = explain_analyze_pg_json(plan.as_ref());
        let root = &json[0]["Plan"];

        assert_eq!(root["Actual Rows"], serde_json::json!(2));
        if let Some(extras) = root.get("Extras") {
            assert!(extras.get("output_rows").is_none());
            assert!(extras.get("elapsed_compute").is_none());
        }

        // Nanoseconds -> milliseconds: a sub-second query must land well under 1ms
        // worth of milliseconds, never in the millions (the raw nanosecond count).
        if let Some(time) = root.get("Actual Total Time") {
            let time = time.as_f64().expect("time must be a number");
            assert!(time < 1_000.0, "elapsed_compute was not converted: {time}");
        }
    }

    /// The physical plan is optional on the tracker (the unified query path only
    /// records output rows/bytes), so consolidation must still produce a complete
    /// record rather than panicking on the missing plan.
    #[test]
    fn consolidates_without_a_physical_or_logical_plan() {
        let query_id = uuid::Uuid::new_v4();
        let tracker = MetricsTracker::new(serde_json::json!({"sql": "SELECT 1"}), query_id, "alice");
        tracker.add_output_rows(3);
        tracker.add_output_bytes(128);
        tracker.add_file_paths(vec!["argo/a.parquet".to_string()]);

        let metrics = tracker.get_consolidated_metrics();
        assert_eq!(metrics.query_id, query_id);
        assert_eq!(metrics.username, "alice", "the caller is carried through");
        assert!(
            metrics.finished_at <= chrono::Utc::now(),
            "consolidation stamps the finish time"
        );
        assert_eq!(metrics.result_num_rows, 3);
        assert_eq!(metrics.result_size_in_bytes, 128);
        assert_eq!(metrics.file_paths, vec!["argo/a.parquet".to_string()]);
        assert_eq!(metrics.parsed_logical_plan, serde_json::Value::Null);
        assert_eq!(metrics.node_metrics.operator, "");
        assert!(metrics.node_metrics.children.is_empty());
    }
}
