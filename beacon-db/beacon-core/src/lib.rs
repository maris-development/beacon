pub mod embedded;
pub mod metrics;
pub mod plan_validator;
pub use beacon_plugin_loader::plugins;
pub mod query;
pub mod query_cpu;
pub mod query_row_limit;
pub mod query_executor;
mod query_log_text;
pub mod query_registry;
pub(crate) mod query_metrics_store;
pub mod query_result;
mod run_plan;
pub mod runtime;
pub mod runtime_builder;
mod short_lists;
pub(crate) use beacon_planner::statement_plan;
mod stream_coalescer;
pub(crate) mod system_schema;

pub use beacon_catalog::{comments, crawler, schema_persistence, settings};
pub(crate) use beacon_catalog::{
    metadata_names, name_rule, remote_catalog, secret_persistence, table_name,
};

/// The building block of a `beacon.system` table, for
/// [`Runtime::register_system_table`](runtime::Runtime::register_system_table).
pub use system_schema::{Snapshot, SystemTable};

/// How a transport names a table for [`Runtime::table_arrow_schema`](runtime::Runtime::table_arrow_schema):
/// re-exported so naming one does not require a direct DataFusion dependency.
pub use datafusion::common::TableReference;
