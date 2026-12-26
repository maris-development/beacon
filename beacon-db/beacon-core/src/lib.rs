//! The Beacon engine: the runtime, the query limits and the plan validation.
//!
//! The engine is a stack of five crates. A crate depends only on crates below it.
//!
//! 1. `beacon-catalog`: the stored state of the tables, secrets and crawlers.
//! 2. `beacon-sql-functions`: the SQL macro functions. It does not use the catalog.
//! 3. `beacon-plugin-loader`: the install and load of plugins.
//! 4. `beacon-planner`: the statement planner, the operators of Beacon's own statements, the comments and
//!    the startup migrations.
//! 5. `beacon-core`: this crate. It builds the session, runs a query and applies the limits.
//!
//! This crate re-exports the public modules of the lower crates at their `beacon_core::` paths.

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
#[cfg(test)]
mod tests;

pub(crate) use beacon_planner::attach;
pub use beacon_local_catalog::{comments, crawler, schema_persistence, settings};
pub(crate) use beacon_catalog::{attached_catalogs, name_rule};
pub(crate) use beacon_local_catalog::{metadata_names, secret_persistence, table_name};

/// The building block of a `beacon.system` table, for
/// [`Runtime::register_system_table`](runtime::Runtime::register_system_table).
pub use system_schema::{Snapshot, SystemTable};

/// How a transport names a table for [`Runtime::table_arrow_schema`](runtime::Runtime::table_arrow_schema):
/// re-exported so naming one does not require a direct DataFusion dependency.
pub use datafusion::common::TableReference;
