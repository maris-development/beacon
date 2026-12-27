//! The statement planner of a Beacon instance.
//!
//! This crate turns a parsed statement into a logical plan and plans the
//! physical operators of Beacon's own statements. It is the top layer below
//! `beacon-core`. It holds no query limit. The run of a user query stays in `beacon-core`.

pub mod attach;
pub mod crawler_table;
mod definition_table;
mod internal_sql;
pub mod migrations;
mod run_to_end;
pub mod statement_plan;

use beacon_catalog::{attached_catalogs, name_rule};
use beacon_local_catalog::{
    crawler, metadata_names, schema_persistence, secret_persistence, table_name,
};
use beacon_plugin_loader::plugins;
