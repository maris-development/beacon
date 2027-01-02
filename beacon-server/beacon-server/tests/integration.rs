//! The integration tests of beacon-server, in one test binary.
//!
//! Each test binary links the full stack and is about 0.9 GB, so one binary per file fills the
//! disk of a CI runner. Add a new test file here as a module, not as a target of its own.
//! Run one file with `cargo test -p beacon-server --test integration <module>::`.

mod common;

mod admin_datasets_http;
mod admin_endpoints_http;
mod admin_logs_http;
mod admin_queries_http;
mod api_contract_http;
mod auth_http;
mod auth_persistence;
mod auth_sql;
mod authz_reach;
mod client_endpoints_http;
mod dap_http;
mod flight_sql;
mod mcp_http;
mod rbac_http;
mod read_scheme_gate_http;
mod role_cpu_limit;
mod role_row_limit;
mod role_settings;
mod stored_catalogs;
mod validation_paths;
mod web_ui_http;
