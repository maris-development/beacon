//! The integration tests of beacon-core, in one test binary.
//!
//! Each test binary links the full stack and is about 0.9 GB, so one binary per file fills the
//! disk of a CI runner. Add a new test file here as a module, not as a target of its own.
//! Run one file with `cargo test -p beacon-core --test integration <module>::`.

mod common;

mod atlas;
mod beacon_format_table_recovery;
mod catalog_types;
mod crawler_csv;
mod crawler_ddl;
mod crawler_e2e;
mod crawler_events;
mod crawler_scheduled;
mod crawler_table_formats;
mod crawler_zarr;
mod csv_delimiter;
mod default_table;
mod delta_tables;
mod describe_as_read;
mod dynamic_store;
mod embedded;
mod erddap_tables;
mod explain_analyze_external_netcdf;
mod expression_depth;
mod external_table_options;
mod external_table_partitioned_netcdf;
mod external_table_persistence;
mod external_table_refresh;
mod external_table_type_widening;
mod external_tables;
mod file_scheme_scope;
mod iceberg_tables;
mod icechunk_tables;
mod json_query;
mod lance_tables;
mod list_datasets_fn;
mod materialized_view;
mod object_names;
mod output_formats;
mod output_on_non_select;
mod persistent_secret_restart;
mod plugins;
mod plugins_formats;
mod plugins_install;
mod plugins_native;
mod plugins_tables;
mod query_cancel;
mod query_logs;
mod query_output_file;
mod read_functions;
mod read_scheme_gate;
mod redb_tables;
mod resource_limits;
mod runtime_config;
mod schema_functions;
mod spatial_join;
mod sql_functions;
mod storage_configurability;
mod stored_catalogs;
mod view_restart;
mod system_schema;
mod table_arrow_schema;
mod table_comments;
mod table_dml;
mod table_name_case;
mod table_statistics;
mod tables_store_lock_release;
mod wide_scan_planning;
mod wide_table_output;
