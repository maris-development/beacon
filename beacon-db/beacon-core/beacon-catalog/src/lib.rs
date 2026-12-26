//! The catalog state of a Beacon instance.
//!
//! This crate holds what the instance stores about its tables: the persisted
//! table definitions, the secrets, the crawlers and the SQL
//! settings. It is the bottom layer of the `beacon-core` stack. It does not
//! plan or run a statement.

pub mod attached_catalogs;
pub mod catalog_definition;
pub mod comments;
pub mod crawler;
pub mod local_catalog;
pub mod metadata_names;
pub mod name_rule;
pub mod remote_catalog;
pub mod schema_persistence;
pub mod secret_persistence;
pub mod settings;
pub mod table_name;
pub mod unavailable_catalog;
