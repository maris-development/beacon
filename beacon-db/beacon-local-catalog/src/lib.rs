//! The catalog `beacon`, which is the local catalog of a Beacon instance.
//!
//! This crate holds what the instance stores about its own tables: the persisted
//! table definitions, the secrets, the crawlers and the SQL settings. It does not
//! plan or run a statement. The interface of a catalog is in `beacon-catalog`.

pub mod comments;
pub mod crawler;
pub mod local_catalog;
pub mod metadata_names;
pub mod schema_persistence;
pub mod secret_persistence;
pub mod settings;
pub mod table_name;
