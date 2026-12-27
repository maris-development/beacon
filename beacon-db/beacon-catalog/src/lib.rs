//! The interface of a Beacon catalog, and the catalogs that a session attaches.
//!
//! - [`operations`]: what a catalog can do with its tables, beside the reads of DataFusion.
//! - [`attached_catalogs`]: attach, detach, list, and find the operations of a catalog.
//! - [`catalog_type`]: the types that `ATTACH` can open.
//! - [`catalog_definition`]: how to open an attached catalog again.
//! - [`name_lock`]: one lock for each table name.
//! - [`stored_catalog`]: a stored catalog, which connects one time.

pub mod attached_catalogs;
pub mod catalog_definition;
pub mod catalog_type;
pub mod name_lock;
pub mod name_rule;
pub mod operations;
pub mod stored_catalog;
