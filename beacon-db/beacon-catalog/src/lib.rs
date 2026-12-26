//! The interface of a Beacon catalog, and the catalogs that a session attaches.
//!
//! - [`operations`]: what a catalog can do with its tables, beside the reads of DataFusion.
//! - [`attached_catalogs`]: attach, detach, list, and find the operations of a catalog.
//! - [`catalog_definition`]: how to open an attached catalog again.
//! - [`stored_catalog`]: a stored catalog, which connects one time.

pub mod attached_catalogs;
pub mod catalog_definition;
pub mod name_rule;
pub mod operations;
pub mod remote_catalog;
pub mod stored_catalog;
