//! The interface of a Beacon catalog, and the catalogs that a session attaches.
//!
//! - [`catalog`]: the catalog in a session, with the locks and the checks of each statement.
//! - [`operations`]: what a catalog can do with its tables, beside the reads of DataFusion.
//! - [`attached_catalogs`]: attach, detach, list, and find a catalog by its name.
//! - [`catalog_type`]: the types that `ATTACH` can open.
//! - [`catalog_definition`]: how to open an attached catalog again.
//! - `name_lock`: one lock for each table name, which only [`catalog`] uses.
//! - [`run_to_end`]: work that a cancel does not stop.
//! - [`stored_catalog`]: a stored catalog, which connects one time.

pub mod attached_catalogs;
pub mod catalog;
pub mod catalog_definition;
pub mod catalog_type;
mod name_lock;
pub mod name_rule;
pub mod operations;
pub mod run_to_end;
pub mod stored_catalog;
