//! The object stores of a Beacon server: which store a URL means, and how Beacon builds it.
//!
//! This crate is for Beacon only. It builds the cloud store clients, so no plugin and no
//! `beacon-ffi-*` crate depends on it.
//!
//! - [`registry`]: the registry that builds a remote store at the first lookup.
//! - [`secrets`]: the credentials of `CREATE SECRET`, by URL scope.
//! - [`encrypted_secret`]: the encryption of a stored credential.
//! - [`big_page_list`]: a store wrapper that lists a prefix in parallel pages.
//! - [`cached_local`]: a local store that keeps file handles open and caches blocks.
//! - [`location`]: the rule that maps a `LOCATION` text to a store and a path.

pub mod big_page_list;
pub mod cached_local;
pub mod encrypted_secret;
pub mod location;
pub mod registry;
pub mod secrets;

pub use encrypted_secret::EncryptedSecret;
pub use location::{Location, resolve_location, scheme_of};
pub use registry::LazyObjectStoreRegistry;
pub use secrets::{Secret, SecretStore, SecretType};
