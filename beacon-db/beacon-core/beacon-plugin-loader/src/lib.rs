//! The plugin loader of a Beacon instance.
//!
//! This crate installs, loads and removes plugins on a session. It also holds
//! the analyzer rule that applies the hooks of plugin functions. The registry,
//! the archive format and the stores are in `beacon-plugin-registry`.

pub mod plugins;
