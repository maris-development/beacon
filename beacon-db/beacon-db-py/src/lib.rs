//! `beacondb` — Python bindings for beacon-db, an embeddable, in-process analytical database.
//!
//! This crate is the thin layer between CPython and [`beacon_core::embedded`]: it owns the
//! Tokio runtime, maps engine errors onto the PEP 249 exception tree, and moves results across
//! the Arrow C Data Interface. Engine policy (for example, what read-only means) lives in
//! beacon-core, so it is shared with every other embedder.
//!
//! The compiled module is `beacondb._beacondb`; the user-facing surface is the `beacondb`
//! Python package that wraps it.

use pyo3::prelude::*;

// The extension module owns its allocator. Rust-allocated memory that leaves this
// module (Arrow buffers handed to pyarrow over the C Data Interface) is released
// through a Rust-provided callback, so it is freed by the same allocator that
// made it.
#[cfg(all(feature = "jemalloc", not(target_env = "msvc")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// Windows wheels use mimalloc: see the target dependencies in Cargo.toml.
#[cfg(target_env = "msvc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Make mimalloc give freed memory back to the OS after 10 ms of quiet.
///
/// The default of 1000 ms kept 2.5 GB resident after a scan of 59M rows, against
/// 0.7 GB at 10 ms, for scans 3-8% slower. `MIMALLOC_PURGE_DELAY` in the
/// environment still decides, when it is set.
#[cfg(target_env = "msvc")]
fn configure_allocator() {
    // libmimalloc-sys names no constant for `mi_option_purge_delay` in mimalloc 3.
    const PURGE_DELAY: libmimalloc_sys::mi_option_t = 15;
    const DEFAULT_PURGE_DELAY_MS: std::ffi::c_long = 1000;
    const PURGE_DELAY_MS: std::ffi::c_long = 10;
    if std::env::var_os("MIMALLOC_PURGE_DELAY").is_some() {
        return;
    }
    // SAFETY: both calls take a valid option index and a plain integer.
    unsafe {
        // The default value confirms the index, so a changed enum leaves the options alone.
        if libmimalloc_sys::mi_option_get(PURGE_DELAY) == DEFAULT_PURGE_DELAY_MS {
            libmimalloc_sys::mi_option_set(PURGE_DELAY, PURGE_DELAY_MS);
        }
    }
}

mod connection;
mod errors;
mod exec;
mod ingest;
mod params;
mod relation;
mod result;
mod runtime;
mod stream;

/// The engine version, so `beacondb.__version__` and the Rust crate can never disagree.
#[pyfunction]
fn engine_version() -> &'static str {
    beacon_core::runtime::Runtime::version()
}

#[pymodule]
fn _beacondb(module: &Bound<'_, PyModule>) -> PyResult<()> {
    #[cfg(target_env = "msvc")]
    configure_allocator();
    errors::register(module)?;
    module.add_class::<connection::Connection>()?;
    module.add_class::<relation::Relation>()?;
    module.add_class::<result::ResultSet>()?;
    module.add_function(wrap_pyfunction!(connection::connect, module)?)?;
    module.add_function(wrap_pyfunction!(engine_version, module)?)?;
    Ok(())
}
