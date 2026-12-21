//! Test helpers: a pool table that imports through the foreign path.
//!
//! Other crates get this module with the `test-util` feature.

use std::sync::Arc;

use datafusion::execution::memory_pool::MemoryPool;

use crate::FFI_MemoryPool;

/// A library marker that differs from the marker of this build.
pub extern "C" fn foreign_marker_id() -> usize {
    datafusion_ffi::get_library_marker_id() + 1
}

/// `pool` as a table that imports through the foreign path.
pub fn foreign_pool(pool: Arc<dyn MemoryPool>) -> FFI_MemoryPool {
    let mut table = FFI_MemoryPool::new(pool);
    table.library_marker_id = foreign_marker_id;
    table
}
