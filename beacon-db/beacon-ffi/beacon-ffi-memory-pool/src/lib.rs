//! Carries a DataFusion [`MemoryPool`] across the plugin boundary.
//!
//! Beacon exports its pool with [`FFI_MemoryPool::new`]. The plugin imports it with
//! `Arc::<dyn MemoryPool>::try_from`. A reservation in the plugin then counts against
//! the limit of the Beacon pool.

#[cfg(any(test, feature = "test-util"))]
pub mod testing;

#[cfg(all(test, target_pointer_width = "64"))]
#[path = "tests/layout.rs"]
mod layout_tests;

use std::collections::HashMap;
use std::ffi::c_void;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion_ffi::ffi_option::FFI_Option;
use stabby::string::String as SString;

use beacon_ffi_abi::{
    ABI_VERSION, FFI_Extension, base_extension_fn, drop_quietly, panic_message, sdk_abi_version,
};

/// The [`FFI_MemoryLimit::kind`] of `MemoryLimit::Infinite`.
pub const LIMIT_INFINITE: u32 = 0;
/// The [`FFI_MemoryLimit::kind`] of `MemoryLimit::Finite`.
pub const LIMIT_FINITE: u32 = 1;
/// The [`FFI_MemoryLimit::kind`] of `MemoryLimit::Unknown`.
pub const LIMIT_UNKNOWN: u32 = 2;

/// A `MemoryLimit` as FFI data.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FFI_MemoryLimit {
    /// [`LIMIT_INFINITE`], [`LIMIT_FINITE`] or [`LIMIT_UNKNOWN`].
    pub kind: u32,
    /// The limit in bytes. Only a finite limit uses it.
    pub bytes: u64,
}

/// One registered consumer of the exporter pool, with its reserved bytes.
#[repr(C)]
pub struct FFI_MemoryConsumer {
    /// The exporter state. Only the exporter reads it.
    pub private_data: *mut c_void,
    /// Reserves `bytes` more. It cannot fail.
    pub grow: unsafe extern "C" fn(consumer: &Self, bytes: u64),
    /// Reserves `bytes` more, or returns the error text of the pool.
    pub try_grow: unsafe extern "C" fn(consumer: &Self, bytes: u64) -> FFI_Option<SString>,
    /// Frees `bytes` of the reserved bytes.
    pub shrink: unsafe extern "C" fn(consumer: &Self, bytes: u64),
    /// Frees all reserved bytes and `private_data`. The owner calls it one time.
    pub release: unsafe extern "C" fn(consumer: &mut Self),
}

// The exporter state is a `MemoryReservation`, which is `Send + Sync`.
unsafe impl Send for FFI_MemoryConsumer {}
unsafe impl Sync for FFI_MemoryConsumer {}

impl FFI_MemoryConsumer {
    fn new(reservation: MemoryReservation) -> Self {
        Self {
            private_data: Box::into_raw(Box::new(reservation)) as *mut c_void,
            grow: consumer_grow_fn,
            try_grow: consumer_try_grow_fn,
            shrink: consumer_shrink_fn,
            release: consumer_release_fn,
        }
    }

    fn reservation(&self) -> &MemoryReservation {
        // SAFETY: `new` set `private_data`; the caller holds a live table.
        unsafe { &*(self.private_data as *const MemoryReservation) }
    }
}

impl Drop for FFI_MemoryConsumer {
    fn drop(&mut self) {
        // SAFETY: `release` matches the table, and it ignores a null `private_data`.
        unsafe { (self.release)(self) }
    }
}

unsafe extern "C" fn consumer_grow_fn(consumer: &FFI_MemoryConsumer, bytes: u64) {
    // This call has no error value, so a panic of the pool is dropped.
    drop_quietly(|| consumer.reservation().grow(bytes as usize));
}

unsafe extern "C" fn consumer_try_grow_fn(
    consumer: &FFI_MemoryConsumer,
    bytes: u64,
) -> FFI_Option<SString> {
    let grown = catch_unwind(AssertUnwindSafe(|| {
        consumer.reservation().try_grow(bytes as usize)
    }));
    let error = match grown {
        Ok(Ok(())) => return FFI_Option::None,
        Ok(Err(DataFusionError::ResourcesExhausted(message))) => message,
        Ok(Err(error)) => error.to_string(),
        Err(payload) => format!(
            "panic in the Beacon memory pool: {}",
            panic_message(payload.as_ref())
        ),
    };
    FFI_Option::Some(SString::from(error.as_str()))
}

unsafe extern "C" fn consumer_shrink_fn(consumer: &FFI_MemoryConsumer, bytes: u64) {
    // `try_shrink` refuses more bytes than the reservation holds, without a panic.
    drop_quietly(|| {
        let _ = consumer.reservation().try_shrink(bytes as usize);
    });
}

unsafe extern "C" fn consumer_release_fn(consumer: &mut FFI_MemoryConsumer) {
    if consumer.private_data.is_null() {
        return;
    }
    // SAFETY: `new` made `private_data` with `Box::into_raw`, and the owner releases one time.
    let reservation = unsafe { Box::from_raw(consumer.private_data as *mut MemoryReservation) };
    consumer.private_data = std::ptr::null_mut();
    drop_quietly(move || drop(reservation));
}

/// An `Arc<dyn MemoryPool>` as an FFI table.
///
/// The first five fields stay at the same place in every version.
#[repr(C)]
pub struct FFI_MemoryPool {
    /// Returns the ABI version of the table. See [`beacon_ffi_abi::BEACON_PLUGIN_SDK_ABI`].
    pub version: unsafe extern "C" fn() -> u64,
    /// Identifies the library that made the table.
    pub library_marker_id: extern "C" fn() -> usize,
    /// The exporter state. Only the exporter reads it.
    pub private_data: *mut c_void,
    /// Makes a new table that shares the inner pool.
    pub clone: unsafe extern "C" fn(pool: &Self) -> Self,
    /// Frees `private_data`. The owner calls it one time.
    pub release: unsafe extern "C" fn(pool: &mut Self),
    /// Registers a consumer with the pool. It starts with zero bytes.
    pub register:
        unsafe extern "C" fn(pool: &Self, name: SString, can_spill: bool) -> FFI_MemoryConsumer,
    /// The bytes that all consumers of the pool reserve.
    pub reserved: unsafe extern "C" fn(pool: &Self) -> u64,
    /// The limit of the pool.
    pub memory_limit: unsafe extern "C" fn(pool: &Self) -> FFI_MemoryLimit,
    /// Returns the extension `id` of this table. `functions` is null when the table does not have it.
    pub extension: unsafe extern "C" fn(table: &Self, id: u64) -> FFI_Extension,
}

// The exporter state is an `Arc<dyn MemoryPool>`, which is `Send + Sync`.
unsafe impl Send for FFI_MemoryPool {}
unsafe impl Sync for FFI_MemoryPool {}

struct PoolPrivateData {
    pool: Arc<dyn MemoryPool>,
}

impl FFI_MemoryPool {
    /// Exports `pool`.
    pub fn new(pool: Arc<dyn MemoryPool>) -> Self {
        let private_data = Box::new(PoolPrivateData { pool });
        Self {
            version: sdk_abi_version,
            library_marker_id: datafusion_ffi::get_library_marker_id,
            private_data: Box::into_raw(private_data) as *mut c_void,
            clone: pool_clone_fn,
            release: pool_release_fn,
            register: pool_register_fn,
            reserved: pool_reserved_fn,
            memory_limit: pool_memory_limit_fn,
            extension: base_extension_fn::<Self>,
        }
    }

    fn pool(&self) -> &Arc<dyn MemoryPool> {
        // SAFETY: `new` set `private_data`; the caller holds a live table.
        unsafe { &(*(self.private_data as *const PoolPrivateData)).pool }
    }
}

impl Clone for FFI_MemoryPool {
    fn clone(&self) -> Self {
        // SAFETY: `clone` matches the table, and `self` is live.
        unsafe { (self.clone)(self) }
    }
}

impl Drop for FFI_MemoryPool {
    fn drop(&mut self) {
        // SAFETY: `release` matches the table, and it ignores a null `private_data`.
        unsafe { (self.release)(self) }
    }
}

impl fmt::Debug for FFI_MemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FFI_MemoryPool").finish_non_exhaustive()
    }
}

unsafe extern "C" fn pool_clone_fn(pool: &FFI_MemoryPool) -> FFI_MemoryPool {
    let cloned = catch_unwind(AssertUnwindSafe(|| {
        FFI_MemoryPool::new(Arc::clone(pool.pool()))
    }));
    // A clone has no error value; stop here instead of an unwind across the boundary.
    cloned.unwrap_or_else(|_| std::process::abort())
}

unsafe extern "C" fn pool_release_fn(pool: &mut FFI_MemoryPool) {
    if pool.private_data.is_null() {
        return;
    }
    // SAFETY: `new` made `private_data` with `Box::into_raw`, and the owner releases one time.
    let data = unsafe { Box::from_raw(pool.private_data as *mut PoolPrivateData) };
    pool.private_data = std::ptr::null_mut();
    drop_quietly(move || drop(data));
}

unsafe extern "C" fn pool_register_fn(
    pool: &FFI_MemoryPool,
    name: SString,
    can_spill: bool,
) -> FFI_MemoryConsumer {
    let registered = catch_unwind(AssertUnwindSafe(|| {
        let consumer = MemoryConsumer::new(name.as_str()).with_can_spill(can_spill);
        FFI_MemoryConsumer::new(consumer.register(pool.pool()))
    }));
    // A registration has no error value; stop here instead of an unwind across the boundary.
    registered.unwrap_or_else(|_| std::process::abort())
}

unsafe extern "C" fn pool_reserved_fn(pool: &FFI_MemoryPool) -> u64 {
    // A panic gives zero: this call has no error value.
    catch_unwind(AssertUnwindSafe(|| pool.pool().reserved() as u64)).unwrap_or(0)
}

unsafe extern "C" fn pool_memory_limit_fn(pool: &FFI_MemoryPool) -> FFI_MemoryLimit {
    let limit = catch_unwind(AssertUnwindSafe(|| pool.pool().memory_limit()));
    let (kind, bytes) = match limit {
        Ok(MemoryLimit::Infinite) => (LIMIT_INFINITE, 0),
        Ok(MemoryLimit::Finite(bytes)) => (LIMIT_FINITE, bytes as u64),
        Ok(MemoryLimit::Unknown) | Err(_) => (LIMIT_UNKNOWN, 0),
    };
    FFI_MemoryLimit { kind, bytes }
}

/// A [`MemoryPool`] over an [`FFI_MemoryPool`] from another library.
///
/// Each consumer that registers here has its own reservation in the exporter pool.
/// Each `grow`, `try_grow` and `shrink` crosses the table.
pub struct ForeignMemoryPool {
    table: FFI_MemoryPool,
    /// The exporter consumers, by the id of the local `MemoryConsumer`.
    consumers: Mutex<HashMap<usize, Arc<FFI_MemoryConsumer>>>,
}

impl ForeignMemoryPool {
    /// A pool over `table`, which another library made.
    ///
    /// Fails when the table has another [`beacon_ffi_abi::BEACON_PLUGIN_SDK_ABI`].
    pub fn new(table: FFI_MemoryPool) -> Result<Self> {
        // SAFETY: `version` has the same place in every table version.
        let version = unsafe { (table.version)() };
        if version != ABI_VERSION {
            return Err(DataFusionError::Plan(format!(
                "memory pool FFI version {version} is not supported (want {ABI_VERSION})"
            )));
        }
        Ok(Self {
            table,
            consumers: Mutex::default(),
        })
    }

    fn consumer(&self, reservation: &MemoryReservation) -> Option<Arc<FFI_MemoryConsumer>> {
        let consumers = self
            .consumers
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        consumers.get(&reservation.consumer().id()).cloned()
    }
}

impl fmt::Debug for ForeignMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForeignMemoryPool").finish_non_exhaustive()
    }
}

impl fmt::Display for ForeignMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}(used: {})", self.name(), self.reserved())
    }
}

// SAFETY for each call below: the live table has this version and matches its pointers.
impl MemoryPool for ForeignMemoryPool {
    fn name(&self) -> &str {
        "beacon"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        let name = SString::from(consumer.name());
        let remote = unsafe { (self.table.register)(&self.table, name, consumer.can_spill()) };
        let old = self
            .consumers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(consumer.id(), Arc::new(remote));
        drop(old);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        let removed = self
            .consumers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&consumer.id());
        // The drop frees the bytes in the exporter pool, outside the lock.
        drop(removed);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        if let Some(consumer) = self.consumer(reservation) {
            unsafe { (consumer.grow)(&consumer, additional as u64) };
        }
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        if let Some(consumer) = self.consumer(reservation) {
            unsafe { (consumer.shrink)(&consumer, shrink as u64) };
        }
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        let Some(consumer) = self.consumer(reservation) else {
            return Err(DataFusionError::Internal(format!(
                "memory consumer `{}` is not registered with the Beacon pool",
                reservation.consumer().name()
            )));
        };
        let error = unsafe { (consumer.try_grow)(&consumer, additional as u64) };
        match error.into_option() {
            None => Ok(()),
            Some(message) => Err(DataFusionError::ResourcesExhausted(
                message.as_str().to_string(),
            )),
        }
    }

    fn reserved(&self) -> usize {
        unsafe { (self.table.reserved)(&self.table) as usize }
    }

    fn memory_limit(&self) -> MemoryLimit {
        let limit = unsafe { (self.table.memory_limit)(&self.table) };
        match limit.kind {
            LIMIT_INFINITE => MemoryLimit::Infinite,
            LIMIT_FINITE => MemoryLimit::Finite(limit.bytes as usize),
            _ => MemoryLimit::Unknown,
        }
    }
}

impl TryFrom<FFI_MemoryPool> for Arc<dyn MemoryPool> {
    type Error = DataFusionError;

    /// Returns the original pool when this library made the table.
    ///
    /// Fails when the table has another [`beacon_ffi_abi::BEACON_PLUGIN_SDK_ABI`].
    fn try_from(table: FFI_MemoryPool) -> Result<Self> {
        if (table.library_marker_id)() == datafusion_ffi::get_library_marker_id() {
            return Ok(Arc::clone(table.pool()));
        }
        Ok(Arc::new(ForeignMemoryPool::new(table)?))
    }
}

#[cfg(test)]
mod tests {
    use datafusion::execution::memory_pool::{FairSpillPool, GreedyMemoryPool};

    use beacon_ffi_abi::{FFI_EchoFunctions, extension_id};

    use super::*;
    use crate::testing::{foreign_marker_id, foreign_pool};

    extern "C" fn next_version() -> u64 {
        ABI_VERSION + 1
    }

    /// A host pool of 100 bytes, and the same pool through the foreign path.
    fn pools() -> (Arc<dyn MemoryPool>, Arc<dyn MemoryPool>) {
        let host: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let foreign = Arc::<dyn MemoryPool>::try_from(foreign_pool(Arc::clone(&host))).unwrap();
        (host, foreign)
    }

    #[test]
    fn a_reservation_counts_in_the_host_pool() {
        let (host, foreign) = pools();
        let reservation = MemoryConsumer::new("scan").register(&foreign);
        reservation.try_grow(60).unwrap();
        assert_eq!(host.reserved(), 60);
        reservation.grow(10);
        assert_eq!(host.reserved(), 70);
        reservation.shrink(30);
        assert_eq!(host.reserved(), 40);
        assert_eq!(reservation.size(), 40);
    }

    #[test]
    fn a_grow_above_the_limit_is_resources_exhausted() {
        let (host, foreign) = pools();
        let reservation = MemoryConsumer::new("scan").register(&foreign);
        reservation.try_grow(60).unwrap();
        let error = reservation.try_grow(50).unwrap_err();
        assert!(
            matches!(error, DataFusionError::ResourcesExhausted(_)),
            "{error:?}"
        );
        assert_eq!(error.to_string().matches("Resources exhausted").count(), 1);
        assert_eq!(host.reserved(), 60);
        assert_eq!(reservation.size(), 60);
    }

    #[test]
    fn a_drop_frees_the_host_bytes() {
        let (host, foreign) = pools();
        let reservation = MemoryConsumer::new("scan").register(&foreign);
        reservation.try_grow(60).unwrap();
        drop(reservation);
        assert_eq!(host.reserved(), 0);
    }

    #[test]
    fn two_consumers_do_not_share_bytes() {
        let (host, foreign) = pools();
        let first = MemoryConsumer::new("scan").register(&foreign);
        let second = MemoryConsumer::new("scan").register(&foreign);
        first.try_grow(30).unwrap();
        second.try_grow(40).unwrap();
        assert_eq!(host.reserved(), 70);
        drop(first);
        assert_eq!(host.reserved(), 40);
    }

    #[test]
    fn a_split_reservation_keeps_the_total() {
        let (host, foreign) = pools();
        let reservation = MemoryConsumer::new("scan").register(&foreign);
        reservation.try_grow(50).unwrap();
        let part = reservation.split(20);
        assert_eq!(host.reserved(), 50);
        drop(part);
        assert_eq!(host.reserved(), 30);
        // The registration lives until the last part drops.
        let empty = reservation.new_empty();
        drop(reservation);
        assert_eq!(host.reserved(), 0);
        empty.try_grow(10).unwrap();
        assert_eq!(host.reserved(), 10);
    }

    #[test]
    fn the_limit_and_reserved_cross() {
        let (host, foreign) = pools();
        assert!(matches!(foreign.memory_limit(), MemoryLimit::Finite(100)));
        let reservation = MemoryConsumer::new("scan").register(&foreign);
        reservation.try_grow(24).unwrap();
        assert_eq!(foreign.reserved(), 24);
        assert_eq!(foreign.reserved(), host.reserved());
    }

    #[test]
    fn a_spill_consumer_registers_as_spillable() {
        let host: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(100));
        let foreign = Arc::<dyn MemoryPool>::try_from(foreign_pool(Arc::clone(&host))).unwrap();
        let plain = MemoryConsumer::new("plain").register(&foreign);
        let spill = MemoryConsumer::new("spill")
            .with_can_spill(true)
            .register(&foreign);
        plain.try_grow(40).unwrap();
        // A spillable consumer gets only the bytes that the plain consumers leave.
        assert!(spill.try_grow(100).is_err());
        spill.try_grow(60).unwrap();
        assert_eq!(host.reserved(), 100);
    }

    #[test]
    fn the_local_marker_returns_the_original_pool() {
        let host: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let back = Arc::<dyn MemoryPool>::try_from(FFI_MemoryPool::new(Arc::clone(&host))).unwrap();
        assert!(Arc::ptr_eq(&host, &back));
    }

    #[test]
    fn a_cloned_table_shares_the_pool() {
        let host: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let table = foreign_pool(Arc::clone(&host));
        let mut cloned = table.clone();
        cloned.library_marker_id = foreign_marker_id;
        drop(table);
        let foreign = Arc::<dyn MemoryPool>::try_from(cloned).unwrap();
        let reservation = MemoryConsumer::new("scan").register(&foreign);
        reservation.try_grow(10).unwrap();
        assert_eq!(host.reserved(), 10);
    }

    #[test]
    fn another_version_is_refused() {
        let mut table = foreign_pool(Arc::new(GreedyMemoryPool::new(100)));
        table.version = next_version;
        let error = Arc::<dyn MemoryPool>::try_from(table)
            .unwrap_err()
            .to_string();
        let want = format!(
            "memory pool FFI version {} is not supported (want {})",
            ABI_VERSION + 1,
            ABI_VERSION
        );
        assert!(error.contains(&want), "{error}");
    }

    fn pool_table() -> FFI_MemoryPool {
        foreign_pool(Arc::new(GreedyMemoryPool::new(100)))
    }

    #[test]
    fn the_pool_table_has_the_echo_extension() {
        let table = pool_table();
        // SAFETY: the table is alive, and `TEST_ECHO` gives an `FFI_EchoFunctions` table.
        let answer = unsafe {
            let extension = (table.extension)(&table, extension_id::TEST_ECHO);
            let functions = extension.functions::<FFI_EchoFunctions>().unwrap();
            (functions.echo)(&extension, 7)
        };
        assert_eq!(answer, 7);
    }

    #[test]
    fn the_pool_table_has_no_unknown_extension() {
        let table = pool_table();
        // SAFETY: the table is alive.
        assert!(unsafe { (table.extension)(&table, 1) }.is_none());
    }
}
