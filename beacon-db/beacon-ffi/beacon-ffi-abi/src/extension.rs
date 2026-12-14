//! The extension lookup of the FFI tables.
//!
//! The layout of each FFI table is frozen. A new feature of a table is an extension: a
//! function table behind an id. The other side asks the table for the id and gets an
//! [`FFI_Extension`], which is empty when the table does not have the extension.

use std::ffi::c_void;
use std::fmt;
use std::ptr;

/// The ids of the extensions. An id is never used for a second extension.
pub mod extension_id {
    /// The first id of the test range. The ids of real extensions start at 1.
    pub const TEST_BASE: u64 = 1 << 63;
    /// The echo extension, for tests of the lookup. See [`super::FFI_EchoFunctions`].
    pub const TEST_ECHO: u64 = TEST_BASE;
}

/// One extension of an FFI table, as the `extension` function of the table returns it.
///
/// The handle owns its data, so it stays valid after its table is gone.
#[repr(C)]
pub struct FFI_Extension {
    /// The `#[repr(C)]` function table of the extension, or null when the table does not have it.
    pub functions: *const c_void,
    /// The data of the extension. The exporter owns it.
    pub private_data: *mut c_void,
    /// Frees `private_data` and makes the handle empty. A second call does nothing.
    pub release: unsafe extern "C" fn(extension: &mut Self),
}

// SAFETY: the exporter gives only data that is `Send` and `Sync`.
unsafe impl Send for FFI_Extension {}
unsafe impl Sync for FFI_Extension {}

unsafe extern "C" fn release_nothing(_extension: &mut FFI_Extension) {}

impl FFI_Extension {
    /// The empty handle: the answer for an id that the table does not have.
    pub fn none() -> Self {
        Self {
            functions: ptr::null(),
            private_data: ptr::null_mut(),
            release: release_nothing,
        }
    }

    /// True when the table does not have the extension.
    pub fn is_none(&self) -> bool {
        self.functions.is_null()
    }

    /// The function table of the extension, or `None` for an empty handle.
    ///
    /// # Safety
    ///
    /// `T` is the function table type of the id that gave this handle.
    pub unsafe fn functions<T>(&self) -> Option<&T> {
        // SAFETY: a table that is not null has the type `T`, and it lives as long as the handle.
        unsafe { self.functions.cast::<T>().as_ref() }
    }
}

impl Drop for FFI_Extension {
    fn drop(&mut self) {
        let release = self.release;
        // SAFETY: `release` accepts each state of the handle.
        unsafe { release(self) };
    }
}

impl fmt::Debug for FFI_Extension {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FFI_Extension")
            .field("is_none", &self.is_none())
            .finish()
    }
}

/// The function table of [`extension_id::TEST_ECHO`].
#[repr(C)]
pub struct FFI_EchoFunctions {
    /// Returns `value`.
    pub echo: unsafe extern "C" fn(extension: &FFI_Extension, value: u64) -> u64,
}

static ECHO_FUNCTIONS: FFI_EchoFunctions = FFI_EchoFunctions { echo: echo_fn };

unsafe extern "C" fn echo_fn(_extension: &FFI_Extension, value: u64) -> u64 {
    value
}

unsafe extern "C" fn release_echo(extension: &mut FFI_Extension) {
    if !extension.private_data.is_null() {
        // SAFETY: `echo_extension` made the pointer from a `Box<u64>`, and it is freed once.
        drop(unsafe { Box::from_raw(extension.private_data.cast::<u64>()) });
    }
    extension.private_data = ptr::null_mut();
    extension.functions = ptr::null();
}

fn echo_extension() -> FFI_Extension {
    FFI_Extension {
        functions: ptr::from_ref(&ECHO_FUNCTIONS).cast(),
        // The data has no use. It proves that a handle owns and frees data.
        private_data: Box::into_raw(Box::new(0_u64)).cast(),
        release: release_echo,
    }
}

/// The extensions that each table of this SDK has. The `extension` function of each table
/// calls it for an id that the table does not have itself.
pub fn base_extension(id: u64) -> FFI_Extension {
    if id == extension_id::TEST_ECHO {
        echo_extension()
    } else {
        FFI_Extension::none()
    }
}

/// [`base_extension`] as the `extension` function of a table of type `T`.
///
/// # Safety
///
/// It does not read `_table`, so each call is safe.
pub unsafe extern "C" fn base_extension_fn<T>(_table: &T, id: u64) -> FFI_Extension {
    base_extension(id)
}

/// New data of a request, by extension id. It is the last field of each request struct.
#[repr(C)]
pub struct FFI_RequestExtensions {
    /// The data of the extensions. The exporter owns it.
    pub private_data: *mut c_void,
    /// Returns the data of extension `id`, or null. The data lives as long as this struct.
    pub get: unsafe extern "C" fn(extensions: &Self, id: u64) -> *const c_void,
    /// Frees the data. A second call does nothing.
    pub release: unsafe extern "C" fn(extensions: &mut Self),
}

// SAFETY: the exporter gives only data that is `Send` and `Sync`.
unsafe impl Send for FFI_RequestExtensions {}
unsafe impl Sync for FFI_RequestExtensions {}

/// The data of [`extension_id::TEST_ECHO`] in a request.
static ECHO_DATA: u64 = 710;

unsafe extern "C" fn base_get(_extensions: &FFI_RequestExtensions, id: u64) -> *const c_void {
    if id == extension_id::TEST_ECHO {
        ptr::from_ref(&ECHO_DATA).cast()
    } else {
        ptr::null()
    }
}

unsafe extern "C" fn base_release(_extensions: &mut FFI_RequestExtensions) {}

impl FFI_RequestExtensions {
    /// The extensions that each request of this SDK has.
    pub fn base() -> Self {
        Self {
            private_data: ptr::null_mut(),
            get: base_get,
            release: base_release,
        }
    }

    /// The data of extension `id`, or `None` when the request does not have it.
    ///
    /// # Safety
    ///
    /// `T` is the data type of `id`.
    pub unsafe fn data<T>(&self, id: u64) -> Option<&T> {
        // SAFETY: data that is not null has the type `T`, and it lives as long as `self`.
        unsafe { (self.get)(self, id).cast::<T>().as_ref() }
    }
}

impl Drop for FFI_RequestExtensions {
    fn drop(&mut self) {
        let release = self.release;
        // SAFETY: `release` accepts each state of the struct.
        unsafe { release(self) };
    }
}

impl fmt::Debug for FFI_RequestExtensions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FFI_RequestExtensions")
            .field("has_data", &!self.private_data.is_null())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_id_gives_no_extension() {
        let extension = base_extension(1);
        assert!(extension.is_none());
        // SAFETY: an empty handle gives no table.
        assert!(unsafe { extension.functions::<FFI_EchoFunctions>() }.is_none());
    }

    #[test]
    fn the_echo_extension_answers() {
        let extension = base_extension(extension_id::TEST_ECHO);
        // SAFETY: `TEST_ECHO` gives an `FFI_EchoFunctions` table.
        let functions = unsafe { extension.functions::<FFI_EchoFunctions>() }.unwrap();
        // SAFETY: the handle is alive.
        assert_eq!(unsafe { (functions.echo)(&extension, 42) }, 42);
    }

    #[test]
    fn release_twice_does_nothing() {
        let mut extension = base_extension(extension_id::TEST_ECHO);
        let release = extension.release;
        // SAFETY: `release` accepts a released handle.
        unsafe { release(&mut extension) };
        unsafe { release(&mut extension) };
        assert!(extension.is_none());
    }

    #[test]
    fn release_of_an_empty_handle_does_nothing() {
        let mut extension = FFI_Extension::none();
        let release = extension.release;
        // SAFETY: `release` accepts an empty handle.
        unsafe { release(&mut extension) };
        assert!(extension.is_none());
    }

    #[test]
    fn request_extensions_give_data_by_id() {
        let extensions = FFI_RequestExtensions::base();
        // SAFETY: `TEST_ECHO` gives a `u64`.
        assert_eq!(
            unsafe { extensions.data::<u64>(extension_id::TEST_ECHO) },
            Some(&710)
        );
        assert!(unsafe { extensions.data::<u64>(1) }.is_none());
    }

    #[test]
    fn the_test_range_starts_at_bit_63() {
        assert_eq!(extension_id::TEST_BASE, 1 << 63);
        assert_eq!(extension_id::TEST_ECHO, extension_id::TEST_BASE);
    }
}
