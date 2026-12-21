//! The layout of ABI 8. A change here is a break: see BEACON_PLUGIN_SDK_ABI.

#[path = "../../../beacon-ffi-abi/tests/support/layout.rs"]
#[macro_use]
mod layout;

use crate::ffi::{FFI_Host, FFI_ResolvedLocation};

const EXPECTED: &str = "
FFI_ResolvedLocation size=56 align=8 store_url=0 path=32
FFI_Host size=88 align=8 version=0 library_marker_id=8 private_data=16 clone=24 release=32 \
object_store=40 resolve=48 datasets_url=56 datasets_base_url=64 memory_pool=72 extension=80
";

fn actual() -> String {
    let mut out = String::from("\n");
    layout_line!(out, FFI_ResolvedLocation { store_url, path });
    layout_line!(
        out,
        FFI_Host {
            version,
            library_marker_id,
            private_data,
            clone,
            release,
            object_store,
            resolve,
            datasets_url,
            datasets_base_url,
            memory_pool,
            extension,
        }
    );
    out
}

#[test]
fn the_frozen_layout_does_not_change() {
    assert_eq!(actual(), EXPECTED, "actual layout:{}", actual());
}
