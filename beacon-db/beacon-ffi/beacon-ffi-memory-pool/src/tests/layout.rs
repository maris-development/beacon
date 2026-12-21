//! The layout of ABI 8. A change here is a break: see BEACON_PLUGIN_SDK_ABI.

#[path = "../../../beacon-ffi-abi/tests/support/layout.rs"]
#[macro_use]
mod layout;

use crate::{FFI_MemoryConsumer, FFI_MemoryLimit, FFI_MemoryPool};

const EXPECTED: &str = "
FFI_MemoryLimit size=16 align=8 kind=0 bytes=8
FFI_MemoryConsumer size=40 align=8 private_data=0 grow=8 try_grow=16 shrink=24 release=32
FFI_MemoryPool size=72 align=8 version=0 library_marker_id=8 private_data=16 clone=24 release=32 \
register=40 reserved=48 memory_limit=56 extension=64
";

fn actual() -> String {
    let mut out = String::from("\n");
    layout_line!(out, FFI_MemoryLimit { kind, bytes });
    layout_line!(
        out,
        FFI_MemoryConsumer {
            private_data,
            grow,
            try_grow,
            shrink,
            release,
        }
    );
    layout_line!(
        out,
        FFI_MemoryPool {
            version,
            library_marker_id,
            private_data,
            clone,
            release,
            register,
            reserved,
            memory_limit,
            extension,
        }
    );
    out
}

#[test]
fn the_frozen_layout_does_not_change() {
    assert_eq!(actual(), EXPECTED, "actual layout:{}", actual());
}
