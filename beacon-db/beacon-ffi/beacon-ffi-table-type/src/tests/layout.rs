//! The layout of ABI 8. A change here is a break: see BEACON_PLUGIN_SDK_ABI.

#[path = "../../../beacon-ffi-abi/tests/support/layout.rs"]
#[macro_use]
mod layout;

use crate::FFI_PluginTableType;

const EXPECTED: &str = "
FFI_PluginTableType size=232 align=8 version=0 name=8 factory=32 extension=224
";

fn actual() -> String {
    let mut out = String::from("\n");
    layout_line!(
        out,
        FFI_PluginTableType {
            version,
            name,
            factory,
            extension
        }
    );
    out
}

#[test]
fn the_frozen_layout_does_not_change() {
    assert_eq!(actual(), EXPECTED, "actual layout:{}", actual());
}
