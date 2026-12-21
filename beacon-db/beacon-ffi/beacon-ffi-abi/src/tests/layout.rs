//! The layout of ABI 8. A change here is a break: see BEACON_PLUGIN_SDK_ABI.

#[path = "../../tests/support/layout.rs"]
#[macro_use]
mod layout;

use crate::{BeaconPluginAbi, FFI_EchoFunctions, FFI_Extension, FFI_RequestExtensions};

const EXPECTED: &str = "
BeaconPluginAbi size=16 align=8 sdk_abi=0 ffi_major=8
FFI_Extension size=24 align=8 functions=0 private_data=8 release=16
FFI_EchoFunctions size=8 align=8 echo=0
FFI_RequestExtensions size=24 align=8 private_data=0 get=8 release=16
";

fn actual() -> String {
    let mut out = String::from("\n");
    layout_line!(out, BeaconPluginAbi { sdk_abi, ffi_major });
    layout_line!(
        out,
        FFI_Extension {
            functions,
            private_data,
            release
        }
    );
    layout_line!(out, FFI_EchoFunctions { echo });
    layout_line!(
        out,
        FFI_RequestExtensions {
            private_data,
            get,
            release
        }
    );
    out
}

#[test]
fn the_frozen_layout_does_not_change() {
    assert_eq!(actual(), EXPECTED, "actual layout:{}", actual());
}
