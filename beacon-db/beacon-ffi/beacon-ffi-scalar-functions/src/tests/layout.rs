//! The layout of ABI 8. A change here is a break: see BEACON_PLUGIN_SDK_ABI.

#[path = "../../../beacon-ffi-abi/tests/support/layout.rs"]
#[macro_use]
mod layout;

use crate::FFI_ScalarFunction;
use crate::hooks_ffi::{FFI_FunctionHooks, FFI_Implied};

const EXPECTED: &str = "
FFI_Implied size=32 align=8 exact=0 expr=8
FFI_FunctionHooks size=64 align=8 name=0 implied=24 bounds=32 propagate=40 release=48 private_data=56
FFI_ScalarFunction size=232 align=8 udf=0 invoke=144 hooks=152 extension=224
";

fn actual() -> String {
    let mut out = String::from("\n");
    layout_line!(out, FFI_Implied { exact, expr });
    layout_line!(
        out,
        FFI_FunctionHooks {
            name,
            implied,
            bounds,
            propagate,
            release,
            private_data,
        }
    );
    layout_line!(
        out,
        FFI_ScalarFunction {
            udf,
            invoke,
            hooks,
            extension
        }
    );
    out
}

#[test]
fn the_frozen_layout_does_not_change() {
    assert_eq!(actual(), EXPECTED, "actual layout:{}", actual());
}
