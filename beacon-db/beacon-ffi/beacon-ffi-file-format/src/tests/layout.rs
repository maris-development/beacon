//! The layout of ABI 8. A change here is a break: see BEACON_PLUGIN_SDK_ABI.

#[path = "../../../beacon-ffi-abi/tests/support/layout.rs"]
#[macro_use]
mod layout;

use crate::export::FFI_FileFormat;
use crate::factory::{FFI_FileFormatFactory, FFI_OptionPair};
use crate::types::{FFI_ArgSpec, FFI_ScanRequest, FFI_SortKey, FFI_WriteRequest};

const EXPECTED: &str = "
FFI_OptionPair size=48 align=8 key=0 value=24
FFI_ArgSpec size=32 align=8 option_key=0 kind=24
FFI_SortKey size=32 align=8 column=0 descending=24 nulls_first=25
FFI_ScanRequest size=216 align=8 schema=0 filters=72 limit=96 batch_size=112 memory_pool=120 \
extensions=192
FFI_WriteRequest size=224 align=8 path=0 schema=24 local_path=96 memory_pool=128 extensions=200
FFI_FileFormatFactory size=128 align=8 version=0 library_marker_id=8 name=16 extensions=24 \
output_kind=32 table_function_args=40 can_write=48 split_output=56 content_type=64 \
writes_directory=72 wants_local_file=80 create=88 clone=96 release=104 private_data=112 \
extension=120
FFI_FileFormat size=88 align=8 version=0 library_marker_id=8 infer_schema=16 infer_stats=24 \
open=32 write_ordering=40 write=48 clone=56 release=64 private_data=72 extension=80
";

fn actual() -> String {
    let mut out = String::from("\n");
    layout_line!(out, FFI_OptionPair { key, value });
    layout_line!(out, FFI_ArgSpec { option_key, kind });
    layout_line!(
        out,
        FFI_SortKey {
            column,
            descending,
            nulls_first
        }
    );
    layout_line!(
        out,
        FFI_ScanRequest {
            schema,
            filters,
            limit,
            batch_size,
            memory_pool,
            extensions,
        }
    );
    layout_line!(
        out,
        FFI_WriteRequest {
            path,
            schema,
            local_path,
            memory_pool,
            extensions,
        }
    );
    layout_line!(
        out,
        FFI_FileFormatFactory {
            version,
            library_marker_id,
            name,
            extensions,
            output_kind,
            table_function_args,
            can_write,
            split_output,
            content_type,
            writes_directory,
            wants_local_file,
            create,
            clone,
            release,
            private_data,
            extension,
        }
    );
    layout_line!(
        out,
        FFI_FileFormat {
            version,
            library_marker_id,
            infer_schema,
            infer_stats,
            open,
            write_ordering,
            write,
            clone,
            release,
            private_data,
            extension,
        }
    );
    out
}

#[test]
fn the_frozen_layout_does_not_change() {
    assert_eq!(actual(), EXPECTED, "actual layout:{}", actual());
}
