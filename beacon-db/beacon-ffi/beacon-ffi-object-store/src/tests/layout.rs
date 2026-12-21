//! The layout of ABI 8. A change here is a break: see BEACON_PLUGIN_SDK_ABI.

#[path = "../../../beacon-ffi-abi/tests/support/layout.rs"]
#[macro_use]
mod layout;

use crate::bytes::FFI_Bytes;
use crate::error::{FFI_ErrorKind, FFI_ObjectStoreError, FFI_ObjectStoreResult};
use crate::export::{FFI_GetResult, FFI_ObjectStore};
use crate::multipart::FFI_MultipartUpload;
use crate::options::{
    FFI_Attribute, FFI_Attributes, FFI_CopyOptions, FFI_GetOptions, FFI_GetRange,
    FFI_GetResultMeta, FFI_ListResult, FFI_ObjectMeta, FFI_PutMode, FFI_PutMultipartOptions,
    FFI_PutOptions, FFI_PutResult, FFI_Range, FFI_RenameOptions, FFI_TagSet,
};
use crate::stream::{FFI_BytesStream, FFI_MetaStream, FFI_PathStream};

const EXPECTED: &str = "
FFI_Bytes size=32 align=8
FFI_ErrorKind size=4 align=4
FFI_ErrorKind values Generic=0 NotFound=1 InvalidPath=2 JoinError=3 NotSupported=4 \
AlreadyExists=5 Precondition=6 NotModified=7 NotImplemented=8 PermissionDenied=9 \
Unauthenticated=10 UnknownConfigurationKey=11
FFI_ObjectStoreError size=128 align=8 kind=0 store=8 path=32 message=56 detail_a=80 detail_b=104
FFI_ObjectStoreResult<()> size=136 align=8
FFI_ObjectStoreResult<FFI_PutResult> size=136 align=8
FFI_ObjectStoreResult<FFI_GetResult> size=176 align=8
FFI_ObjectStoreResult<FFI_ListResult> size=136 align=8
FFI_ObjectStoreResult<FFI_MultipartUpload> size=136 align=8
FFI_GetResult size=168 align=8 meta=0 payload=144
FFI_ObjectStore size=136 align=8 version=0 library_marker_id=8 private_data=16 clone=24 \
release=32 display=40 get_opts=48 get_ranges=56 put_opts=64 put_multipart_opts=72 \
delete_stream=80 list=88 list_with_offset=96 list_with_delimiter=104 copy_opts=112 \
rename_opts=120 extension=128
FFI_MultipartUpload size=64 align=8 version=0 library_marker_id=8 put_part=16 complete=24 \
abort=32 release=40 private_data=48 extension=56
FFI_ObjectMeta size=104 align=8 location=0 last_modified_ns=24 size=32 e_tag=40 version=72
FFI_GetRange size=24 align=8
FFI_GetOptions size=168 align=8 if_match=0 if_none_match=32 if_modified_since=64 \
if_unmodified_since=80 range=96 version=128 head=160
FFI_Attribute size=48 align=8 key=0 value=24
FFI_Attributes size=24 align=8
FFI_TagSet size=24 align=8 encoded=0
FFI_PutMode size=72 align=8
FFI_PutOptions size=120 align=8 mode=0 tags=72 attributes=96
FFI_PutMultipartOptions size=48 align=8 tags=0 attributes=24
FFI_PutResult size=64 align=8 e_tag=0 version=32
FFI_CopyOptions size=1 align=1 mode=0
FFI_RenameOptions size=1 align=1 target_mode=0
FFI_ListResult size=48 align=8 common_prefixes=0 objects=24
FFI_Range size=16 align=8 start=0 end=8
FFI_GetResultMeta size=144 align=8 meta=0 range_start=104 range_end=112 attributes=120
FFI_BytesStream size=24 align=8 poll_next=0 release=8 private_data=16
FFI_MetaStream size=24 align=8 poll_next=0 release=8 private_data=16
FFI_PathStream size=24 align=8 poll_next=0 release=8 private_data=16
";

/// One line with the number of each error kind.
fn error_kinds() -> String {
    let kinds = [
        ("Generic", FFI_ErrorKind::Generic),
        ("NotFound", FFI_ErrorKind::NotFound),
        ("InvalidPath", FFI_ErrorKind::InvalidPath),
        ("JoinError", FFI_ErrorKind::JoinError),
        ("NotSupported", FFI_ErrorKind::NotSupported),
        ("AlreadyExists", FFI_ErrorKind::AlreadyExists),
        ("Precondition", FFI_ErrorKind::Precondition),
        ("NotModified", FFI_ErrorKind::NotModified),
        ("NotImplemented", FFI_ErrorKind::NotImplemented),
        ("PermissionDenied", FFI_ErrorKind::PermissionDenied),
        ("Unauthenticated", FFI_ErrorKind::Unauthenticated),
        (
            "UnknownConfigurationKey",
            FFI_ErrorKind::UnknownConfigurationKey,
        ),
    ];
    let mut line = String::from("FFI_ErrorKind values");
    for (name, kind) in kinds {
        line.push_str(&format!(" {name}={}", kind as u32));
    }
    line.push('\n');
    line
}

fn actual() -> String {
    let mut out = String::from("\n");
    // The fields of `FFI_Bytes` are private.
    layout_line!(out, FFI_Bytes {});
    layout_line!(out, FFI_ErrorKind {});
    out.push_str(&error_kinds());
    layout_line!(
        out,
        FFI_ObjectStoreError {
            kind,
            store,
            path,
            message,
            detail_a,
            detail_b,
        }
    );
    layout_line!(out, FFI_ObjectStoreResult<()> {});
    layout_line!(out, FFI_ObjectStoreResult<FFI_PutResult> {});
    layout_line!(out, FFI_ObjectStoreResult<FFI_GetResult> {});
    layout_line!(out, FFI_ObjectStoreResult<FFI_ListResult> {});
    layout_line!(out, FFI_ObjectStoreResult<FFI_MultipartUpload> {});
    layout_line!(out, FFI_GetResult { meta, payload });
    layout_line!(
        out,
        FFI_ObjectStore {
            version,
            library_marker_id,
            private_data,
            clone,
            release,
            display,
            get_opts,
            get_ranges,
            put_opts,
            put_multipart_opts,
            delete_stream,
            list,
            list_with_offset,
            list_with_delimiter,
            copy_opts,
            rename_opts,
            extension,
        }
    );
    layout_line!(
        out,
        FFI_MultipartUpload {
            version,
            library_marker_id,
            put_part,
            complete,
            abort,
            release,
            private_data,
            extension,
        }
    );
    layout_line!(
        out,
        FFI_ObjectMeta {
            location,
            last_modified_ns,
            size,
            e_tag,
            version,
        }
    );
    layout_line!(out, FFI_GetRange {});
    layout_line!(
        out,
        FFI_GetOptions {
            if_match,
            if_none_match,
            if_modified_since,
            if_unmodified_since,
            range,
            version,
            head,
        }
    );
    layout_line!(out, FFI_Attribute { key, value });
    layout_line!(out, FFI_Attributes {});
    layout_line!(out, FFI_TagSet { encoded });
    layout_line!(out, FFI_PutMode {});
    layout_line!(
        out,
        FFI_PutOptions {
            mode,
            tags,
            attributes
        }
    );
    layout_line!(out, FFI_PutMultipartOptions { tags, attributes });
    layout_line!(out, FFI_PutResult { e_tag, version });
    layout_line!(out, FFI_CopyOptions { mode });
    layout_line!(out, FFI_RenameOptions { target_mode });
    layout_line!(
        out,
        FFI_ListResult {
            common_prefixes,
            objects
        }
    );
    layout_line!(out, FFI_Range { start, end });
    layout_line!(
        out,
        FFI_GetResultMeta {
            meta,
            range_start,
            range_end,
            attributes,
        }
    );
    layout_line!(
        out,
        FFI_BytesStream {
            poll_next,
            release,
            private_data
        }
    );
    layout_line!(
        out,
        FFI_MetaStream {
            poll_next,
            release,
            private_data
        }
    );
    layout_line!(
        out,
        FFI_PathStream {
            poll_next,
            release,
            private_data
        }
    );
    out
}

#[test]
fn the_frozen_layout_does_not_change() {
    assert_eq!(actual(), EXPECTED, "actual layout:{}", actual());
}
