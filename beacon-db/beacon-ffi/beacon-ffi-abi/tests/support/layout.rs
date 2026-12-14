//! The line format of the layout tests of the `beacon-ffi-*` crates.
//!
//! Each crate includes this file with `#[path]` in its `layout_tests` module.

/// Appends one line to `$out`: the type, its size, its alignment and the offset of each field.
macro_rules! layout_line {
    ($out:expr, $ty:ty { $($field:ident),* $(,)? }) => {{
        $out.push_str(&format!(
            "{} size={} align={}",
            stringify!($ty),
            std::mem::size_of::<$ty>(),
            std::mem::align_of::<$ty>()
        ));
        $(
            $out.push_str(&format!(
                " {}={}",
                stringify!($field),
                std::mem::offset_of!($ty, $field)
            ));
        )*
        $out.push('\n');
    }};
}
