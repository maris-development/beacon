//! The line format of the layout tests of the `beacon-ffi-*` crates.
//!
//! Each crate includes this file with `#[path]` in its `src/tests/layout.rs`.

/// Appends one line to `$out`: the type, its size, its alignment and the offset of each field.
///
/// With a field list, the list must name each field of the struct, or the test does not compile.
/// Use an empty list only for an enum or for a struct with private fields.
macro_rules! layout_line {
    ($out:expr, $ty:ty {}) => {{
        $out.push_str(&format!(
            "{} size={} align={}\n",
            stringify!($ty),
            std::mem::size_of::<$ty>(),
            std::mem::align_of::<$ty>()
        ));
    }};
    ($out:expr, $name:path { $($field:ident),+ $(,)? }) => {{
        // A field that is not in the list is a compile error here.
        #[allow(dead_code)]
        fn each_field_is_in_the_list(value: &$name) {
            let $name { $($field: _),+ } = value;
        }
        $out.push_str(&format!(
            "{} size={} align={}",
            stringify!($name),
            std::mem::size_of::<$name>(),
            std::mem::align_of::<$name>()
        ));
        $(
            $out.push_str(&format!(
                " {}={}",
                stringify!($field),
                std::mem::offset_of!($name, $field)
            ));
        )+
        $out.push('\n');
    }};
}
