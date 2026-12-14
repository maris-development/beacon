//! Opens a native plugin library and reads its functions through datafusion-ffi.

use std::path::Path;

use anyhow::Context as _;
use beacon_plugin_sdk::datafusion_ffi::{self, util::FFI_Result};
use beacon_plugin_sdk::file_format::{FFI_FileFormatFactory, FileFormatsFn, FILE_FORMATS_SYMBOL};
use beacon_plugin_sdk::scalar_functions::{
    import_scalar_function, ScalarFunctionsFn, SCALAR_FUNCTIONS_SYMBOL,
};
use beacon_plugin_sdk::host::ffi::FFI_Host;
use beacon_plugin_sdk::table_type::{FFI_PluginTableType, TableTypesFn, TABLE_TYPES_SYMBOL};
use beacon_plugin_sdk::{AbiFn, BeaconPluginAbi, ABI_SYMBOL, BEACON_PLUGIN_SDK_ABI};
use datafusion::logical_expr::ScalarUDF;
use parking_lot::Mutex;

/// What a native library exports: functions, file formats, table types, or a mix.
pub struct NativeExports {
    /// The scalar functions.
    pub functions: Vec<ScalarUDF>,
    /// The file format factories. The host imports them with its runtime handle.
    pub formats: Vec<FFI_FileFormatFactory>,
    /// The table types.
    pub table_types: Vec<FFI_PluginTableType>,
}

impl std::fmt::Debug for NativeExports {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NativeExports")
            .field("functions", &self.functions.len())
            .field("formats", &self.formats.len())
            .field("table_types", &self.table_types.len())
            .finish()
    }
}

/// Every native library that opened. Never dropped: plugin code may still run.
static LIBRARIES: Mutex<Vec<libloading::Library>> = Mutex::new(Vec::new());

/// The file name of native library `name` on this platform, such as `libexample.so`.
pub fn library_file_name(name: &str) -> String {
    format!(
        "{}{name}{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    )
}

/// Opens the library at `path`, checks its ABI and returns its functions.
///
/// `host` makes the host value for the table types. It runs only when the library has some.
///
/// A library that opens stays loaded until the process stops, also when a check fails:
/// the functions point into its code, and the library ran code at load.
pub fn load_native(
    path: &Path,
    host: impl FnOnce() -> FFI_Host,
) -> anyhow::Result<NativeExports> {
    if !path.is_file() {
        return Err(missing_library(path));
    }
    // SAFETY: a plugin library is trusted code that a super-user installed.
    let library = unsafe { libloading::Library::new(path) }
        .with_context(|| format!("cannot open native library {}", path.display()))?;
    let result = exports(&library, host);
    LIBRARIES.lock().push(library);
    result
}

/// Names the files next to a missing library, such as a `.so` file on Windows.
fn missing_library(path: &Path) -> anyhow::Error {
    let expected = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();
    let mut found: Vec<String> = path
        .parent()
        .and_then(|dir| std::fs::read_dir(dir).ok())
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.ok())
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_file()))
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    found.sort();
    if found.is_empty() {
        anyhow::anyhow!("native library {expected} is missing: the plugin has no library file")
    } else {
        anyhow::anyhow!(
            "native library {expected} is missing: the plugin has {}. \
             The plugin is for another platform, or [native] library names another file",
            found.join(", ")
        )
    }
}

fn require_exports(has_functions: bool, has_formats: bool, has_tables: bool) -> anyhow::Result<()> {
    anyhow::ensure!(
        has_functions || has_formats || has_tables,
        "plugin exports no functions, no file formats and no table types"
    );
    Ok(())
}

/// Fails when the plugin has another SDK ABI or another DataFusion FFI major than Beacon.
fn check_abi(abi: BeaconPluginAbi, ffi_major: u64) -> anyhow::Result<()> {
    anyhow::ensure!(
        abi.sdk_abi == BEACON_PLUGIN_SDK_ABI,
        "plugin SDK ABI {}, Beacon needs {BEACON_PLUGIN_SDK_ABI}: \
         build the plugin again with the SDK of this Beacon",
        abi.sdk_abi
    );
    anyhow::ensure!(
        abi.ffi_major == ffi_major,
        "plugin built for DataFusion FFI {}, Beacon has {ffi_major}: \
         build the plugin again with the SDK of this Beacon",
        abi.ffi_major
    );
    Ok(())
}

fn exports(
    library: &libloading::Library,
    host: impl FnOnce() -> FFI_Host,
) -> anyhow::Result<NativeExports> {
    // SAFETY: the SDK exports these symbols with these types.
    let (abi, functions, formats, tables) = unsafe {
        let abi = *library
            .get::<AbiFn>(ABI_SYMBOL)
            .context("the library has no beacon_plugin_abi symbol")?;
        let functions = library
            .get::<ScalarFunctionsFn>(SCALAR_FUNCTIONS_SYMBOL)
            .ok()
            .map(|symbol| *symbol);
        let formats = library
            .get::<FileFormatsFn>(FILE_FORMATS_SYMBOL)
            .ok()
            .map(|symbol| *symbol);
        let tables = library
            .get::<TableTypesFn>(TABLE_TYPES_SYMBOL)
            .ok()
            .map(|symbol| *symbol);
        (abi, functions, formats, tables)
    };
    check_abi(abi(), datafusion_ffi::version())?;
    require_exports(functions.is_some(), formats.is_some(), tables.is_some())?;
    let functions = match functions.map(|make| make()) {
        None => Vec::new(),
        Some(FFI_Result::Ok(list)) => list.into_iter().map(import_scalar_function).collect(),
        Some(FFI_Result::Err(message)) => anyhow::bail!("plugin init failed: {message}"),
    };
    let formats = match formats.map(|make| make()) {
        None => Vec::new(),
        Some(FFI_Result::Ok(list)) => list.into_iter().collect(),
        Some(FFI_Result::Err(message)) => anyhow::bail!("plugin file formats failed: {message}"),
    };
    let table_types = match tables.map(|make| make(host())) {
        None => Vec::new(),
        Some(FFI_Result::Ok(list)) => list.into_iter().collect(),
        Some(FFI_Result::Err(message)) => anyhow::bail!("plugin table types failed: {message}"),
    };
    Ok(NativeExports {
        functions,
        formats,
        table_types,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_host() -> FFI_Host {
        unreachable!("no library opens in these tests")
    }

    #[test]
    fn an_abi_mismatch_tells_how_to_fix_it() {
        let abi = BeaconPluginAbi {
            sdk_abi: BEACON_PLUGIN_SDK_ABI + 1,
            ffi_major: 55,
        };
        let err = check_abi(abi, 55).unwrap_err().to_string();
        let want = format!(
            "plugin SDK ABI {}, Beacon needs {BEACON_PLUGIN_SDK_ABI}: \
             build the plugin again with the SDK of this Beacon",
            BEACON_PLUGIN_SDK_ABI + 1
        );
        assert_eq!(err, want);
    }

    #[test]
    fn a_datafusion_mismatch_tells_how_to_fix_it() {
        let abi = BeaconPluginAbi {
            sdk_abi: BEACON_PLUGIN_SDK_ABI,
            ffi_major: 54,
        };
        let err = check_abi(abi, 55).unwrap_err().to_string();
        assert_eq!(
            err,
            "plugin built for DataFusion FFI 54, Beacon has 55: \
             build the plugin again with the SDK of this Beacon"
        );
    }

    #[test]
    fn the_same_abi_is_accepted() {
        let abi = BeaconPluginAbi {
            sdk_abi: BEACON_PLUGIN_SDK_ABI,
            ffi_major: 55,
        };
        assert!(check_abi(abi, 55).is_ok());
    }

    #[test]
    fn exports_need_at_least_one_kind() {
        let err = require_exports(false, false, false)
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "plugin exports no functions, no file formats and no table types"
        );
        assert!(require_exports(true, false, false).is_ok());
        assert!(require_exports(false, true, false).is_ok());
        assert!(require_exports(false, false, true).is_ok());
    }

    #[test]
    fn a_file_that_is_not_a_library_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(library_file_name("fake"));
        std::fs::write(&path, b"not a library").unwrap();
        let err = load_native(&path, no_host).unwrap_err().to_string();
        assert!(err.contains("cannot open native library"), "{err}");
    }

    #[test]
    fn a_library_for_another_platform_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let other = if cfg!(windows) { "libx.so" } else { "x.dll" };
        std::fs::write(dir.path().join(other), b"x").unwrap();
        let err = load_native(&dir.path().join(library_file_name("x")), no_host)
            .unwrap_err()
            .to_string();
        assert!(err.contains(&library_file_name("x")), "{err}");
        assert!(err.contains(other), "{err}");
        assert!(err.contains("another platform"), "{err}");
    }

    #[test]
    fn a_missing_library_in_an_empty_folder_is_named() {
        let dir = tempfile::tempdir().unwrap();
        let err = load_native(&dir.path().join(library_file_name("x")), no_host)
            .unwrap_err()
            .to_string();
        assert!(err.contains("no library file"), "{err}");
    }

    #[test]
    fn library_file_name_uses_the_platform_names() {
        let expected = format!(
            "{}x{}",
            std::env::consts::DLL_PREFIX,
            std::env::consts::DLL_SUFFIX
        );
        assert_eq!(library_file_name("x"), expected);
    }
}
