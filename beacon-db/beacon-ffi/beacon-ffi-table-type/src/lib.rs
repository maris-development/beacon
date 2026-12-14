//! Table type plugins: a named DataFusion [`TableProviderFactory`] for
//! `CREATE EXTERNAL TABLE ... STORED AS <name>`.
//!
//! The factory crosses the boundary as a `datafusion-ffi` [`FFI_TableProviderFactory`].

mod runtime;
mod session;

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use datafusion::catalog::TableProviderFactory;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::CreateExternalTable;
use datafusion_ffi::table_provider_factory::{
    FFI_TableProviderFactory, ForeignTableProviderFactory,
};
use datafusion_ffi::util::FFI_Result;
use stabby::string::String as SString;
use stabby::vec::Vec as SVec;
use tokio::runtime::Handle;

use beacon_ffi_host::HostApi;
use beacon_ffi_host::ffi::FFI_Host;
use beacon_ffi_abi::panic_message;
use beacon_ffi_abi::{ABI_VERSION, FFI_Extension, base_extension_fn, sdk_abi_version};
use runtime::{PluginContext, RuntimeFactory};

/// A table type that a plugin exports: the `STORED AS` name and its factory.
#[derive(Debug, Clone)]
pub struct TableType {
    /// The `STORED AS` name. Use lower case `[a-z0-9_]+`.
    pub name: String,
    /// Makes the table of each `CREATE EXTERNAL TABLE`.
    pub factory: Arc<dyn TableProviderFactory>,
    /// The runtime for the table code. `None` lets the SDK start one for each export.
    pub runtime: Option<Handle>,
}

impl TableType {
    /// Makes a table type with the `STORED AS` name `name`.
    pub fn new(name: impl Into<String>, factory: Arc<dyn TableProviderFactory>) -> Self {
        Self {
            name: name.into(),
            factory,
            runtime: None,
        }
    }

    /// Runs the table code in the runtime of `handle`. The author owns and stops it.
    pub fn with_runtime(mut self, handle: Handle) -> Self {
        self.runtime = Some(handle);
        self
    }
}

/// A [`TableType`] as FFI data.
#[repr(C)]
pub struct FFI_PluginTableType {
    /// Returns [`beacon_ffi_abi::BEACON_PLUGIN_SDK_ABI`] of the exporter. It stays the first field.
    pub version: unsafe extern "C" fn() -> u64,
    /// The `STORED AS` name.
    pub name: SString,
    /// The factory. It runs inside the plugin runtime and turns panics into errors.
    pub factory: FFI_TableProviderFactory,
    /// Returns the extension `id` of this table. `functions` is null when the table does not have it.
    pub extension: unsafe extern "C" fn(table: &Self, id: u64) -> FFI_Extension,
}

/// The name of the table types symbol, with a trailing NUL.
pub const TABLE_TYPES_SYMBOL: &[u8] = b"beacon_plugin_table_types\0";

/// The type of the [`TABLE_TYPES_SYMBOL`] function.
pub type TableTypesFn = extern "C" fn(FFI_Host) -> FFI_Result<SVec<FFI_PluginTableType>>;

fn export_table_type(table_type: TableType, context: &Arc<PluginContext>) -> FFI_PluginTableType {
    let factory = Arc::new(RuntimeFactory::new(table_type.factory, Arc::clone(context)));
    FFI_PluginTableType {
        version: sdk_abi_version,
        name: SString::from(table_type.name.as_str()),
        factory: FFI_TableProviderFactory::new(
            factory,
            Some(context.handle()),
            context.task_ctx_provider(),
            None,
        ),
        extension: base_extension_fn::<FFI_PluginTableType>,
    }
}

/// Exports the table types that `make` returns. A panic becomes an error.
///
/// The table code of each type gets `host` through `Host::of`, and its object stores
/// through the session.
///
/// Each call starts its own plugin runtime, so each Beacon instance in a process has one.
/// The runtime stops when the last factory, table, plan and stream of the call drops.
/// A type with [`TableType::with_runtime`] uses that runtime instead.
pub fn export_table_types(
    make: fn() -> Vec<TableType>,
    host: FFI_Host,
) -> FFI_Result<SVec<FFI_PluginTableType>> {
    let exported = catch_unwind(AssertUnwindSafe(|| {
        let host = Arc::<dyn HostApi>::try_from(host)?;
        // The SDK starts a runtime only when a type has none.
        let mut shared: Option<Arc<PluginContext>> = None;
        let mut out = SVec::new();
        for mut table_type in make() {
            let context = match table_type.runtime.take() {
                Some(handle) => PluginContext::with_handle(handle, Arc::clone(&host)),
                None => {
                    Arc::clone(shared.get_or_insert_with(|| PluginContext::new(Arc::clone(&host))))
                }
            };
            out.push(export_table_type(table_type, &context));
        }
        Ok::<_, DataFusionError>(out)
    }));
    match exported {
        Ok(Ok(types)) => FFI_Result::Ok(types),
        Ok(Err(error)) => FFI_Result::Err(SString::from(error.to_string().as_str())),
        Err(payload) => FFI_Result::Err(SString::from(
            format!(
                "plugin table types panicked: {}",
                panic_message(payload.as_ref())
            )
            .as_str(),
        )),
    }
}

/// Imports a table type: its name and its factory.
pub fn import_table_type(
    ffi: FFI_PluginTableType,
) -> Result<(String, Arc<dyn TableProviderFactory>)> {
    // SAFETY: `version` has the same place in every table version.
    let version = unsafe { (ffi.version)() };
    if version != ABI_VERSION {
        return Err(DataFusionError::Plan(format!(
            "table type FFI version {version} is not supported (want {ABI_VERSION})"
        )));
    }
    let name = ffi.name.as_str().to_string();
    Ok((name, Arc::new(ForeignTableProviderFactory(ffi.factory))))
}

/// Reads option `key` of `cmd`, or `format.<key>`: DataFusion prefixes a key without a `.`.
pub fn table_option<'a>(cmd: &'a CreateExternalTable, key: &str) -> Option<&'a str> {
    cmd.options
        .get(key)
        .or_else(|| cmd.options.get(&format!("format.{key}")))
        .map(String::as_str)
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(all(test, target_pointer_width = "64"))]
mod layout_tests;
