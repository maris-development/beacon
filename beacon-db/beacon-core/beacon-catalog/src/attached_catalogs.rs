//! The catalogs of the session: attach, detach, list, and find the operations of one.
//!
//! An attached catalog is each catalog of the session except the default one.

use std::sync::Arc;

use anyhow::Context;
use beacon_datafusion_ext::catalog::{BeaconCatalog, CatalogOperations};
use datafusion::catalog::{CatalogProvider, CatalogProviderList, MemoryCatalogProviderList};
use datafusion::common::TableReference;
use datafusion::prelude::SessionContext;

use crate::name_rule::check_new_name;
use crate::unavailable_catalog::UnavailableCatalog;

/// Runs each change of the attached catalogs and of their rows one by one.
#[derive(Default)]
pub struct AttachLock(tokio::sync::Mutex<()>);

impl AttachLock {
    /// Waits for the lock.
    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.0.lock().await
    }
}

/// The lock of `session`.
///
/// # Errors
///
/// Returns an error when the session has no [`AttachLock`] extension.
pub fn attach_lock(session: &SessionContext) -> anyhow::Result<Arc<AttachLock>> {
    session
        .state()
        .config()
        .get_extension::<AttachLock>()
        .context("the attach lock is not registered on the session")
}

/// Check that a catalog can be attached under `name`.
///
/// # Errors
///
/// Returns an error when the name is the default catalog in any case, holds a character that the
/// name rule refuses, or is in use.
pub fn check_catalog_name(session: &SessionContext, name: &str) -> anyhow::Result<()> {
    check_new_name("Catalog", name)?;
    anyhow::ensure!(
        !name.eq_ignore_ascii_case(&default_catalog(session)),
        "the name '{name}' is reserved for the default catalog"
    );
    anyhow::ensure!(session.catalog(name).is_none(), name_in_use(name));
    Ok(())
}

/// Attach `catalog` under `name`, so its tables are readable as `name.schema.table`.
///
/// # Errors
///
/// Returns an error when [`check_catalog_name`] refuses the name. It never replaces a catalog.
pub fn attach_catalog(
    session: &SessionContext,
    name: &str,
    catalog: Arc<dyn CatalogProvider>,
) -> anyhow::Result<()> {
    check_catalog_name(session, name)?;
    let list = session.state().catalog_list().clone();
    // Another attach can take the name after the check, so the insert keeps the first catalog.
    let entry = catalogs(&list)?
        .catalogs
        .entry(name.to_string())
        .or_insert(catalog.clone());
    anyhow::ensure!(Arc::ptr_eq(entry.value(), &catalog), name_in_use(name));
    Ok(())
}

/// Put `new` in the place of the catalog `name`. Returns whether it did.
///
/// With `old`, it replaces only the catalog at that address. It never adds a name, so a detached
/// catalog stays detached.
///
/// # Errors
///
/// Returns an error for the default catalog.
pub fn replace_catalog(
    session: &SessionContext,
    name: &str,
    old: Option<*const ()>,
    new: Arc<dyn CatalogProvider>,
) -> anyhow::Result<bool> {
    anyhow::ensure!(
        name != default_catalog(session),
        "the default catalog '{name}' cannot be replaced"
    );
    let list = session.state().catalog_list().clone();
    let Some(mut entry) = catalogs(&list)?.catalogs.get_mut(name) else {
        return Ok(false);
    };
    if let Some(old) = old {
        if !std::ptr::addr_eq(Arc::as_ptr(entry.value()), old) {
            return Ok(false);
        }
    }
    *entry.value_mut() = new;
    Ok(true)
}

/// Detach the catalog `name`. Returns whether a catalog was attached under that name.
///
/// A query that is planned already keeps its tables and runs to its end.
///
/// # Errors
///
/// Returns an error for the default catalog.
pub fn detach_catalog(session: &SessionContext, name: &str) -> anyhow::Result<bool> {
    anyhow::ensure!(
        name != default_catalog(session),
        "the default catalog '{name}' cannot be detached"
    );
    let list = session.state().catalog_list().clone();
    // TODO: DataFusion 56 has `CatalogProviderList::deregister_catalog`, which needs no downcast.
    Ok(catalogs(&list)?.catalogs.remove(name).is_some())
}

/// The catalog `name`. A stored catalog without a connection connects first.
///
/// # Errors
///
/// Returns an error when no catalog has that name, or when it does not connect.
pub async fn connected_catalog(
    session: &SessionContext,
    name: &str,
) -> anyhow::Result<Arc<dyn CatalogProvider>> {
    let catalog = session
        .catalog(name)
        .with_context(|| format!("no catalog named '{name}'"))?;
    match catalog.downcast_ref::<UnavailableCatalog>() {
        Some(unavailable) => unavailable.connect().await,
        None => Ok(catalog),
    }
}

/// Connects the attached catalog of `table`, so a check of its name gets the real answer.
///
/// An unknown catalog is no error here.
///
/// # Errors
///
/// Returns an error when the catalog does not connect.
pub async fn connect_catalog_of(
    session: &SessionContext,
    table: &TableReference,
) -> anyhow::Result<()> {
    let Some(name) = table.catalog() else {
        return Ok(());
    };
    if session.catalog(name).is_some() {
        connected_catalog(session, name).await?;
    }
    Ok(())
}

/// The operations of the catalog that holds `table`. A name without a catalog is in the default one.
///
/// # Errors
///
/// Returns an error when no catalog has that name, when it does not connect, or when it has no
/// operations.
pub async fn catalog_operations(
    session: &SessionContext,
    table: &TableReference,
) -> anyhow::Result<Arc<dyn CatalogOperations>> {
    let default = default_catalog(session);
    let name = table.catalog().unwrap_or(&default);
    let catalog = connected_catalog(session, name).await?;
    match catalog.downcast_ref::<BeaconCatalog>() {
        Some(catalog) => Ok(catalog.operations().clone()),
        None => anyhow::bail!("the catalog '{name}' does not support this statement"),
    }
}

/// The names of the attached catalogs, sorted.
pub fn attached_catalogs(session: &SessionContext) -> Vec<String> {
    let default = default_catalog(session);
    let mut names = Vec::new();
    for name in session.catalog_names() {
        if name != default {
            names.push(name);
        }
    }
    names.sort();
    names
}

/// The name of the default catalog.
pub fn default_catalog(session: &SessionContext) -> String {
    session
        .copied_config()
        .options()
        .catalog
        .default_catalog
        .clone()
}

fn name_in_use(name: &str) -> String {
    format!("a catalog named '{name}' is attached already; run DETACH \"{name}\" first")
}

// `CatalogProviderList` has no function that removes a catalog, so this needs the concrete type.
fn catalogs(list: &Arc<dyn CatalogProviderList>) -> anyhow::Result<&MemoryCatalogProviderList> {
    list.downcast_ref::<MemoryCatalogProviderList>()
        .context("the catalog list of this session cannot change")
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Barrier};

    use datafusion::catalog::{CatalogProvider, MemoryCatalogProvider};
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::*;

    fn session() -> SessionContext {
        let config = SessionConfig::new().with_default_catalog_and_schema("beacon", "public");
        SessionContext::new_with_config(config)
    }

    fn lake() -> Arc<dyn CatalogProvider> {
        Arc::new(MemoryCatalogProvider::new())
    }

    fn error<T: std::fmt::Debug>(result: anyhow::Result<T>) -> String {
        result.expect_err("an error").to_string()
    }

    #[test]
    fn the_name_of_the_default_catalog_is_reserved() {
        let ctx = session();
        for name in ["beacon", "Beacon", "BEACON"] {
            let error = error(attach_catalog(&ctx, name, lake()));
            assert!(
                error.contains("reserved for the default catalog"),
                "{error}"
            );
        }
        assert_eq!(ctx.catalog_names(), ["beacon"]);
    }

    #[test]
    fn a_name_follows_the_name_rule() {
        let ctx = session();
        for name in ["", "a.b", "my lake", "a/b"] {
            let error = error(attach_catalog(&ctx, name, lake()));
            assert!(error.contains("Catalog name"), "{error}");
        }
    }

    #[test]
    fn a_name_in_use_is_refused() {
        let ctx = session();
        let first = lake();
        attach_catalog(&ctx, "lake", first.clone()).unwrap();
        let error = error(attach_catalog(&ctx, "lake", lake()));
        assert!(error.contains("run DETACH \"lake\" first"), "{error}");
        assert_eq!(attached_catalogs(&ctx), ["lake"]);
        assert!(Arc::ptr_eq(&ctx.catalog("lake").unwrap(), &first));
    }

    #[test]
    fn detach_removes_the_name_and_frees_it() {
        let ctx = session();
        attach_catalog(&ctx, "lake", lake()).unwrap();
        assert!(detach_catalog(&ctx, "lake").unwrap());
        assert!(ctx.catalog("lake").is_none());
        assert_eq!(ctx.catalog_names(), ["beacon"]);
        assert!(!detach_catalog(&ctx, "lake").unwrap());
        attach_catalog(&ctx, "lake", lake()).unwrap();
    }

    #[test]
    fn the_default_catalog_cannot_be_detached() {
        let ctx = session();
        let error = error(detach_catalog(&ctx, "beacon"));
        assert!(error.contains("cannot be detached"), "{error}");
        assert!(ctx.catalog("beacon").is_some());
    }

    #[test]
    fn a_replace_changes_only_the_expected_catalog() {
        let ctx = session();
        let first = lake();
        attach_catalog(&ctx, "lake", first.clone()).unwrap();
        let old = Arc::as_ptr(&first).cast::<()>();
        let second = lake();
        assert!(replace_catalog(&ctx, "lake", Some(old), second.clone()).unwrap());
        assert!(!replace_catalog(&ctx, "lake", Some(old), lake()).unwrap());
        assert!(Arc::ptr_eq(&ctx.catalog("lake").unwrap(), &second));

        detach_catalog(&ctx, "lake").unwrap();
        assert!(!replace_catalog(&ctx, "lake", None, lake()).unwrap());
        assert!(ctx.catalog("lake").is_none());
        let error = error(replace_catalog(&ctx, "beacon", None, lake()));
        assert!(error.contains("cannot be replaced"), "{error}");
    }

    #[test]
    fn the_attached_names_are_sorted() {
        let ctx = session();
        assert!(attached_catalogs(&ctx).is_empty());
        for name in ["lake", "archive", "north"] {
            attach_catalog(&ctx, name, lake()).unwrap();
        }
        assert_eq!(attached_catalogs(&ctx), ["archive", "lake", "north"]);
    }

    #[test]
    fn one_of_many_attaches_at_the_same_time_wins() {
        let ctx = session();
        let start = Arc::new(Barrier::new(8));
        let mut threads = Vec::new();
        for _ in 0..8 {
            let ctx = ctx.clone();
            let start = start.clone();
            threads.push(std::thread::spawn(move || {
                start.wait();
                attach_catalog(&ctx, "lake", lake()).is_ok()
            }));
        }
        let mut successes = 0;
        for thread in threads {
            if thread.join().unwrap() {
                successes += 1;
            }
        }
        assert_eq!(successes, 1);
    }
}
