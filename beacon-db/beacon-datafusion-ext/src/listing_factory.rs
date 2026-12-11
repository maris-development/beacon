use std::{path::PathBuf, sync::Arc};

use datafusion::{
    catalog::Session, datasource::listing::ListingTableUrl, error::DataFusionError,
    execution::object_store::ObjectStoreUrl,
};
use futures::stream::{BoxStream, StreamExt, TryStreamExt};
use object_store::ObjectMeta;
use url::Url;

use crate::listing_url_resolver::scheme_of;
use crate::object_store_registry::store_key_url;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RootStore {
    FileSystem(PathBuf), // File System full path, e.g. /path/to/root
    HttpsStore(String), // Object Store full path, e.g. https://s3.amazonaws.com/bucket-name/path/to/root
}

/// A configured default store: the DataFusion object-store URL a bare (schemeless)
/// path resolves against, paired with the physical [`RootStore`] the same store
/// maps to for readers (Icechunk) that open by path/URL instead of going through
/// the object store.
///
/// The two are always defined together — that is the whole point of this type:
/// `ListingFactory` holds an `Option<DefaultStore>`, so "a default store URL
/// without a root store" (or vice versa) is unrepresentable.
#[derive(Debug, Clone)]
pub struct DefaultStore {
    pub url: ObjectStoreUrl,
    pub root: RootStore,
}

impl DefaultStore {
    pub fn new(url: ObjectStoreUrl, root: RootStore) -> Self {
        Self { url, root }
    }
}

pub fn try_listing_factory_from_session(session: &dyn Session) -> Option<Arc<ListingFactory>> {
    session.config().get_extension::<ListingFactory>().clone()
}

/// Resolves user-supplied dataset paths against the configured store.
///
/// A factory is in one of two modes, enforced by construction:
/// - **Configured** (`Some(DefaultStore)`): every path is *relative to the store*
///   — an object-store prefix or a local filesystem directory. The in-path scheme
///   (if any) is irrelevant; the path is always joined onto the root.
/// - **Dynamic** (`None`): paths are resolved on the fly — a schemeless path is a
///   local filesystem path (relative paths are made absolute against the cwd), and
///   a schemed path (`s3://…`, `https://…`) is used with its scheme as given.
#[derive(Debug, Clone)]
pub struct ListingFactory {
    default_store: Option<DefaultStore>,
}

impl ListingFactory {
    pub fn new(default_store: Option<DefaultStore>) -> Self {
        Self { default_store }
    }

    /// A configured factory: bare paths resolve against `url` / `root`.
    pub fn configured(url: ObjectStoreUrl, root: RootStore) -> Self {
        Self {
            default_store: Some(DefaultStore::new(url, root)),
        }
    }

    /// A dynamic factory: paths are resolved by their own scheme, defaulting to
    /// the local filesystem when no scheme is present.
    pub fn dynamic() -> Self {
        Self {
            default_store: None,
        }
    }

    /// The configured default store URL, or `None` in dynamic mode.
    pub fn default_store_url(&self) -> Option<&ObjectStoreUrl> {
        self.default_store.as_ref().map(|d| &d.url)
    }

    pub fn parse_listing_table_url(
        &self,
        session: &dyn Session,
        glob_path: &str,
    ) -> datafusion::error::Result<ListingTableUrl> {
        crate::listing_url_resolver::parse_listing_table_url(
            self.default_store_url().cloned(),
            glob_path,
            session.runtime_env().object_store_registry.as_ref(),
        )
    }
    /// Resolve the path argument of a `read_*` function.
    ///
    /// [`check_read_location`](crate::read_access::check_read_location) runs before any store lookup.
    pub fn parse_read_url(
        &self,
        session: &dyn Session,
        path: &str,
    ) -> datafusion::error::Result<ListingTableUrl> {
        crate::read_access::check_read_location(self.default_store_url(), path)?;
        self.parse_listing_table_url(session, path)
    }

    /// Resolve the glob argument of a `read_*` function into its listing.
    ///
    /// [`check_read_location`](crate::read_access::check_read_location) runs before any store lookup.
    pub fn read_listing(
        &self,
        session: &dyn Session,
        pattern: &str,
    ) -> datafusion::error::Result<ObjectListing> {
        crate::read_access::check_read_location(self.default_store_url(), pattern)?;
        self.listing(session, pattern)
    }

    pub fn native_read_root(&self, url: &ListingTableUrl) -> datafusion::error::Result<RootStore> {
        if let Some(default) = &self.default_store {
            return Ok(default.root.clone());
        }
        match url.scheme() {
            // Local files: object paths are absolute w.r.t. the filesystem root.
            "file" => Ok(RootStore::FileSystem(PathBuf::from("/"))),
            // Range-reads over HTTP: the base is the store's `scheme://authority`.
            "http" | "https" => Ok(RootStore::HttpsStore(
                url.object_store().as_str().trim_end_matches('/').to_string(),
            )),
            other => Err(datafusion::error::DataFusionError::Execution(format!(
                "cannot read this format over `{other}://`: only local files and \
                 http/https are read natively by path. Configure a datasets store to \
                 read remote data; object stores like s3/gs/az are not natively readable."
            ))),
        }
    }

    pub fn parse_listing_table_url_with_store(
        &self,
        session: &dyn Session,
        store_url: &ObjectStoreUrl,
        glob_path: &str,
    ) -> datafusion::error::Result<ListingTableUrl> {
        crate::listing_url_resolver::parse_listing_table_url(
            Some(store_url.clone()),
            glob_path,
            session.runtime_env().object_store_registry.as_ref(),
        )
    }

    pub fn parse_to_store(&self, _session: &dyn Session, path: &str) -> Option<ObjectStoreUrl> {
        match &self.default_store {
            // Configured: everything lives in the default store.
            Some(default) => Some(default.url.clone()),
            // Dynamic: derive the store from the path's own scheme, or the local
            // filesystem store when the path carries no scheme.
            None => match scheme_of(path) {
                Some(_) => {
                    let url = Url::parse(path).ok()?;
                    ObjectStoreUrl::parse(store_key_url(&url).as_str()).ok()
                }
                None => ObjectStoreUrl::parse("file://").ok(),
            },
        }
    }

    /// The URL that a `COPY TO` target writes to.
    ///
    /// Next to a datasets store, a target with no scheme is a path in the local
    /// datasets directory, which `file://` reaches. The path follows the `LOCATION`
    /// rule of [`beacon_object_store::resolve_location`]: a relative path, `/x` and
    /// `C:\x` all resolve below the root. The working directory is never used.
    /// Other targets, and every target in dynamic mode, stay unchanged.
    pub fn copy_target(&self, target: &str) -> datafusion::error::Result<String> {
        let Some(default) = &self.default_store else {
            return Ok(target.to_string());
        };
        if scheme_of(target).is_some() {
            return Ok(target.to_string());
        }
        let location = beacon_object_store::resolve_location(Some(&default.url), target)?;
        // The URL parser reads `%`, `#` and `?` as syntax; keep them as file name characters.
        let path = location
            .path
            .replace('%', "%25")
            .replace('#', "%23")
            .replace('?', "%3F");
        Ok(format!("file:///{path}"))
    }

    pub fn rewrite_path(&self, path: &str) -> String {
        match self.default_store.as_ref().map(|d| &d.root) {
            Some(RootStore::FileSystem(root_path)) => {
                let full_path = root_path.join(path);
                full_path.to_string_lossy().to_string()
            }
            Some(RootStore::HttpsStore(root_url)) => {
                format!("{}/{}", root_url.trim_end_matches('/'), path)
            }
            None => path.to_string(),
        }
    }

    /// Resolve `glob_path` into the listing it names. The result holds no
    /// session and reads as many times as a caller wants.
    pub fn listing(
        &self,
        session: &dyn Session,
        glob_path: &str,
    ) -> datafusion::error::Result<ObjectListing> {
        let url = self.parse_listing_table_url(session, glob_path)?;
        let store_url = url.object_store();
        let store = session
            .runtime_env()
            .object_store(store_url.clone())
            .map_err(|e| {
                DataFusionError::Execution(format!(
                    "listing: failed to get object store for {store_url}: {e}"
                ))
            })?;
        Ok(ObjectListing { store, url })
    }
}

/// A resolved listing: a store, and the URL that selects objects within it.
#[derive(Debug, Clone)]
pub struct ObjectListing {
    store: Arc<dyn object_store::ObjectStore>,
    url: ListingTableUrl,
}

impl ObjectListing {
    /// A listing of the objects that `url` selects in `store`.
    pub fn new(store: Arc<dyn object_store::ObjectStore>, url: ListingTableUrl) -> Self {
        Self { store, url }
    }

    /// The store the objects live in.
    pub fn store(&self) -> &Arc<dyn object_store::ObjectStore> {
        &self.store
    }

    /// The directory this listing addresses, relative to the store root. For a
    /// glob, the literal head before the first wildcard.
    pub fn prefix(&self) -> &object_store::path::Path {
        self.url.prefix()
    }

    /// Every object the URL matches, as pages arrive. Dropping the stream
    /// stops the walk.
    pub fn stream(&self) -> BoxStream<'static, datafusion::error::Result<ObjectMeta>> {
        use object_store::ObjectStoreExt;

        let store = Arc::clone(&self.store);
        let url = self.url.clone();
        futures::stream::once(async move {
            let prefix = url.prefix().clone();
            // A URL without glob or trailing slash names one object. A store lists
            // at segment boundaries, so ask for the object and fall back to listing.
            if !url.is_collection() {
                match store.head(&prefix).await {
                    Ok(meta) => return futures::stream::iter([Ok(meta)]).boxed(),
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => {
                        return futures::stream::iter([Err(DataFusionError::Execution(
                            format!("listing `{prefix}` failed: {e}"),
                        ))])
                        .boxed();
                    }
                }
            }
            let failed_at = prefix.clone();
            store
                .list(Some(&prefix))
                .map_err(move |e| {
                    DataFusionError::Execution(format!(
                        "listing `{failed_at}` failed part-way: {e}"
                    ))
                })
                // The prefix is only the literal head of the glob; the rest applies here.
                .try_filter(move |object| {
                    futures::future::ready(url.contains(&object.location, false))
                })
                .boxed()
        })
        .flatten()
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::execution::context::SessionContext;

    use super::*;

    // ---- ObjectListing ----------------------------------------------------

    /// A session over a local directory holding `files`, and the dynamic factory
    /// that resolves paths against it.
    fn local_listing(
        files: &[(&str, &str)],
    ) -> (tempfile::TempDir, SessionContext, ListingFactory) {
        let dir = tempfile::tempdir().expect("temp dir");
        for (path, body) in files {
            let full = dir.path().join(path);
            std::fs::create_dir_all(full.parent().unwrap()).unwrap();
            std::fs::write(full, body).unwrap();
        }
        (dir, SessionContext::new(), ListingFactory::dynamic())
    }

    /// Paths the listing yields, relative to `root`, sorted.
    async fn streamed(listing: &ObjectListing, root: &std::path::Path) -> Vec<String> {
        use futures::stream::TryStreamExt;
        // `canonicalize` yields a verbatim prefix on Windows that the object path lacks.
        let anchor = format!("{}/", root.file_name().unwrap().to_string_lossy());
        let mut paths: Vec<String> = listing
            .stream()
            .map_ok(|meta| {
                let full = meta.location.as_ref().to_string();
                match full.split_once(&anchor) {
                    Some((_, rest)) => rest.to_string(),
                    None => full,
                }
            })
            .try_collect::<Vec<_>>()
            .await
            .expect("the walk succeeds");
        paths.sort();
        paths
    }

    #[tokio::test]
    async fn a_directory_streams_its_subtree() {
        let (dir, ctx, factory) =
            local_listing(&[("a.csv", "x"), ("sub/b.csv", "y"), ("sub/deep/c.csv", "z")]);
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let listing = factory
            .listing(&ctx.state(), &format!("{}/", root.display()))
            .expect("the directory resolves");

        assert_eq!(
            streamed(&listing, &root).await,
            vec!["a.csv", "sub/b.csv", "sub/deep/c.csv"]
        );
    }

    /// DataFusion matches globs with `require_literal_separator` off, so `*`
    /// crosses `/`.
    #[tokio::test]
    async fn a_glob_narrows_the_stream_across_directories() {
        let (dir, ctx, factory) =
            local_listing(&[("a.csv", "x"), ("a.txt", "y"), ("sub/b.csv", "z")]);
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let listing = factory
            .listing(&ctx.state(), &format!("{}/*.csv", root.display()))
            .expect("the glob resolves");

        assert_eq!(streamed(&listing, &root).await, vec!["a.csv", "sub/b.csv"]);
    }

    #[tokio::test]
    async fn a_single_file_yields_itself() {
        let (dir, ctx, factory) = local_listing(&[("a.csv", "x"), ("b.csv", "y")]);
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let listing = factory
            .listing(&ctx.state(), &format!("{}/a.csv", root.display()))
            .expect("the file resolves");

        assert_eq!(streamed(&listing, &root).await, vec!["a.csv"]);
    }

    #[tokio::test]
    async fn a_missing_path_streams_nothing() {
        let (dir, ctx, factory) = local_listing(&[("a.csv", "x")]);
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let listing = factory
            .listing(&ctx.state(), &format!("{}/nope.csv", root.display()))
            .expect("the path resolves");

        assert!(streamed(&listing, &root).await.is_empty());
    }

    #[tokio::test]
    async fn a_listing_reads_more_than_once() {
        let (dir, ctx, factory) = local_listing(&[("a.csv", "x"), ("b.csv", "y")]);
        let root = std::fs::canonicalize(dir.path()).unwrap();
        let listing = factory
            .listing(&ctx.state(), &format!("{}/", root.display()))
            .expect("the directory resolves");

        let first = streamed(&listing, &root).await;
        let second = streamed(&listing, &root).await;
        assert_eq!(first, second);
        assert_eq!(first.len(), 2);
    }

    /// A configured factory whose default store maps to `root`. The store URL is
    /// irrelevant to the path-resolution these tests exercise (that reads only the
    /// root), so any valid URL will do.
    fn configured(root: RootStore) -> ListingFactory {
        ListingFactory::configured(ObjectStoreUrl::parse("datasets://").unwrap(), root)
    }

    // ---- native_read_root -------------------------------------------------

    fn listing_url(s: &str) -> datafusion::datasource::listing::ListingTableUrl {
        datafusion::datasource::listing::ListingTableUrl::parse(s).unwrap()
    }

    #[test]
    fn dynamic_native_read_root_derives_from_the_resolved_scheme() {
        let factory = ListingFactory::dynamic();
        // A local resolved URL → the filesystem root (object paths are absolute).
        assert_eq!(
            factory.native_read_root(&listing_url("file:///data/a.nc")).unwrap(),
            RootStore::FileSystem(PathBuf::from("/"))
        );
        // An http/https URL → the `scheme://authority` base.
        assert_eq!(
            factory.native_read_root(&listing_url("https://host/a.nc")).unwrap(),
            RootStore::HttpsStore("https://host".to_string())
        );
        // Object stores are not natively readable.
        for url in ["s3://bucket/a.nc", "gs://bucket/a.nc"] {
            let err = factory
                .native_read_root(&listing_url(url))
                .unwrap_err()
                .to_string();
            assert!(err.contains("not natively readable"), "url={url}, err={err}");
        }
    }

    #[test]
    fn configured_native_read_root_is_the_configured_root() {
        // A configured root store (FileSystem or HttpsStore) is used regardless of
        // the resolved URL's scheme.
        let factory = configured(RootStore::FileSystem(PathBuf::from("/data/root")));
        assert_eq!(
            factory.native_read_root(&listing_url("datasets:///a.nc")).unwrap(),
            RootStore::FileSystem(PathBuf::from("/data/root"))
        );
    }

    // ---- parse_to_store --------------------------------------------------

    #[test]
    fn configured_parse_to_store_always_returns_the_default_store() {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let factory = configured(RootStore::FileSystem(PathBuf::from("/data/root")));
        let datasets = ObjectStoreUrl::parse("datasets://").unwrap();
        // The path is irrelevant when a default store is configured.
        for path in ["argo/a.nc", "s3://bucket/a.nc", "/abs/a.nc"] {
            assert_eq!(
                factory.parse_to_store(&state, path),
                Some(datasets.clone()),
                "path={path}"
            );
        }
    }

    #[test]
    fn dynamic_parse_to_store_derives_the_store_from_the_scheme() {
        let ctx = SessionContext::new();
        let state = ctx.state();
        let factory = ListingFactory::dynamic();
        // A schemed path resolves to its own scheme://authority store key.
        assert_eq!(
            factory.parse_to_store(&state, "s3://bucket/prefix/a.parquet"),
            Some(ObjectStoreUrl::parse("s3://bucket").unwrap())
        );
        // A schemeless path — relative or absolute — is a local filesystem path.
        let file_store = ObjectStoreUrl::parse("file://").unwrap();
        assert_eq!(
            factory.parse_to_store(&state, "argo/a.nc"),
            Some(file_store.clone())
        );
        assert_eq!(
            factory.parse_to_store(&state, "/abs/argo/a.nc"),
            Some(file_store)
        );
    }

    // ---- rewrite_path ----------------------------------------------------

    #[test]
    fn rewrite_path_prefixes_the_configured_root() {
        assert_eq!(
            configured(RootStore::FileSystem(PathBuf::from("/data/root"))).rewrite_path("a/b.nc"),
            PathBuf::from("/data/root").join("a/b.nc").to_string_lossy()
        );
        assert_eq!(
            configured(RootStore::HttpsStore("https://example.org/".to_string()))
                .rewrite_path("a/b.nc"),
            "https://example.org/a/b.nc"
        );
        // Dynamic: the path passes through untouched.
        assert_eq!(ListingFactory::dynamic().rewrite_path("a/b.nc"), "a/b.nc");
    }

    // ---- copy_target -----------------------------------------------------

    #[test]
    fn copy_target_without_a_scheme_resolves_below_the_datasets_root() {
        let factory = configured(RootStore::FileSystem(PathBuf::from("/data/root")));
        for (target, expected) in [
            ("ctd/x.nc", "file:///ctd/x.nc"),
            ("/ctd/x.nc", "file:///ctd/x.nc"),
            (r"\ctd\x.nc", "file:///ctd/x.nc"),
            ("C:/ctd/x.nc", "file:///ctd/x.nc"),
            (r"C:\ctd\x.nc", "file:///ctd/x.nc"),
            ("out/", "file:///out/"),
            ("a b#1?%.nc", "file:///a b%231%3F%25.nc"),
        ] {
            assert_eq!(factory.copy_target(target).unwrap(), expected, "{target}");
        }
    }

    #[test]
    fn copy_target_keeps_a_scheme_and_the_dynamic_mode() {
        let factory = configured(RootStore::FileSystem(PathBuf::from("/data/root")));
        for target in [
            "tmp:///x.nc",
            "s3://bucket/x.nc",
            "file:///x.nc",
            "datasets://x.nc",
        ] {
            assert_eq!(factory.copy_target(target).unwrap(), target);
        }
        let dynamic = ListingFactory::dynamic();
        for target in ["ctd/x.nc", "/ctd/x.nc", r"C:\ctd\x.nc"] {
            assert_eq!(dynamic.copy_target(target).unwrap(), target);
        }
    }

    /// The URL keeps each special character as part of the object path.
    #[test]
    fn copy_target_url_decodes_to_the_same_object_path() {
        let factory = configured(RootStore::FileSystem(PathBuf::from("/data/root")));
        let url = ListingTableUrl::parse(factory.copy_target("odd name#1?%.nc").unwrap()).unwrap();
        assert_eq!(url.prefix().as_ref(), "odd name#1?%.nc");
    }
}
