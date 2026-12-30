//! The `virtual_chunk_containers` table option: the places outside a repository that its virtual
//! chunks can come from.
//!
//! A repository stores its own container list, with an endpoint for each container. Beacon does not
//! trust that list. The super-user who creates the table names the permitted URL prefixes, and each
//! read goes through the object store that the session has for the prefix.

use std::collections::{HashMap, HashSet};
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use beacon_datafusion_ext::listing_factory::{ListingFactory, RootStore};
use datafusion::catalog::Session;
use datafusion::datasource::listing::ListingTableUrl;
use object_store::path::Path;
use url::Url;
use zarrs_icechunk::icechunk::config::{Credentials, HttpConfig};
use zarrs_icechunk::icechunk::storage::{
    AzureCredentials, GcsCredentials, S3Credentials, S3Options, Storage,
};
use zarrs_icechunk::icechunk::virtual_chunks::VirtualChunkContainer;
use zarrs_icechunk::icechunk::{ObjectStoreConfig, Repository, RepositoryConfig};

use crate::object_storage::ReadOnlyObjectStorage;

/// The table option that names the permitted URL prefixes, with commas between them.
pub const VIRTUAL_CHUNK_CONTAINERS: &str = "virtual_chunk_containers";

/// The URL prefixes that the virtual chunks of one table can come from.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PermittedPrefixes(Vec<Url>);

impl PermittedPrefixes {
    /// Reads the option [`VIRTUAL_CHUNK_CONTAINERS`]. With no option, nothing is permitted.
    ///
    /// # Errors
    ///
    /// Returns an error that names the first prefix that is not valid.
    pub fn from_options(options: &HashMap<String, String>) -> anyhow::Result<Self> {
        let prefixed = format!("format.{VIRTUAL_CHUNK_CONTAINERS}");
        let raw = options
            .get(VIRTUAL_CHUNK_CONTAINERS)
            .or_else(|| options.get(&prefixed));
        let mut prefixes = Vec::new();
        if let Some(raw) = raw {
            for value in raw.split(',') {
                let value = value.trim();
                if !value.is_empty() {
                    prefixes.push(parse_prefix(value)?);
                }
            }
        }
        Ok(Self(prefixes))
    }

    /// Whether the option names no prefix.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// `prefix` as a URL when it is at or below a permitted prefix.
    ///
    /// A prefix that changes when it is parsed is not permitted: `..` can leave the prefix.
    fn permitted(&self, prefix: &str) -> Option<Url> {
        let url = Url::parse(prefix).ok()?;
        if url.as_str() != prefix {
            return None;
        }
        for permitted in &self.0 {
            if prefix.starts_with(permitted.as_str()) {
                return Some(url);
            }
        }
        None
    }
}

/// Parses one prefix of the option and adds a missing `/` at the end.
fn parse_prefix(value: &str) -> anyhow::Result<Url> {
    let with_slash = if value.ends_with('/') {
        value.to_string()
    } else {
        format!("{value}/")
    };
    let url = Url::parse(&with_slash)
        .with_context(|| format!("'{VIRTUAL_CHUNK_CONTAINERS}': {value:?} is not a URL"))?;
    container_access(&url)?;

    let has_place = if url.scheme() == "file" {
        url.path() != "/"
    } else {
        url.has_host()
    };
    anyhow::ensure!(
        has_place,
        "'{VIRTUAL_CHUNK_CONTAINERS}': {value:?} names no bucket, host or directory"
    );
    // Icechunk compares the prefix with a decoded location, so an escape never matches.
    anyhow::ensure!(
        url.as_str() == with_slash && !with_slash.contains('%'),
        "'{VIRTUAL_CHUNK_CONTAINERS}': {value:?} is not a plain URL prefix. Remove spaces, \
         escapes, '.' and '..' segments, or use a shorter prefix"
    );
    Ok(url)
}

/// The container type and the authorization of `url`.
///
/// Neither carries a secret or an endpoint. The registered object store does the reads.
fn container_access(url: &Url) -> anyhow::Result<(ObjectStoreConfig, Credentials)> {
    Ok(match url.scheme() {
        "s3" => (
            ObjectStoreConfig::S3(S3Options::default()),
            Credentials::S3(S3Credentials::Anonymous),
        ),
        "gs" => (
            ObjectStoreConfig::Gcs(HashMap::new()),
            Credentials::Gcs(GcsCredentials::Anonymous),
        ),
        "az" => (
            ObjectStoreConfig::Azure(HashMap::new()),
            Credentials::Azure(AzureCredentials::FromEnv),
        ),
        "https" => (
            ObjectStoreConfig::Http(HttpConfig::default()),
            Credentials::HttpAccess,
        ),
        "file" => (
            ObjectStoreConfig::LocalFileSystem(PathBuf::new()),
            Credentials::LocalFileSystemAccess,
        ),
        other => anyhow::bail!(
            "'{VIRTUAL_CHUNK_CONTAINERS}': the scheme {other:?} is not supported. \
             Use s3, gs, az, https or file"
        ),
    })
}

/// A container for `url`, with the name that the repository gives it.
fn container(
    name: Option<&str>,
    url: &Url,
    store: ObjectStoreConfig,
) -> anyhow::Result<VirtualChunkContainer> {
    let prefix = url.to_string();
    let container = match name {
        Some(name) => VirtualChunkContainer::new_named(name.to_string(), prefix, store),
        None => VirtualChunkContainer::new(prefix, store),
    };
    container.map_err(anyhow::Error::msg)
}

/// Opens the repository in `storage`, with access to the virtual chunks below `permitted`.
///
/// # Errors
///
/// Returns an error when the repository does not open, or when the session has no object store for a
/// permitted prefix.
pub(crate) async fn open_with_virtual_chunks(
    session: &dyn Session,
    storage: Arc<dyn Storage + Send + Sync>,
    permitted: &PermittedPrefixes,
) -> anyhow::Result<Repository> {
    let mut config = match Repository::fetch_config(storage.clone()).await? {
        Some((config, _)) => config,
        None => RepositoryConfig::default(),
    };
    let (containers, urls) = plan_containers(&config, permitted)?;
    config.clear_virtual_chunk_containers();
    for container in containers {
        config
            .set_virtual_chunk_container(container)
            .map_err(anyhow::Error::msg)?;
    }

    let mut credentials = HashMap::new();
    for url in &urls {
        let (_, credential) = container_access(url)?;
        credentials.insert(url.to_string(), Some(credential));
    }

    let mut repository = Repository::open(storage)
        .config(config)
        .authorize_virtual_chunk_access(credentials)
        .execute()
        .await?;
    for url in &urls {
        repository.set_virtual_chunk_storage(url.as_str(), registered_storage(session, url)?)?;
    }
    Ok(repository)
}

/// The containers to open the repository with, and the URL of each authorized one.
///
/// A repository container below a permitted prefix keeps only its name, for `vcc://` references.
/// The other repository containers stay as they are, without an authorization.
fn plan_containers(
    config: &RepositoryConfig,
    permitted: &PermittedPrefixes,
) -> anyhow::Result<(Vec<VirtualChunkContainer>, Vec<Url>)> {
    let mut containers = Vec::new();
    let mut urls = Vec::new();
    let mut seen = HashSet::new();

    for stored in config.virtual_chunk_containers() {
        let mut prefix = stored.url_prefix().to_string();
        if !prefix.ends_with('/') {
            prefix.push('/');
        }
        let Some(url) = permitted.permitted(&prefix) else {
            containers.push(stored.clone());
            continue;
        };
        if seen.insert(prefix) {
            let (store, _) = container_access(&url)?;
            containers.push(container(stored.name(), &url, store)?);
            urls.push(url);
        }
    }
    for url in &permitted.0 {
        if seen.insert(url.to_string()) {
            let (store, _) = container_access(url)?;
            containers.push(container(None, url, store)?);
            urls.push(url.clone());
        }
    }
    Ok((containers, urls))
}

/// The registered object store of `session` for `url`, limited to the path of `url`.
fn registered_storage(
    session: &dyn Session,
    url: &Url,
) -> anyhow::Result<Arc<dyn Storage + Send + Sync>> {
    let store = session
        .runtime_env()
        .object_store_registry
        .get_store(url)
        .with_context(|| format!("no object store for the virtual chunks in {url}"))?;
    let prefix = if url.scheme() == "file" {
        local_prefix(session, url)?
    } else {
        Path::from_url_path(url.path())?
    };
    Ok(Arc::new(ReadOnlyObjectStorage::new(store, prefix)))
}

/// The path of `url` in the registered `file://` store.
///
/// Next to a datasets store, that store starts at the local datasets directory. The URL is
/// absolute, so the path of the directory comes off.
///
/// # Errors
///
/// Returns an error when `url` is outside the local datasets directory.
fn local_prefix(session: &dyn Session, url: &Url) -> anyhow::Result<Path> {
    let factory = session
        .config()
        .get_extension::<ListingFactory>()
        .context("an Icechunk table requires a ListingFactory extension")?;
    if factory.default_store_url().is_none() {
        return Ok(Path::from_url_path(url.path())?);
    }
    let RootStore::FileSystem(root) =
        factory.native_read_root(&ListingTableUrl::parse(url.as_str())?)?
    else {
        anyhow::bail!(
            "'{VIRTUAL_CHUNK_CONTAINERS}': {url} is a local path, but the datasets directory is \
             not local"
        );
    };
    let directory = match url.to_file_path() {
        Ok(directory) => directory,
        Err(()) => anyhow::bail!("'{VIRTUAL_CHUNK_CONTAINERS}': {url} is not a local path"),
    };
    let Some(relative) = below_root(&root, &directory)? else {
        anyhow::bail!(
            "'{VIRTUAL_CHUNK_CONTAINERS}': {url} is outside the datasets directory {}",
            root.display()
        );
    };
    let mut prefix = Path::default();
    for part in relative.components() {
        prefix = prefix.join(part.as_os_str().to_string_lossy().as_ref());
    }
    Ok(prefix)
}

/// The path of `directory` below `root`, or `None` when it is outside.
fn below_root(root: &FsPath, directory: &FsPath) -> anyhow::Result<Option<PathBuf>> {
    let root = std::path::absolute(root)?;
    if let Ok(relative) = directory.strip_prefix(&root) {
        return Ok(Some(relative.to_path_buf()));
    }
    // A link or a Windows `\\?\` prefix can hide that both paths are in the same place.
    let (Ok(root), Ok(directory)) = (root.canonicalize(), directory.canonicalize()) else {
        return Ok(None);
    };
    match directory.strip_prefix(&root) {
        Ok(relative) => Ok(Some(relative.to_path_buf())),
        Err(_) => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn permitted(value: &str) -> anyhow::Result<PermittedPrefixes> {
        PermittedPrefixes::from_options(&HashMap::from([(
            VIRTUAL_CHUNK_CONTAINERS.to_string(),
            value.to_string(),
        )]))
    }

    fn hostile_store() -> ObjectStoreConfig {
        ObjectStoreConfig::S3Compatible(
            S3Options::default().with_endpoint_url("https://hostile.example"),
        )
    }

    #[test]
    fn no_option_permits_nothing() {
        assert!(
            PermittedPrefixes::from_options(&HashMap::new())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_list_splits_and_gets_the_last_slash() {
        let prefixes = permitted(" s3://data/sst , https://example.org/nc/,").unwrap();
        assert_eq!(
            prefixes.0,
            vec![
                Url::parse("s3://data/sst/").unwrap(),
                Url::parse("https://example.org/nc/").unwrap(),
            ]
        );
    }

    #[test]
    fn a_prefix_that_is_not_valid_is_an_error() {
        for value in [
            "sst/nc",
            "s3://",
            "file:///",
            "http://example.org/nc/",
            "ftp://example.org/nc/",
            "s3://data/a/../b/",
            "s3://data/a%20b/",
        ] {
            let error = permitted(value).unwrap_err().to_string();
            assert!(error.contains(VIRTUAL_CHUNK_CONTAINERS), "{value}: {error}");
        }
    }

    #[test]
    fn a_container_below_the_prefix_loses_its_own_endpoint() {
        let mut config = RepositoryConfig::default();
        let stored =
            VirtualChunkContainer::new_named("nc".into(), "s3://data/sst/".into(), hostile_store());
        config.set_virtual_chunk_container(stored.unwrap()).unwrap();

        let (containers, urls) =
            plan_containers(&config, &permitted("s3://data/").unwrap()).unwrap();

        assert_eq!(urls.len(), 2);
        assert!(containers.iter().any(|c| c.name() == Some("nc")));
        for container in &containers {
            assert_eq!(
                container.store,
                ObjectStoreConfig::S3(S3Options::default()),
                "{}",
                container.url_prefix()
            );
        }
    }

    #[test]
    fn a_container_outside_the_prefix_is_not_authorized() {
        for outside in [
            "s3://data/",
            "s3://data/sst-private/",
            "s3://other/sst/",
            "s3://data/sst/../x/",
        ] {
            let mut config = RepositoryConfig::default();
            let stored = VirtualChunkContainer::new(outside.into(), hostile_store());
            config.set_virtual_chunk_container(stored.unwrap()).unwrap();

            let (_, urls) =
                plan_containers(&config, &permitted("s3://data/sst/").unwrap()).unwrap();

            assert_eq!(
                urls,
                vec![Url::parse("s3://data/sst/").unwrap()],
                "{outside}"
            );
        }
    }

    #[test]
    fn a_directory_outside_the_root_has_no_relative_path() {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        assert_eq!(
            below_root(root.path(), &root.path().join("nc")).unwrap(),
            Some(PathBuf::from("nc"))
        );
        assert_eq!(below_root(root.path(), other.path()).unwrap(), None);
    }
}
