//! The Beacon server: the application layer over the beacon-db engine.
//!
//! A [`Server`] owns the datasets object store and the files in it, and hosts a
//! [`Runtime`] as the processing unit that queries them. The split is deliberate:
//!
//! - **beacon-core** is an embedded database. It runs a query that a validator
//!   permits; it knows no users, and it does not know where files come from or how
//!   they get there.
//! - **beacon-server** is the application. It decides where the data lives,
//!   moves files in and out of that store, and hands the same store to the runtime
//!   as its default store — so a file uploaded here is immediately queryable
//!   through the very same object store instance, with no second view of it.
//!   It also owns the users and the roles, and it gives the runtime a validator
//!   for each request.
//!
//! Everything the transports need hangs off this type: the config, the store, the
//! auth context and the runtime.

pub mod catalog;
pub mod logs;
pub mod sql;
pub mod storage;
pub mod sys;

use std::sync::Arc;

use anyhow::Context;
use arrow::datatypes::{Schema, SchemaRef};
use beacon_auth::{AuthContext, AuthIdentity, Credential};
use beacon_core::plan_validator::PlanValidator;
use beacon_core::query::{InnerQuery, Query};
use beacon_core::query_result::QueryResult;
use beacon_core::runtime::Runtime;
use beacon_core::runtime_builder::RuntimeBuilder;
use beacon_core::settings::{SqlSettings, SqlStreamCoalesceSettings};
use beacon_datafusion_ext::listing_factory::RootStore;
use beacon_object_store::cached_local::CachedLocalFileSystem;
use beacon_server_config::Config;
use datafusion::execution::object_store::ObjectStoreUrl;
use object_store::ObjectStore;
use tokio::runtime::Handle;

/// The URL scheme bare dataset paths resolve against inside the runtime.
pub const DATASETS_STORE_URL: &str = "datasets://";

/// A running server: a datasets store, the files in it, and the runtime that
/// queries them.
pub struct Server {
    config: Arc<Config>,
    /// The datasets store. The same instance is registered on the runtime, so an
    /// upload through [`Self::store`] is visible to the next query with no cache
    /// or listing to invalidate between them.
    store: Arc<dyn ObjectStore>,
    runtime: Arc<Runtime>,
    /// The users, the roles and the rules. The engine knows none of them.
    auth: Arc<AuthContext>,
    /// Measures the host. `None` when `BEACON_ENABLE_SYS_INFO` is off.
    host: Option<sys::HostMonitor>,
    logs: Arc<logs::LogBuffer>,
}

impl Server {
    /// Open the server described by `config`: build the datasets store, then
    /// start a runtime over it.
    ///
    /// `query_runtime` is the Tokio runtime queries run on. The binary gives it a
    /// runtime of its own, apart from the one that serves the API, so a long scan
    /// never holds an API worker. A test passes the runtime it runs on.
    ///
    /// A server is always persistent — the tables store is the single redb file at
    /// `config.data.db_file`. To get throwaway state, point `config` at a
    /// temporary directory; there is no separate in-memory mode.
    pub async fn open(config: Arc<Config>, query_runtime: Handle) -> anyhow::Result<Self> {
        let (store, root) = build_datasets_store(&config)?;
        let store_url =
            ObjectStoreUrl::parse(DATASETS_STORE_URL).context("invalid datasets store URL")?;

        let runtime = build_runtime(&config, store_url, root, store.clone(), query_runtime)
            .await
            .context("failed to start the beacon runtime")?;
        let auth = crate::auth::open(&config, &runtime)
            .await
            .context("failed to open the auth store")?;

        let host = config
            .runtime
            .enable_sys_info
            .then(sys::HostMonitor::new);

        Ok(Self {
            config,
            store,
            runtime: Arc::new(runtime),
            auth,
            host,
            logs: Arc::default(),
        })
    }

    /// Reads the log lines from `logs`, which the binary fills through its tracing layer.
    pub fn with_logs(mut self, logs: Arc<logs::LogBuffer>) -> Self {
        self.logs = logs;
        self
    }

    /// The newest log lines. Empty without [`Self::with_logs`].
    pub fn logs(&self) -> &Arc<logs::LogBuffer> {
        &self.logs
    }

    /// The users, the roles and the rules of the server.
    pub fn auth(&self) -> &Arc<AuthContext> {
        &self.auth
    }

    /// Resolves a credential to an identity.
    ///
    /// # Errors
    ///
    /// Returns an error when the credential is not valid.
    pub async fn authenticate(&self, credential: &Credential) -> anyhow::Result<AuthIdentity> {
        self.auth.authenticate(credential).await
    }

    /// Resolves the identity of a caller without credentials.
    ///
    /// # Errors
    ///
    /// Returns an error when anonymous access is off.
    pub async fn authenticate_anonymous(&self) -> anyhow::Result<AuthIdentity> {
        self.auth.authenticate_anonymous().await
    }

    /// Whether the reads of `identity` are checked against its roles.
    pub fn checks_reads_of(&self, identity: &AuthIdentity) -> bool {
        crate::auth::RoleValidator::checks_reads_of(self.config.auth.enforce, identity)
    }

    /// Runs `query` for `identity`: the one path of each transport to the engine.
    ///
    /// The server applies a statement that manages users or roles itself, and only for the
    /// super-user. The engine runs each other query, with the validator of `identity`.
    ///
    /// # Arguments
    ///
    /// * `query` - The JSON or SQL query, with its output format
    /// * `identity` - The caller
    ///
    /// # Errors
    ///
    /// Returns an error when the caller cannot run the statement, when the statement is not
    /// valid, or when execution fails.
    pub async fn run_query(
        &self,
        query: Query,
        identity: AuthIdentity,
    ) -> anyhow::Result<QueryResult> {
        if let InnerQuery::Sql(sql) = &query.inner {
            if let Some(statement) = crate::auth::AuthStatement::parse(sql)? {
                if !identity.is_super_user {
                    anyhow::bail!(
                        "operation not permitted: this statement requires super-user privileges"
                    );
                }
                if query.output.is_some() {
                    anyhow::bail!(
                        "an output format can only be applied to queries that return rows \
                         (e.g. SELECT); this statement produces no result set to export"
                    );
                }
                statement.apply(&self.auth).await?;
                return Ok(QueryResult::empty());
            }
        }
        self.runtime
            .run_query(query, self.validator(identity))
            .await
    }

    /// The schema of the rows that `query` gives for `identity`. It does not run the query.
    ///
    /// The schema is empty for a statement without rows, such as `UPDATE` or `CREATE USER`.
    ///
    /// # Errors
    ///
    /// Returns an error when the caller cannot run the query or when it does not plan.
    pub async fn result_schema(
        &self,
        query: Query,
        identity: AuthIdentity,
    ) -> anyhow::Result<SchemaRef> {
        if let InnerQuery::Sql(sql) = &query.inner {
            if crate::auth::AuthStatement::parse(sql)?.is_some() {
                return Ok(Arc::new(Schema::empty()));
            }
        }
        self.runtime
            .result_schema(query, self.validator(identity))
            .await
    }

    /// Host and build information for `GET /api/info`.
    pub fn system_info(&self) -> sys::SystemInfo {
        sys::SystemInfo::new(self.host.as_ref())
    }

    /// Disk space of the datasets store, for `GET /api/admin/datasets/storage`.
    ///
    /// A local store reads the disk that holds the datasets directory. An S3
    /// store has no capacity, so it lists the bucket to get the used space —
    /// which makes this call slow on a large bucket.
    pub async fn dataset_storage(&self) -> storage::DatasetStorageInfo {
        let s3 = &self.config.s3;
        match (s3.datasets_on_s3, s3.bucket.as_deref()) {
            (true, Some(bucket)) => storage::s3_storage(self.store.as_ref(), bucket).await,
            _ => storage::local_storage(&self.config.data.datasets),
        }
    }

    /// The processing unit. It runs a query that a validator permits.
    pub fn runtime(&self) -> &Arc<Runtime> {
        &self.runtime
    }

    /// The access check of `identity`: the one place where the server builds a validator.
    ///
    /// Each transport gives this validator to the engine with a query.
    pub fn validator(&self, identity: AuthIdentity) -> Arc<dyn PlanValidator> {
        Arc::new(crate::auth::RoleValidator::new(
            // `Arc::clone` shares the auth context with the validator.
            Arc::clone(&self.auth),
            identity,
            self.config.auth.enforce,
        ))
    }

    /// The application configuration.
    pub fn config(&self) -> &Arc<Config> {
        &self.config
    }

    /// The datasets store files are read from and written to.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }
}

/// Build the datasets store: the bucket named by `BEACON_S3_BUCKET` when
/// `BEACON_S3_DATASETS` is set, otherwise the local `datasets/` directory.
/// `BEACON_DATASETS_CACHE_ENABLED` puts a handle and block cache in front of
/// the local directory only.
///
/// Returns the store together with the [`RootStore`] describing the same data for
/// native readers (netCDF-c), which open by path/URL instead of going through the
/// object store. Both views must address the same bytes, so they are always
/// derived together here.
fn build_datasets_store(config: &Config) -> anyhow::Result<(Arc<dyn ObjectStore>, RootStore)> {
    let s3 = &config.s3;
    if !s3.datasets_on_s3 {
        let dir = config.data.datasets.clone();
        let store = object_store::local::LocalFileSystem::new_with_prefix(&dir)
            .with_context(|| format!("failed to open the datasets store at {}", dir.display()))?;
        let cache = &config.datasets_cache;
        let store: Arc<dyn ObjectStore> = if cache.enabled {
            tracing::info!(
                max_open_files = cache.max_open_files,
                handle_idle_secs = cache.handle_idle_secs,
                revalidate_ms = cache.revalidate_ms,
                block_size = cache.block_size,
                block_cache_bytes = cache.block_cache_bytes,
                "datasets store uses the cached local file system"
            );
            Arc::new(CachedLocalFileSystem::new(store, cache.options()))
        } else {
            Arc::new(store)
        };
        return Ok((store, RootStore::FileSystem(dir)));
    }

    // `Config::load` rejects an S3 datasets store without a bucket, so this only fires for
    // a hand-built config.
    let bucket = s3
        .bucket
        .as_deref()
        .context("BEACON_S3_DATASETS is set but no bucket is configured")?;

    // Credentials, endpoint and region come from the standard AWS environment
    // chain; only the bucket and addressing are Beacon's own settings.
    let mut builder = object_store::aws::AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .with_allow_http(s3.allow_http);
    if s3.enable_virtual_hosting {
        builder = builder.with_virtual_hosted_style_request(true);
    }
    let store = builder
        .build()
        .with_context(|| format!("failed to open the S3 datasets store for bucket '{bucket}'"))?;
    // This store bypasses the lazy `s3://` registry, so it is wrapped here.
    let store = beacon_datafusion_ext::big_page_list::BigPageList::new(store);

    let base = s3
        .native_base_url()
        .context("failed to derive the S3 datasets base URL")?;
    tracing::info!(bucket, base_url = %base, "datasets store backed by S3");

    Ok((Arc::new(store), RootStore::HttpsStore(base)))
}

/// Map the application config onto a runtime.
///
/// This is the single place `beacon_server_config::Config` meets `RuntimeBuilder`: the
/// runtime takes no config of its own, so every setting it needs is threaded
/// through here explicitly.
async fn build_runtime(
    config: &Config,
    store_url: ObjectStoreUrl,
    root: RootStore,
    store: Arc<dyn ObjectStore>,
    query_runtime: Handle,
) -> anyhow::Result<Runtime> {
    // `file://` reads this directory, also next to an S3 datasets store.
    let local_files = &config.data.datasets;
    std::fs::create_dir_all(local_files).with_context(|| {
        format!(
            "failed to create the local datasets directory {}",
            local_files.display()
        )
    })?;
    let mut builder = RuntimeBuilder::new()
        .with_runtime_handle(query_runtime)
        // The store the server owns; the root is what native readers (netCDF-c)
        // translate object paths against.
        .with_default_store(store_url, root)
        .with_default_object_store(store)
        .with_local_files_root(local_files.clone())
        .with_tmp_dir_path(config.data.tmp.clone())
        .with_batch_size(config.runtime.batch_size)
        // `BEACON_VM_MEMORY_SIZE` is megabytes (default 8192 = 8 GiB); the
        // builder takes bytes. Passing it through unconverted yields an 8 KB
        // query pool, which fails the first ORDER BY that needs to sort.
        .with_vm_memory_limit(config.runtime.vm_memory_size.saturating_mul(1024 * 1024))
        .with_crawler(config.crawler.clone())
        .with_file_stats(config.file_stats.clone())
        .with_netcdf_config(config.netcdf.clone())
        .with_hdf5_config(config.hdf5.clone())
        .with_zarr_config(config.zarr.clone())
        .with_sql_settings(SqlSettings {
            default_table: config.sql.default_table.clone(),
            enable_pushdown_projection: config.sql.enable_pushdown_projection,
            stream_coalesce: SqlStreamCoalesceSettings {
                enabled: config.sql.stream_coalesce.enabled,
                target_rows: config.sql.stream_coalesce.target_rows,
                flush_timeout_ms: config.sql.stream_coalesce.flush_timeout_ms,
                max_rows: config.sql.stream_coalesce.max_rows,
            },
        });

    // Plugin tables get the bucket URL; the https root is for netCDF-c only.
    if let Some(bucket) = config.s3.bucket.as_deref().filter(|_| config.s3.datasets_on_s3) {
        let url = url::Url::parse(&format!("s3://{bucket}/"))
            .with_context(|| format!("invalid S3 bucket name '{bucket}'"))?;
        builder = builder.with_datasets_base_url(url);
    }

    // The single-file tables store: catalog and managed data.
    builder = builder.with_db_path(config.data.db_file.clone());

    builder = builder
        .with_plugins_dir(config.data.plugins.clone())
        .with_startup_plugins(config.plugins.startup.clone());

    if config.sql.enable_nd_pipeline {
        builder = builder.with_nd_pipeline();
    }
    // The rule for every schema merge in this process.
    builder = builder.with_type_widening(config.runtime.type_widening.clone());
    if let Some(key) = config.secrets.master_key() {
        builder = builder.with_secrets_encryption(*key);
    }

    builder.build().await
}

/// The username unauthenticated requests resolve to when anonymous access is on.
pub const ANONYMOUS_USERNAME: &str = "anonymous";

#[cfg(test)]
mod tests {
    use super::build_datasets_store;

    /// The datasets store type for a local data root with the cache on or off.
    fn store_name(enabled: bool) -> String {
        let root = tempfile::tempdir().expect("create temp data dir");
        let mut config = beacon_server_config::Config::load().expect("load config");
        config.data.datasets = root.path().join("datasets");
        config.s3.datasets_on_s3 = false;
        config.datasets_cache.enabled = enabled;
        std::fs::create_dir_all(&config.data.datasets).expect("create datasets dir");
        let (store, _root) = build_datasets_store(&config).expect("build datasets store");
        store.to_string()
    }

    #[test]
    fn datasets_store_is_cached_when_enabled() {
        let name = store_name(true);
        assert!(name.starts_with("CachedLocalFileSystem"), "got: {name}");
    }

    #[test]
    fn datasets_store_is_stock_when_disabled() {
        let name = store_name(false);
        assert!(name.starts_with("LocalFileSystem"), "got: {name}");
    }
}
