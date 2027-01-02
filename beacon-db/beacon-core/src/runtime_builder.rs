use std::{
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
};

use crate::crawler::{new_crawler_manager_handle, CrawlerConfig, CrawlerManager};
use crate::plugins::{PluginRegistry, PluginStatus};
use crate::schema_persistence::{init_tables, PersistentSchemaProvider};
use beacon_arrow_atlas::{AtlasFormatFactory, AtlasOptions};
use beacon_arrow_csv::datafusion::CsvFormatFactory;
use beacon_arrow_geoparquet::datafusion::{GeoParquetFileCache, GeoParquetFormatFactory};
use beacon_arrow_hdf5::Hdf5Config;
use beacon_arrow_ipc::datafusion::ArrowFormatFactory;
use beacon_arrow_netcdf::datafusion::{options::NetcdfOptions, NetCDFFormatFactory, NetcdfConfig};
use beacon_arrow_parquet::datafusion::ParquetFormatFactory;
use beacon_arrow_tiff::datafusion::TiffFormatFactory;
use beacon_arrow_zarr::datafusion::ZarrFormatFactory;
use beacon_arrow_zarr::ZarrConfig;
use beacon_catalog::catalog_type::{CatalogType, CatalogTypes};
use beacon_catalog::operations::BeaconCatalog;
use beacon_catalog::stored_catalog::ConnectLimits;
use beacon_datafusion_ext::{
    consts::{DEFAULT_DB_STORE_URL_OBJECT_URL, TMP_STORE_URL_OBJECT_URL},
    format_ext::{new_file_format_registry_handle, FileFormatFactoryExt, FileFormatRegistry},
    listing_factory::{DefaultStore, ListingFactory, RootStore},
    object_store_registry::LazyObjectStoreRegistry,
    secrets::SecretStore,
    session_cell::{new_session_cell, SessionCell},
};
use beacon_local_catalog::local_catalog::LocalCatalog;
use beacon_type_widening::{
    ArrowTypeWidening, ArrowTypeWideningStrategy, DefaultArrowTypeWidening, TypeConflict,
};
use beacon_functions::register_functions;
use beacon_nd_execution::{NdFilterPushdown, NdProjectionPushdown};
use beacon_redb_store::RedbStore;
use datafusion::{
    catalog::CatalogProvider,
    execution::{
        cache::cache_manager::CacheManagerConfig,
        disk_manager::DiskManagerBuilder,
        memory_pool::FairSpillPool,
        object_store::ObjectStoreUrl,
        runtime_env::{RuntimeEnv, RuntimeEnvBuilder},
        SessionStateBuilder,
    },
    optimizer::{optimize_projections::OptimizeProjections, OptimizerRule},
    prelude::{SessionConfig, SessionContext},
};
use object_store::ObjectStore;
use tempfile::env::temp_dir;
use tokio::runtime::Handle;
use url::Url;

use crate::{
    query_executor::QueryExecutor,
    runtime::Runtime,
    settings::{SqlSettings, SqlStreamCoalesceSettings},
    statement_plan::BeaconQueryPlanner,
    stream_coalescer::CoalesceSqlStream,
    system_schema::{SystemSchemaProvider, SYSTEM_SCHEMA_NAME},
};

#[derive(Default)]
pub struct RuntimeBuilder {
    pub runtime_handle: Option<Handle>,

    pub db_path: Option<PathBuf>,
    pub tmp_dir_path: Option<PathBuf>,
    /// The plugins directory, the only store of the plugins. `None` loads no plugins.
    pub plugins_dir: Option<PathBuf>,
    /// `(name, source)` pairs to install at startup when the name has no registry entry.
    pub startup_plugins: Vec<(String, String)>,
    /// The default datasets store: the URL bare dataset paths resolve against,
    /// paired with the physical [`RootStore`] it maps to (a local directory or an
    /// https base) that native readers open files under. `None` => dynamic mode:
    /// paths resolve by their own scheme, or against the cwd when schemeless. The
    /// backing object store is derived from the [`RootStore`] and registered under
    /// the URL. This is the single datasets-store configuration point — the
    /// [`ListingFactory`] is built directly from it.
    pub default_store: Option<DefaultStore>,
    /// A pre-built object store to register under [`Self::default_store`]'s URL,
    /// instead of deriving one from its [`RootStore`]. Set when the embedder owns
    /// the store itself (e.g. an application that also reads and writes files
    /// through it) and needs the runtime to query the very same instance.
    pub default_store_instance: Option<Arc<dyn ObjectStore>>,
    /// The location of the datasets store that plugin tables get. `None` derives it
    /// from the root of [`Self::default_store`].
    pub datasets_base_url: Option<Url>,
    /// The directory `file://` reads when a datasets store exists. `None` takes the
    /// root of a local [`Self::default_store`]; with no local root, `file://` fails.
    pub local_files_root: Option<PathBuf>,
    /// Object stores to register under their URLs, ahead of the lazy registry.
    object_stores: Vec<(Url, Arc<dyn ObjectStore>)>,

    pub vm_memory_limit: Option<usize>,
    pub vm_cpu_limit: Option<usize>,

    pub batch_size: Option<usize>,
    pub nd_pipeline: bool,

    /// How client queries are compiled and how their results are streamed back.
    /// Defaults to [`SqlSettings::default`].
    pub sql: SqlSettings,

    pub crawler: CrawlerConfig,
    pub file_stats: beacon_common::FileStatsConfig,

    pub netcdf: NetcdfConfig,
    pub hdf5: Hdf5Config,
    pub zarr: ZarrConfig,

    pub secrets_encryption_key: Option<[u8; 32]>,

    /// Whether the runtime refuses all writes (a read-only open).
    pub read_only: bool,

    pub type_widening: Option<Arc<dyn ArrowTypeWideningStrategy>>,

    connect_limits: ConnectLimits,

    catalog_types: Vec<Arc<dyn CatalogType>>,
}

impl RuntimeBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn new_with_path(db_path: PathBuf) -> Self {
        Self::new().with_db_path(db_path)
    }

    pub fn with_runtime_handle(mut self, handle: Handle) -> Self {
        self.runtime_handle = Some(handle);
        self
    }

    /// Persists the tables store (catalog + managed data) to a single redb file at
    /// `db_path`. Without this the tables store is in-memory and nothing persists.
    pub fn with_db_path(mut self, db_path: PathBuf) -> Self {
        self.db_path = Some(db_path);
        self
    }

    /// Configure the default datasets store: bare dataset paths resolve against
    /// `url`, and `root` is the physical location the store maps to — a local
    /// directory ([`RootStore::FileSystem`]) or an https base ([`RootStore::HttpsStore`]).
    ///
    /// The backing object store is derived from `root` and registered under `url`
    /// (a local root becomes a `LocalFileSystem`, an https base an HTTP store), and
    /// the native readers (netCDF) open files under `root` directly. Without
    /// this call the runtime is in dynamic mode: paths resolve by their own scheme,
    /// or against the cwd when schemeless.
    pub fn with_default_store(mut self, url: ObjectStoreUrl, root: RootStore) -> Self {
        self.default_store = Some(DefaultStore::new(url, root));
        self
    }

    /// Sets the location of the datasets store that plugin tables get, such as
    /// `s3://bucket/`. Without it, the root of [`Self::with_default_store`] gives the URL.
    pub fn with_datasets_base_url(mut self, url: Url) -> Self {
        self.datasets_base_url = Some(url);
        self
    }

    /// Register `store` under the default store's URL instead of building one from
    /// the configured [`RootStore`]. Use with [`Self::with_default_store`], which
    /// still supplies the URL and the root that native readers resolve paths
    /// against.
    pub fn with_default_object_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.default_store_instance = Some(store);
        self
    }

    /// Sets the directory that `file://` reads when a datasets store exists. The
    /// directory must exist. Without it, `file://` reads the root of a local
    /// datasets store, and fails next to any other datasets store.
    pub fn with_local_files_root(mut self, root: PathBuf) -> Self {
        self.local_files_root = Some(root);
        self
    }

    /// Registers `store` under `url` (its scheme and authority), ahead of the lazy registry.
    ///
    /// An eager store wins over the store that the lazy registry builds for the same URL.
    pub fn with_object_store(mut self, url: Url, store: Arc<dyn ObjectStore>) -> Self {
        self.object_stores.push((url, store));
        self
    }

    pub fn with_vm_memory_limit(mut self, limit: usize) -> Self {
        self.vm_memory_limit = Some(limit);
        self
    }

    pub fn with_vm_cpu_limit(mut self, limit: usize) -> Self {
        self.vm_cpu_limit = Some(limit);
        self
    }

    pub fn with_batch_size(mut self, size: usize) -> Self {
        self.batch_size = Some(size);
        self
    }

    pub fn with_nd_pipeline(mut self) -> Self {
        self.nd_pipeline = true;
        self
    }

    /// Replaces the SQL settings wholesale. Without this, the defaults apply.
    pub fn with_sql_settings(mut self, settings: SqlSettings) -> Self {
        self.sql = settings;
        self
    }

    /// Replaces just the result-stream coalescing settings; set `enabled: false`
    /// to stream batches through untouched.
    pub fn with_sql_stream_coalesce(mut self, settings: SqlStreamCoalesceSettings) -> Self {
        self.sql.stream_coalesce = settings;
        self
    }

    /// Configures the crawler subsystem. `CrawlerConfig::enable = false` builds a
    /// runtime with no crawler at all (crawler DDL then errors).
    /// Configures the file statistics of external tables.
    /// `FileStatsConfig::enable = false` builds a runtime without file statistics.
    pub fn with_file_stats(mut self, file_stats: beacon_common::FileStatsConfig) -> Self {
        self.file_stats = file_stats;
        self
    }

    pub fn with_crawler(mut self, crawler: CrawlerConfig) -> Self {
        self.crawler = crawler;
        self
    }

    pub fn with_netcdf_statistics(mut self) -> Self {
        self.netcdf.enable_statistics = true;
        self
    }

    /// Replaces the whole NetCDF reader configuration.
    pub fn with_netcdf_config(mut self, netcdf: NetcdfConfig) -> Self {
        self.netcdf = netcdf;
        self
    }

    /// Replaces the whole HDF5 reader configuration.
    ///
    /// HDF5 has its own reader flag, separate from netCDF's. A NetCDF-4 file is
    /// HDF5, so one runtime can read `.nc` through netcdf-c and `.h5` through
    /// the Rust reader, or the other way round.
    pub fn with_hdf5_config(mut self, hdf5: Hdf5Config) -> Self {
        self.hdf5 = hdf5;
        self
    }

    /// Replaces the whole Zarr reader configuration.
    pub fn with_zarr_config(mut self, zarr: ZarrConfig) -> Self {
        self.zarr = zarr;
        self
    }

    pub fn with_secrets_encryption(mut self, key: [u8; 32]) -> Self {
        self.secrets_encryption_key = Some(key);
        self
    }

    /// Adds a type of catalog that `ATTACH` can open, beside a remote Beacon.
    pub fn with_catalog_type(mut self, catalog_type: Arc<dyn CatalogType>) -> Self {
        self.catalog_types.push(catalog_type);
        self
    }

    /// Set the time limits for the connection of the stored catalogs. Only the tests need this.
    #[doc(hidden)]
    pub fn with_connect_limits(mut self, limits: ConnectLimits) -> Self {
        self.connect_limits = limits;
        self
    }

    /// Set the rule for every schema merge in this runtime.
    ///
    /// Each format merges the files behind one URL. `FastObjectTable` merges the
    /// URLs behind one table. Both use this rule.
    ///
    /// The default is
    /// [`DefaultArrowTypeWidening`](beacon_type_widening::DefaultArrowTypeWidening).
    /// It unions the fields that agree and refuses the rest.
    /// [`NumpyArrowTypeWidening`](beacon_type_widening::NumpyArrowTypeWidening)
    /// promotes as `numpy.result_type` does.
    pub fn with_type_widening(mut self, strategy: Arc<dyn ArrowTypeWideningStrategy>) -> Self {
        self.type_widening = Some(strategy);
        self
    }

    /// Set what a schema merge does with a column that no type holds.
    ///
    /// The default is [`TypeConflict::Fail`], which refuses such a table. Take
    /// [`TypeConflict::KeepFirst`] to read the type of the first file instead,
    /// and null for every value that type cannot hold.
    ///
    /// This replaces the rule of [`with_type_widening`](Self::with_type_widening),
    /// so call one or the other.
    pub fn with_type_conflict(self, on_conflict: TypeConflict) -> Self {
        self.with_type_widening(Arc::new(DefaultArrowTypeWidening { on_conflict }))
    }

    pub fn with_tmp_dir_path(mut self, path: PathBuf) -> Self {
        self.tmp_dir_path = Some(path);
        self
    }

    /// Enables function plugins, with `path` as their plugins directory.
    /// Use one runtime per plugins directory.
    pub fn with_plugins_dir(mut self, path: PathBuf) -> Self {
        self.plugins_dir = Some(path);
        self
    }

    /// Sets the plugins to install at startup, as `(name, source)` pairs.
    pub fn with_startup_plugins(mut self, plugins: Vec<(String, String)>) -> Self {
        self.startup_plugins = plugins;
        self
    }

    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub async fn build(self) -> anyhow::Result<Runtime> {
        let runtime_handle = match &self.runtime_handle {
            Some(handle) => handle.clone(),
            None => Handle::try_current().map_err(|_| {
                anyhow::anyhow!("No current tokio runtime handle; please provide one")
            })?,
        };

        // The planner's late-filled weak handle to the session. It is filled once the session
        // exists.
        let session_cell = new_session_cell();
        let plugins = Arc::new(PluginRegistry::default());
        let session_ctx = init_session_ctx(
            &self,
            session_cell.clone(),
            plugins.clone(),
            &runtime_handle,
        )
        .await
        .map_err(|e| anyhow::anyhow!("Failed to initialize session context: {:?}", e))?;

        // Formats and functions FIRST — before any persisted table is rebuilt.
        //
        // Startup recovery reconstructs each table from its stored definition, and an
        // external table's definition names its format (`STORED AS ZARR`), which is
        // resolved through `SessionState::get_file_format_factory`. Register these
        // after recovery and only DataFusion's built-ins (CSV/Parquet/Arrow/JSON) are
        // present, so every table in a *beacon* format — Atlas, Zarr, GeoTIFF,
        // GeoParquet, NetCDF, HDF5 — fails to rebuild with "Could not find FileFormat"
        // and is skipped, i.e. silently vanishes from the catalog on restart.
        // Table functions come along for the same reason: a persisted view's SQL can
        // call `read_zarr(...)`, which must resolve while the view is being rebuilt.
        //
        // Neither depends on the catalog: both read only the session config
        // (`ListingFactory`, the `FileFormatRegistry` handle) set up with the session.
        let file_formats = register_file_formats(&self, &session_ctx)?;
        // Register UDFs and table functions on the session context. The docs it
        // returns are dropped: DataFusion catalogs the scalar/aggregate functions
        // itself in `information_schema.routines` (what `SHOW FUNCTIONS` reads),
        // and nothing consumes a beacon-side catalog of the table functions — the
        // embedded Python client, the last consumer, carries its own list of them.
        register_functions(
            session_ctx.clone(),
            runtime_handle.clone(),
            file_formats.clone(),
        );

        // Install the persistent schema provider and load the tables already in the
        // tables store into the catalog. This must run before `ensure_table` below:
        // on a restart the internal `__beacon_*` tables already exist in the store, and
        // only a hydrated catalog lets their `CREATE TABLE IF NOT EXISTS` see them —
        // otherwise the managed-table create path re-creates them and Lance rejects
        // the duplicate dataset.
        register_schema_provider(
            &runtime_handle,
            &session_ctx,
            session_cell.clone(),
            self.plugins_dir.as_deref(),
            &self.startup_plugins,
        )
        .await?;

        // Query metrics land in an internal managed table, so they survive a restart
        // and are queryable like anything else. Created here — after the schema
        // provider is installed, so the managed engine can build it — and exposed as
        // `beacon.system.query_metrics`.
        let query_metrics = Arc::new(crate::query_metrics_store::QueryMetricsStore::new(
            session_cell.clone(),
            self.read_only,
        ));
        query_metrics.ensure_tables().await?;

        // The comments, crawlers and catalogs tables always exist. `read_only` refuses only the statements of a caller,
        // so a read-only database gets the tables too.
        crate::statement_plan::comments::ensure_comments_table(&session_ctx).await?;
        beacon_planner::crawler_table::ensure_crawlers_table(&session_ctx).await?;
        beacon_planner::attach::ensure_catalogs_table(&session_ctx).await?;

        // The migrations need the loaded tables and the internal tables above. No user query runs
        // yet, and the crawlers load later.
        let migrations = beacon_planner::migrations::all();
        if let Err(error) =
            beacon_planner::migrations::run_pending(&session_ctx, &migrations).await
        {
            tracing::error!("Beacon starts without all migrations, and the next start tries again: {error:#}");
        }

        // `beacon.system` — the runtime state and the query metrics as SQL tables.
        let queries = Arc::new(crate::query_registry::QueryRegistry::default());
        let system_schema = register_system_schema(
            &session_ctx,
            session_cell.clone(),
            plugins.clone(),
            queries.clone(),
        )?;

        // This also loads views, which can read `beacon.system`. The crawlers can start queries, so they
        // come last.
        beacon_planner::attach::attach_stored_catalogs(
            &session_ctx,
            &session_cell,
            &runtime_handle,
            self.connect_limits,
        )
        .await;

        init_crawler_manager(&self, &session_ctx, session_cell.clone(), file_formats).await?;

        // `build_session_config` created the engine, so the tables loaded above
        // registered with it already.
        let file_stats = session_ctx
            .state()
            .config()
            .get_extension::<beacon_file_statistics::FileStatistics>()
            .map(|engine| engine.as_ref().clone());

        // Event-driven external-table refresh was removed; external tables become
        // current on an explicit `REFRESH` only.

        let tmp_dir = self.tmp_dir_path.unwrap_or_else(temp_dir);
        // Best-effort cleanup of query-output files a previous process crashed
        // before their `TempObject` could delete them. The happy path is RAII.
        crate::query::temp_object::sweep_stale_outputs(&tmp_dir);

        Ok(Runtime {
            executor: QueryExecutor::new(runtime_handle),
            session_ctx,
            query_metrics,
            queries,
            system_schema,
            read_only: self.read_only,
            file_stats,
            plugins,
            plugins_dir: self.plugins_dir,

            tmp_dir,
        })
    }
}

/// Builds the crawler manager, loads persisted crawlers and starts their triggers,
/// then publishes it through the session-extension handle so `CREATE/RUN/DROP
/// CRAWLER` can reach it. Returns `None` when the crawler subsystem is disabled.
async fn init_crawler_manager(
    builder: &RuntimeBuilder,
    session_ctx: &Arc<SessionContext>,
    session_cell: SessionCell,
    file_formats: Vec<Arc<dyn FileFormatFactoryExt>>,
) -> anyhow::Result<()> {
    if !builder.crawler.enable {
        return Ok(());
    }

    let crawler_manager = CrawlerManager::new(
        session_cell.clone(),
        file_formats,
        Arc::new(beacon_planner::crawler_table::CrawlerTable::new(session_cell)),
        builder.crawler.clone(),
    );
    crawler_manager.init().await?;

    // The session owns the manager from here on; the manager holds only a weak
    // handle back, so there is no cycle and dropping the runtime still releases
    // the session context and the tables-store lock. The extension is keyed on the
    // inner type: `CrawlerManagerHandle` is itself an Arc.
    if let Some(handle) = session_ctx
        .state()
        .config()
        .get_extension::<OnceLock<Arc<CrawlerManager>>>()
    {
        let _ = handle.set(crawler_manager);
    } else {
        anyhow::bail!(
            "crawler manager handle is not registered on the session; \
             the crawler subsystem would be unreachable"
        );
    }

    Ok(())
}

/// Builds the session state, including the runtime environment, and returns a new session context. The
/// session cell is filled with a weak reference to the session context so that the query planner
/// can reach it once it exists.
///
/// Functions and File Formats ARE NOT REGISTERED HERE. This is done in `register_functions` after the session context is built.
async fn init_session_ctx(
    builder: &RuntimeBuilder,
    session_cell: SessionCell,
    plugins: Arc<PluginRegistry>,
    runtime_handle: &Handle,
) -> anyhow::Result<Arc<SessionContext>> {
    // An in-memory database keeps its tables, and the statistics of its
    // external tables, in memory.
    let db_store: Arc<dyn ObjectStore> = match &builder.db_path {
        Some(db_path) => Arc::new(RedbStore::open(db_path)?),
        None => Arc::new(object_store::memory::InMemory::new()),
    };

    // Persistent secrets live in the database file's own store; an in-memory database has nowhere
    // durable to keep them, so persistence is unavailable there.
    let secrets_store = Arc::new(
        SecretStore::new_with_master_key(builder.secrets_encryption_key)
            .with_persistence_store(builder.db_path.is_some().then(|| db_store.clone())),
    );

    let config = build_session_config(
        builder,
        secrets_store.clone(),
        db_store.clone(),
        session_cell.clone(),
        runtime_handle,
    )?
    // Statement planning reads function owners from here.
    .with_extension(plugins.clone());
    let runtime_env = runtime_env_builder(builder, secrets_store.clone())?;

    let session_state = build_session_state(
        builder,
        config,
        runtime_env,
        session_cell.clone(),
        Arc::new(crate::plugins::NativePluginFunctions(
            plugins.native_function_names(),
        )),
    )?;

    let session_ctx = Arc::new(SessionContext::new_with_state(session_state));

    // The query planner holds this cell (a Weak, to avoid a cycle through the
    // session state it is registered on) and upgrades it when executing a
    // statement plan. Fill it as soon as the context exists.
    let _ = session_cell.set(Arc::downgrade(&session_ctx));

    // Register db the object store for storing tables and managed datasets. This is the store the `db://` scheme resolves against.
    session_ctx.register_object_store(DEFAULT_DB_STORE_URL_OBJECT_URL.as_ref(), db_store.clone());
    // Register the configured default store (the store bare dataset paths resolve
    // against), building it from the root the ListingFactory will also use. Without
    // one, the lazy object-store registry resolves schemes dynamically instead.
    if let Some(default) = &builder.default_store {
        let store: Arc<dyn ObjectStore> = match &builder.default_store_instance {
            // The embedder owns the store; register that instance so its writes are
            // immediately visible to queries.
            Some(store) => store.clone(),
            None => match &default.root {
                RootStore::FileSystem(path) => {
                    Arc::new(object_store::local::LocalFileSystem::new_with_prefix(path)?)
                }
                RootStore::HttpsStore(base) => Arc::new(
                    object_store::http::HttpBuilder::new()
                        .with_url(base.clone())
                        .build()?,
                ),
            },
        };
        session_ctx.register_object_store(default.url.as_ref(), store);
    }
    // Register the tmp store for storing temporary query outputs. This is the store the `tmp://` scheme resolves against.
    let tmp_store = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(
        builder.tmp_dir_path.clone().unwrap_or_else(temp_dir),
    )?);
    session_ctx.register_object_store(TMP_STORE_URL_OBJECT_URL.as_ref(), tmp_store);
    for (url, store) in &builder.object_stores {
        session_ctx.register_object_store(url, store.clone());
    }

    Ok(session_ctx)
}

async fn register_schema_provider(
    runtime_handle: &Handle,
    session_ctx: &Arc<SessionContext>,
    session_cell: SessionCell,
    plugins_dir: Option<&Path>,
    startup_plugins: &[(String, String)],
) -> anyhow::Result<()> {
    // The provider blocks on this handle from inside DataFusion's sync API. It
    // must be the query runtime, not the runtime `build` happens to run on.
    let schema_provider = Arc::new(PersistentSchemaProvider::new(
        runtime_handle.clone(),
        session_ctx.clone(),
        DEFAULT_DB_STORE_URL_OBJECT_URL.clone(),
    ));

    let catalog = BeaconCatalog::new(Arc::new(LocalCatalog::new(session_cell)));
    catalog.register_schema("public", schema_provider.clone())?;
    session_ctx.register_catalog("beacon", Arc::new(catalog));

    // A table load builds the store of its location, so the secrets load first.
    load_persisted_secrets_into_store(session_ctx).await;

    // User functions can call plugin functions, so the plugins load first.
    let registry = session_ctx
        .state()
        .config()
        .get_extension::<PluginRegistry>();
    if let (Some(plugins_dir), Some(registry)) = (plugins_dir, registry) {
        crate::plugins::loader::load_installed(session_ctx, &registry, plugins_dir).await;
        install_startup_plugins(session_ctx, &registry, plugins_dir, startup_plugins).await;
    }

    // Views can call SQL functions, so the functions load first.
    crate::statement_plan::functions::load_persisted_functions(session_ctx).await;

    init_tables(
        &session_ctx,
        &schema_provider,
        &DEFAULT_DB_STORE_URL_OBJECT_URL,
    )
    .await?;

    Ok(())
}

/// Installs each configured plugin that has no registry entry. A failure is logged.
async fn install_startup_plugins(
    session_ctx: &Arc<SessionContext>,
    registry: &PluginRegistry,
    plugins_dir: &Path,
    plugins: &[(String, String)],
) {
    use crate::plugins::loader::{install_with_kind, InstallError};

    for (name, source) in plugins {
        // A failed plugin stays failed until UNINSTALL, so it is not retried on each start.
        let known = registry
            .snapshot()
            .into_iter()
            .find(|entry| entry.name == *name && entry.status != PluginStatus::Uninstalled);
        if let Some(entry) = known {
            if let Some(record) = entry.record.filter(|record| record.source != *source) {
                tracing::warn!(
                    "Plugin '{name}' stays at its stored source '{}', not '{source}': run UNINSTALL {name} to change it",
                    record.source
                );
            }
            continue;
        }
        match install_with_kind(session_ctx, registry, plugins_dir, name, source).await {
            Ok(()) => {}
            // The next start tries the download again.
            Err(InstallError::Fetch(error)) => {
                tracing::error!("Failed to install plugin '{name}' from '{source}': {error:#}");
            }
            // The same archive fails again, so the plugin shows as failed until UNINSTALL.
            Err(InstallError::Check(error)) => {
                let reason = format!("{error:#}");
                tracing::error!("Failed to install plugin '{name}' from '{source}': {reason}");
                registry.add_failed(name.clone(), None, None, reason);
            }
        }
    }
}

/// Load any secrets persisted (encrypted) in the database file into the in-memory secret store.
///
/// Requires both a master key and a persistence store (a file-backed database); with either
/// absent there is nothing to load. A decrypt failure for one secret is logged and skipped by
/// [`crate::secret_persistence::load_persisted_secrets`], so it never blocks opening the database.
async fn load_persisted_secrets_into_store(session_ctx: &Arc<SessionContext>) {
    let Some(secret_store) = session_ctx.state().config().get_extension::<SecretStore>() else {
        return;
    };
    // Copy the key and clone the store handle so the extension is not borrowed across `add`.
    let Some((key, store)) = secret_store
        .master_key()
        .copied()
        .zip(secret_store.persistence_store().cloned())
    else {
        return;
    };
    match crate::secret_persistence::load_persisted_secrets(&store, &key).await {
        Ok(secrets) => {
            for secret in secrets {
                secret_store.add(secret);
            }
        }
        Err(error) => tracing::error!("failed to load persisted secrets: {error:#}"),
    }
}

/// Registers the read-only `beacon.system` schema (comments, plugins, query metrics)
/// so runtime introspection is reachable through SQL. Takes the session cell
/// rather than the session: `query_metrics` resolves to its managed table on
/// each access, and a strong handle here would leak the session.
///
/// Returns the provider, so the runtime can add the tables of the host application.
fn register_system_schema(
    session_ctx: &Arc<SessionContext>,
    session_cell: SessionCell,
    plugins: Arc<PluginRegistry>,
    queries: Arc<crate::query_registry::QueryRegistry>,
) -> anyhow::Result<Arc<SystemSchemaProvider>> {
    let provider = Arc::new(SystemSchemaProvider::new(session_cell, plugins, queries));

    session_ctx
        .catalog("beacon")
        .ok_or_else(|| anyhow::anyhow!("Failed to get catalog 'beacon'"))?
        // `Arc::clone` shares the provider; the catalog and the runtime hold the same one.
        .register_schema(SYSTEM_SCHEMA_NAME, Arc::clone(&provider) as _)?;

    // A function, not a table, because it takes the table to report on. The
    // authorization walk finds it by its provider, because a function has no schema.
    session_ctx.register_udtf(
        crate::system_schema::TABLE_STATISTICS_FUNCTION,
        Arc::new(crate::system_schema::TableStatisticsFunc),
    );

    Ok(provider)
}

fn register_file_formats(
    builder: &RuntimeBuilder,
    session_ctx: &Arc<SessionContext>,
) -> anyhow::Result<Vec<Arc<dyn FileFormatFactoryExt>>> {
    // The format factories need the `ListingFactory`. Read it before taking the write lock.
    let listing_factory = session_ctx
        .state()
        .config()
        .get_extension::<ListingFactory>()
        .ok_or_else(|| anyhow::anyhow!("ListingFactory must be registered before file formats"))?;
    // Zarr writes through local files in the tmp store root.
    let native_output_dir = builder.tmp_dir_path.clone().unwrap_or_else(temp_dir);

    let state_ref = session_ctx.state_ref();
    let mut state = state_ref.write();

    let formats: Vec<Arc<dyn FileFormatFactoryExt>> = vec![
        Arc::new(ParquetFormatFactory),
        Arc::new(CsvFormatFactory),
        Arc::new(ArrowFormatFactory),
        Arc::new(TiffFormatFactory::new(Default::default())),
        Arc::new(
            ZarrFormatFactory::new(builder.zarr.clone()).with_output_dir(native_output_dir.clone()),
        ),
        Arc::new(AtlasFormatFactory::new(AtlasOptions::default())),
        Arc::new(GeoParquetFormatFactory::default()),
        Arc::new(NetCDFFormatFactory::new(
            listing_factory.clone(),
            NetcdfOptions::default(),
            builder.netcdf.clone(),
        )),
        // HDF5 (its own crate — a NetCDF-4 file is HDF5). It writes through the netCDF format. In
        // the `formats` vec so beacon's format registry keys it by `.h5`/`.hdf5` and dataset
        // discovery picks those files up. Registered under `hdf5` in DataFusion's native registry
        // by the loop below.
        Arc::new(beacon_arrow_hdf5::Hdf5FormatFactory::new(
            NetCDFFormatFactory::new(
                listing_factory.clone(),
                NetcdfOptions::default(),
                builder.netcdf.clone(),
            ),
            builder.hdf5.clone(),
        )),
    ];
    for format in &formats {
        state.register_file_format(format.clone(), true)?;
    }

    // DataFusion's native registry keys a factory by its single `get_ext`, and the HDF5 factory
    // above registered `hdf5`. Register it once more under `h5` so `STORED AS H5` resolves too.
    let hdf5_h5 = beacon_arrow_hdf5::Hdf5FormatFactory::new(
        NetCDFFormatFactory::new(
            listing_factory.clone(),
            NetcdfOptions::default(),
            builder.netcdf.clone(),
        ),
        builder.hdf5.clone(),
    )
    .with_ext("h5");
    state.register_file_format(Arc::new(hdf5_h5), true)?;

    // Fill the handle registered on the session config. The external-table
    // builder and the file analyzer find the Beacon format factories through it.
    let handle = state
        .config()
        .get_extension::<OnceLock<FileFormatRegistry>>()
        .ok_or_else(|| {
            anyhow::anyhow!("file format registry handle must be registered on the session config")
        })?;
    let _ = handle.set(FileFormatRegistry::new(&formats));

    Ok(formats)
}

fn build_session_state(
    builder: &RuntimeBuilder,
    session_config: SessionConfig,
    runtime_env: Arc<RuntimeEnv>,
    session_cell: SessionCell,
    plugin_functions: Arc<dyn beacon_remote_catalog::LocalFunctions>,
) -> anyhow::Result<datafusion::execution::context::SessionState> {
    // Narrow every scan to the columns the query reads before any other rule.
    // CSE copies every input column into an intermediate projection, one linear
    // schema lookup per column, which is quadratic on a scan of 100k+ columns.
    let mut optimizer_rules: Vec<Arc<dyn OptimizerRule + Send + Sync>> =
        vec![Arc::new(OptimizeProjections::new())];
    // This is DataFusion's default logical rule set with `BeaconFederationRule`
    // inserted, so replacing the defaults with it is intentional: sub-plans rooted
    // at remote tables get pushed down. The matching `FederatedPlanner` lives in
    // `BeaconQueryPlanner`'s extension planners. Native plugin calls stay local.
    optimizer_rules
        .extend(beacon_remote_catalog::federation_optimizer_rules_with(plugin_functions));

    let mut state_builder = SessionStateBuilder::new()
        .with_config(session_config)
        .with_runtime_env(runtime_env)
        .with_default_features()
        .with_optimizer_rules(optimizer_rules)
        // After type coercion and before filter pushdown: hooked calls become plain predicates.
        .with_analyzer_rule(Arc::new(crate::plugins::hooks_rule::FunctionHooksRule::new(
            session_cell.clone(),
        )))
        .with_query_planner(Arc::new(BeaconQueryPlanner::new(session_cell.clone())));

    // Appended after the default rules, so the join it rewrites is already final.
    for rule in beacon_functions::physical_optimizer_rules() {
        state_builder = state_builder.with_physical_optimizer_rule(rule);
    }

    // Opt-in nd-pipeline optimizers. Appended to (never replacing) the default
    // physical rules: they must see the planned `ProjectionExec`/`FilterExec`
    // above `NdBroadcastExec`, and dropping the defaults would remove
    // `EnforceDistribution` — without which a Final aggregate never merges its
    // partitions and `count(*)` returns one row per file group. Filter runs
    // before projection so the selection is established first.
    if builder.nd_pipeline {
        state_builder = state_builder
            .with_physical_optimizer_rule(Arc::new(NdFilterPushdown::new()))
            .with_physical_optimizer_rule(Arc::new(NdProjectionPushdown::new()));
    }

    Ok(state_builder.build())
}

/// The location of the datasets store for plugin tables: `explicit`, or the root of
/// `default` as a URL that ends with `/`. `None` without a datasets store.
pub(crate) fn datasets_base_url(default: Option<&DefaultStore>, explicit: Option<&Url>) -> Option<Url> {
    if let Some(url) = explicit {
        return Some(url.clone());
    }
    match &default?.root {
        RootStore::FileSystem(dir) => {
            // A relative root has no URL form.
            let dir = std::path::absolute(dir).ok()?;
            Url::from_directory_path(dir).ok()
        }
        RootStore::HttpsStore(base) => {
            Url::parse(&format!("{}/", base.trim_end_matches('/'))).ok()
        }
    }
}

fn build_session_config(
    builder: &RuntimeBuilder,
    secrets_store: Arc<SecretStore>,
    db_store: Arc<dyn ObjectStore>,
    session_cell: SessionCell,
    runtime_handle: &Handle,
) -> anyhow::Result<SessionConfig> {
    let mut catalog_types = CatalogTypes::new(Arc::new(beacon_remote_catalog::RemoteCatalogType));
    for catalog_type in &builder.catalog_types {
        catalog_types.add(catalog_type.clone())?;
    }
    // The managed tables and the statistics tables share one warehouse.
    let warehouse = Arc::new(beacon_lance::LanceWarehouse::new(db_store));
    // Plan-time code reaches these settings through the SessionConfig extensions,
    // where no `Runtime` handle is available.
    let mut config = SessionConfig::new()
        // Beacon's tables live in `beacon.public`; the schema is later replaced by
        // the PersistentSchemaProvider.
        .with_default_catalog_and_schema("beacon", "public")
        .with_batch_size(builder.batch_size.unwrap_or(32 * 1024))
        .with_coalesce_batches(true)
        .with_target_partitions(builder.vm_cpu_limit.unwrap_or(num_cpus::get()))
        .with_information_schema(true)
        .with_collect_statistics(true)
        .with_spill_compression(datafusion::config::SpillCompression::Lz4Frame)
        // Routes managed Lance tables through beacon's tables store. Per-runtime (no
        // process globals), so managed-table CRUD stays isolated.
        .with_extension(Arc::clone(&warehouse))
        // Late-filled by `init_crawler_manager` once the data lake and tables exist.
        .with_extension(new_crawler_manager_handle())
        .with_extension(secrets_store.clone())
        // Runs the `COMMENT ON` changes one by one.
        .with_extension(Arc::new(
            crate::statement_plan::comments::CommentWriter::default(),
        ))
        // Runs the changes of the attached catalogs one by one.
        .with_extension(Arc::new(crate::attached_catalogs::AttachLock::default()))
        // The types that `ATTACH` can open.
        .with_extension(Arc::new(catalog_types))
        // The decoded GeoParquet footers of this runtime, kept apart from other runtimes.
        .with_extension(Arc::new(GeoParquetFileCache::new()))
        // The rule for every schema merge in this process. Each format merges
        // the files behind one URL. `FastObjectTable` merges the URLs behind one
        // table. A session without `RuntimeBuilder` gets the same rule from
        // `ArrowTypeWidening::default_extension`.
        .with_extension(Arc::new(ArrowTypeWidening::new(
            builder
                .type_widening
                .clone()
                .unwrap_or_else(|| Arc::new(DefaultArrowTypeWidening::new())),
        )))
        // Resolves user-supplied dataset paths (a `LOCATION`, a `read_*` argument)
        // to object-store URLs and to native reader paths. Configured against the
        // default datasets store when one is set, otherwise dynamic (schemed paths
        // by their scheme, bare paths against the cwd).
        .with_extension(Arc::new(build_listing_factory(builder)))
        // The store a `CREATE EXTERNAL TABLE` LOCATION is resolved against.
        .with_extension(Arc::new(beacon_external_table::ExternalTableFactory))
        // Late-filled by `register_file_formats` once the factories exist. The only
        // route back to a format's `FileFormatFactoryExt` — DataFusion's own
        // registry erases the `Ext` type — which the external-table builder needs
        // to hand a natively-read format its root store.
        .with_extension(new_file_format_registry_handle())
        // The file formats of each installed plugin, for an uninstall.
        .with_extension(Arc::new(beacon_plugin_formats::InstalledFormats::default()))
        // What the table types of each plugin get: the query runtime and the datasets URLs.
        .with_extension(Arc::new(beacon_plugin_tables::PluginHostInfo {
            runtime: runtime_handle.clone(),
            datasets_url: builder.default_store.as_ref().map(|store| store.url.clone()),
            datasets_base_url: datasets_base_url(
                builder.default_store.as_ref(),
                builder.datasets_base_url.as_ref(),
            ),
        }))
        // The table types of each installed plugin, for `STORED AS` and an uninstall.
        .with_extension(Arc::new(
            beacon_plugin_tables::InstalledTableTypes::default(),
        ))
        // Recovered by the JSON query compiler (default table, projection pushdown).
        .with_extension(Arc::new(builder.sql.clone()))
        // Recovered when a statement's result stream is built, to merge the small
        // batches a plan emits into client-sized ones.
        .with_extension(Arc::new(CoalesceSqlStream::new(
            builder.sql.stream_coalesce,
        )));
    // The engine exists before `init_tables`, so the tables that load at startup
    // register at once. Their refreshes wait until the session cell is filled.
    if builder.file_stats.enable {
        let engine = beacon_file_statistics::FileStatistics::new(
            beacon_file_statistics::Config::default()
                .with_concurrency(builder.file_stats.concurrency)
                .with_max_refreshes(builder.file_stats.max_refreshes),
            runtime_handle.clone(),
            session_cell,
            warehouse,
        );
        // The scan and the table builder use the trait; `ANALYZE FILES` and
        // `table_statistics()` use the engine.
        config = config
            .with_extension(Arc::new(
                beacon_external_table::statistics_cache::ExternalTableStatistics(Arc::new(
                    engine.clone(),
                )),
            ))
            .with_extension(Arc::new(engine));
    }
    config
        .options_mut()
        .execution
        .skip_partial_aggregation_probe_ratio_threshold = 0.1; // todo: Should we make this configurable? 0.8 is the default in DataFusion.
    config.options_mut().sql_parser.enable_ident_normalization = false;
    config
        .options_mut()
        .execution
        .listing_table_ignore_subdirectory = false;
    config
        .options_mut()
        .execution
        .parquet
        .allow_single_file_parallelism = true;
    config.options_mut().optimizer.expand_views_at_output = true;
    config.options_mut().sql_parser.map_string_types_to_utf8view = false;

    Ok(config)
}

/// Build the [`ListingFactory`] that resolves dataset paths for this runtime,
/// directly from the builder's [`RuntimeBuilder::default_store`]:
///
/// - `Some(default)` → a configured factory that prepends the store URL to bare
///   paths and resolves native reads against the store's [`RootStore`].
/// - `None` → a dynamic factory: schemed paths keep their scheme, bare paths
///   resolve against the cwd, as an embedded database does. This is what a bare builder gets.
fn build_listing_factory(builder: &RuntimeBuilder) -> ListingFactory {
    ListingFactory::new(builder.default_store.clone())
}

/// Default query memory pool size: 80% of usable RAM.
///
/// Under a cgroup (any containerized deployment) `/proc/meminfo` still reports
/// the host's RAM, so the cgroup limit takes precedence where one is set.
fn default_vm_memory_limit() -> usize {
    const DEFAULT_MEMORY_LIMIT_FRACTION: f64 = 0.8;
    const FALLBACK_MEMORY_LIMIT: usize = 8 * 1024 * 1024 * 1024;

    let system = sysinfo::System::new_with_specifics(
        sysinfo::RefreshKind::nothing()
            .with_memory(sysinfo::MemoryRefreshKind::nothing().with_ram()),
    );

    let total_memory = system
        .cgroup_limits()
        .map(|limits| limits.total_memory.min(system.total_memory()))
        .unwrap_or_else(|| system.total_memory());

    if total_memory == 0 {
        tracing::warn!(
            "could not determine usable memory, defaulting query memory pool to {} bytes",
            FALLBACK_MEMORY_LIMIT
        );
        return FALLBACK_MEMORY_LIMIT;
    }

    let limit = (total_memory as f64 * DEFAULT_MEMORY_LIMIT_FRACTION) as u64;
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);

    tracing::info!(
        "query memory pool defaulting to {} bytes ({:.0}% of {} bytes usable memory)",
        limit,
        DEFAULT_MEMORY_LIMIT_FRACTION * 100.0,
        total_memory
    );

    limit
}

fn runtime_env_builder(
    builder: &RuntimeBuilder,
    secrets_store: Arc<SecretStore>,
) -> anyhow::Result<Arc<RuntimeEnv>> {
    // An injected default store is *not* registered here: it is registered by
    // `register_object_stores` under the configured datasets URL, so queries, the
    // crawler and `init_tables` all address the same object.
    let mut object_store_registry = LazyObjectStoreRegistry::new(secrets_store);
    if let Some(default) = &builder.default_store {
        // Next to a datasets store, `file://` reaches only the local datasets directory.
        let local_root = match (&builder.local_files_root, &default.root) {
            (Some(root), _) => Some(root),
            (None, RootStore::FileSystem(root)) => Some(root),
            (None, RootStore::HttpsStore(_)) => None,
        };
        let local: Option<Arc<dyn ObjectStore>> = match local_root {
            Some(root) => Some(Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(root)?,
            )),
            None => None,
        };
        object_store_registry = object_store_registry.with_local_files(local);
    }

    let runtime_env_builder = RuntimeEnvBuilder::new()
        .with_disk_manager_builder(DiskManagerBuilder::default())
        .with_temp_file_path(builder.tmp_dir_path.clone().unwrap_or_else(temp_dir))
        .with_memory_pool(Arc::new(FairSpillPool::new(
            builder
                .vm_memory_limit
                .unwrap_or_else(default_vm_memory_limit),
        )))
        .with_cache_manager(CacheManagerConfig {
            list_files_cache_limit: 0,
            ..Default::default()
        })
        .with_object_store_registry(Arc::new(object_store_registry));

    Ok(Arc::new(runtime_env_builder.build()?))
}

#[cfg(test)]
mod datasets_base_url_tests {
    use super::*;

    fn default_store(root: RootStore) -> DefaultStore {
        DefaultStore::new(ObjectStoreUrl::parse("datasets://").unwrap(), root)
    }

    #[test]
    fn base_url_of_a_local_root_is_a_file_url() {
        let dir = tempfile::tempdir().unwrap();
        let store = default_store(RootStore::FileSystem(dir.path().to_path_buf()));
        let url = datasets_base_url(Some(&store), None).unwrap();
        assert_eq!(url.scheme(), "file");
        assert!(url.as_str().ends_with('/'), "{url}");
        assert_eq!(url.to_file_path().unwrap(), dir.path());
    }

    #[test]
    fn base_url_of_an_https_root_ends_with_a_slash() {
        let store = default_store(RootStore::HttpsStore("https://h/b/p".to_string()));
        let url = datasets_base_url(Some(&store), None).unwrap();
        assert_eq!(url.as_str(), "https://h/b/p/");
        let store = default_store(RootStore::HttpsStore("https://h/b/p/".to_string()));
        let url = datasets_base_url(Some(&store), None).unwrap();
        assert_eq!(url.as_str(), "https://h/b/p/");
    }

    #[test]
    fn explicit_base_url_wins() {
        let store = default_store(RootStore::HttpsStore("https://h/b".to_string()));
        let explicit = Url::parse("s3://bucket/").unwrap();
        let url = datasets_base_url(Some(&store), Some(&explicit)).unwrap();
        assert_eq!(url.as_str(), "s3://bucket/");
    }

    #[test]
    fn no_default_store_has_no_base_url() {
        assert_eq!(datasets_base_url(None, None), None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_session_carries_the_plugin_host_info() {
        let dir = tempfile::tempdir().unwrap();
        let datasets = dir.path().join("datasets");
        std::fs::create_dir_all(&datasets).unwrap();
        let runtime = RuntimeBuilder::new()
            .with_default_store(
                ObjectStoreUrl::parse("datasets://").unwrap(),
                RootStore::FileSystem(datasets),
            )
            .with_tmp_dir_path(dir.path().join("tmp"))
            .build()
            .await
            .unwrap();
        let info = runtime
            .session_ctx
            .state()
            .config()
            .get_extension::<beacon_plugin_tables::PluginHostInfo>()
            .expect("the plugin host info");
        assert_eq!(info.datasets_url.as_ref().unwrap().as_str(), "datasets:///");
        let base = info.datasets_base_url.as_ref().unwrap();
        assert_eq!(base.to_file_path().unwrap(), dir.path().join("datasets"));
    }
}
