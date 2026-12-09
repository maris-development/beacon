use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use beacon_object_store::cached_local::CachedLocalOptions;
use bytesize::ByteSize;
use envconfig::Envconfig;

pub mod error;

pub use error::ConfigError;
use error::Result;

// Per-format and storage config types are owned by their crates; beacon-config
// composes them here and fills them from the environment.
pub use beacon_arrow_hdf5::{Hdf5Config, Hdf5Convention};
pub use beacon_arrow_netcdf::datafusion::NetcdfConfig;
pub use beacon_arrow_zarr::ZarrConfig;
pub use beacon_common::CrawlerConfig;
pub use beacon_common::FileStatsConfig;
pub use beacon_type_widening::{ArrowTypeWideningStrategy, TypeConflict};
use beacon_type_widening::{DefaultArrowTypeWidening, strategy_by_name};

#[derive(Debug, Clone)]
pub struct Config {
    pub admin: AdminConfig,
    pub auth: AuthConfig,
    pub oidc: OidcConfig,
    pub server: ServerConfig,
    pub runtime: RuntimeConfig,
    pub sql: SqlConfig,
    pub flight_sql: FlightSqlConfig,
    pub cors: CorsConfig,
    pub mcp: McpConfig,
    pub plugins: PluginConfig,
    pub netcdf: NetcdfConfig,
    pub hdf5: Hdf5Config,
    pub zarr: ZarrConfig,
    pub crawler: CrawlerConfig,
    pub file_stats: FileStatsConfig,
    pub api_docs: ApiDocsConfig,
    /// Resolved data-directory paths (root + sub-directories).
    pub data: DataDirsConfig,
    pub s3: S3Config,
    pub datasets_cache: DatasetsCacheConfig,
    pub secrets: SecretsConfig,
}

#[derive(Debug, Clone)]
pub struct AdminConfig {
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone)]
pub struct AuthConfig {
    /// Whether the built-in anonymous user (empty password) is seeded so unauthenticated requests
    /// resolve to its roles. When disabled, unauthenticated requests have no roles.
    pub anonymous_enabled: bool,
    /// Whether query-time authorization (read enforcement) is applied. When false, queries are not
    /// privilege-checked beyond the existing super-user DDL/DML gate — backwards compatible default.
    pub enforce: bool,
}

#[derive(Debug, Clone)]
pub struct OidcConfig {
    /// Whether an external OIDC/OAuth2 provider is enabled alongside local users. When enabled,
    /// `Bearer` JWT access tokens are validated against `jwks_url` and mapped to roles.
    pub enabled: bool,
    /// Expected token issuer (`iss` claim).
    pub issuer: String,
    /// URL of the issuer's JWKS document (signing keys).
    pub jwks_url: String,
    /// Expected audience (`aud` claim); empty disables audience validation.
    pub audience: String,
    /// Dotted path to the claim holding the principal's role names (e.g. `realm_access.roles`).
    pub roles_claim: String,
    /// Dotted path to the claim holding the principal's username (e.g. `preferred_username`).
    pub username_claim: String,
    /// How long (seconds) a fetched JWKS document is cached before being re-fetched.
    pub jwks_cache_ttl_secs: u64,
}

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub port: u16,
    pub host: String,
    /// Threads of the query runtime. From `BEACON_WORKER_THREADS`.
    pub worker_threads: usize,
    /// Threads of the runtime that serves HTTP and Flight SQL. From
    /// `BEACON_API_THREADS`. Its own runtime, so a long query does not block it.
    pub api_threads: usize,
    /// URL prefix for all HTTP routes, e.g. `/base-path`. Empty string means serve at `/`.
    pub base_path: String,
    /// Directory holding the built admin web UI (Vite `dist/`). Served at
    /// `{base_path}/admin` when the directory exists; skipped otherwise.
    pub web_ui_dir: String,
    /// Maximum size, in bytes, accepted for a single dataset upload. `0` disables
    /// the cap. From `BEACON_MAX_UPLOAD_BYTES`.
    pub max_upload_bytes: u64,
    /// Log level for Beacon's own crates, lowercase and already validated: one of
    /// `trace`, `debug`, `info`, `warn`, `error`, `off`. From `BEACON_LOG_LEVEL`.
    /// `RUST_LOG` overrides it when set.
    pub log_level: String,
    /// Where the server writes its logs. From `BEACON_LOG_OUTPUT`.
    pub log_output: LogOutput,
}

/// Destinations for the server logs, set by `BEACON_LOG_OUTPUT`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogOutput {
    /// Only standard output.
    Stdout,
    /// Only the rolling log file in `logs/`.
    File,
    /// Standard output and the rolling log file.
    Both,
}

impl LogOutput {
    /// Returns `true` when the logs go to standard output.
    pub fn to_stdout(self) -> bool {
        matches!(self, LogOutput::Stdout | LogOutput::Both)
    }

    /// Returns `true` when the logs go to the rolling log file.
    pub fn to_file(self) -> bool {
        matches!(self, LogOutput::File | LogOutput::Both)
    }
}

/// Values accepted by `BEACON_LOG_OUTPUT`.
const LOG_OUTPUTS: [&str; 3] = ["stdout", "file", "both"];

impl std::str::FromStr for LogOutput {
    type Err = String;

    /// Parses a `BEACON_LOG_OUTPUT` value. Case and surrounding spaces do not matter.
    fn from_str(raw: &str) -> std::result::Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "stdout" => Ok(LogOutput::Stdout),
            "file" => Ok(LogOutput::File),
            "both" => Ok(LogOutput::Both),
            _ => Err(format!(
                "`{raw}` is not a log output; expected one of {}",
                LOG_OUTPUTS.join(", ")
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RuntimeConfig {
    /// Query memory pool size, in **megabytes** (the runtime builder takes bytes).
    pub vm_memory_size: usize,
    pub enable_sys_info: bool,
    pub batch_size: usize,
    /// The rule for every schema merge, built from `BEACON_TYPE_WIDENING_STRATEGY`
    /// and `BEACON_TYPE_WIDENING_ON_CONFLICT` by [`type_widening`]. `default`
    /// widens inside one family and refuses the rest. `numpy` promotes as
    /// `numpy.result_type` does.
    pub type_widening: Arc<dyn ArrowTypeWideningStrategy>,
}

#[derive(Debug, Clone)]
pub struct SqlConfig {
    pub enable: bool,
    pub default_table: String,
    pub enable_pushdown_projection: bool,
    /// Enable the N-dimensional pipeline optimizer: the physical rule that
    /// replaces plan nodes above the nd broadcast (e.g. sinking element-wise
    /// projections into an `NdProjectionExec`) when it can. The base nd pipeline
    /// (`NdSourceExec` → `NdBroadcastExec`) always runs regardless; this only
    /// gates the node-rewriting optimizations.
    pub enable_nd_pipeline: bool,
    pub stream_coalesce: SqlStreamCoalesceConfig,
}

#[derive(Debug, Clone)]
pub struct SqlStreamCoalesceConfig {
    pub enabled: bool,
    pub target_rows: usize,
    pub flush_timeout_ms: u64,
    pub max_rows: usize,
}

#[derive(Debug, Clone)]
pub struct FlightSqlConfig {
    pub enable: bool,
    pub allow_anonymous: bool,
    pub host: String,
    pub port: u16,
    pub token_ttl_secs: u64,
    pub statement_ttl_secs: u64,
    pub prepared_statement_ttl_secs: u64,
}

#[derive(Debug, Clone)]
pub struct CorsConfig {
    pub allowed_methods: String,
    pub allowed_origins: String,
    pub allowed_headers: String,
    /// Response headers exposed to browser JS on cross-origin requests. Defaults
    /// to `x-beacon-query-id` so a cross-origin UI (e.g. the Vite dev server) can
    /// read the query id the SDK surfaces; same-origin requests can already.
    pub expose_headers: String,
    pub allowed_credentials: bool,
    pub max_age: u64,
}

#[derive(Debug, Clone, Default)]
pub struct McpConfig {
    /// Extra `Host` values that `/mcp` accepts, from the comma-separated
    /// `BEACON_MCP_ALLOWED_HOSTS`. An entry is a host (`example.org`) or a
    /// `host:port`. Loopback hosts are always accepted. `*` accepts every host.
    pub allowed_hosts: Vec<String>,
}

/// Function plugin settings.
#[derive(Debug, Clone, Default)]
pub struct PluginConfig {
    /// `(name, source)` pairs that Beacon installs at startup, from `BEACON_PLUGINS`.
    pub startup: Vec<(String, String)>,
}

/// Metadata exposed at the top level of the OpenAPI document (and the Swagger /
/// Scalar UIs). All fields are configurable so deployments can brand their own
/// API docs without recompiling.
#[derive(Debug, Clone)]
pub struct ApiDocsConfig {
    pub title: String,
    pub description: String,
    pub terms_of_service: Option<String>,
    pub contact_name: Option<String>,
    pub contact_url: Option<String>,
    pub contact_email: Option<String>,
    pub license_name: Option<String>,
    pub license_url: Option<String>,
    pub license_identifier: Option<String>,
}

/// Master key material for encrypting secrets (e.g. external-database
/// credentials) at rest. Sourced from `BEACON_SECRETS_KEY` (base64 of 32
/// bytes). When absent, features that persist credentials must fail closed
/// rather than write plaintext.
#[derive(Clone)]
pub struct SecretsConfig {
    master_key: Option<[u8; 32]>,
}

impl SecretsConfig {
    /// The decoded 32-byte master key, or `None` if `BEACON_SECRETS_KEY` is unset.
    pub fn master_key(&self) -> Option<&[u8; 32]> {
        self.master_key.as_ref()
    }
}

// Never print key material, even via `{:?}`.
impl std::fmt::Debug for SecretsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretsConfig")
            .field(
                "master_key",
                &self.master_key.map(|_| "<set>").unwrap_or("<unset>"),
            )
            .finish()
    }
}

/// Resolved data-directory paths, all derived from `BEACON_DATA_DIR` (default
/// `./data`). The directories are created when the config is loaded.
///
/// Every path the server and the runtime need lives here, so the layout is
/// decided in exactly one place and a single environment variable relocates all
/// of it. (These used to be `lazy_static`s hardcoded to `./data`, which silently
/// ignored `BEACON_DATA_DIR` for everything except `indexes` and `cache`.)
#[derive(Debug, Clone)]
pub struct DataDirsConfig {
    /// Datasets store: the files the server uploads, downloads, and queries.
    pub datasets: PathBuf,
    /// The tables store itself: catalog plus managed table data, one redb file.
    pub db_file: PathBuf,
    pub tmp: PathBuf,
    /// The installed function plugins, one folder per plugin.
    pub plugins: PathBuf,
}

/// Settings for backing the **datasets** store with an S3-compatible bucket
/// instead of the local `datasets/` directory.
///
/// Credentials, endpoint and region are *not* re-read here: the store is built
/// with `AmazonS3Builder::from_env()`, so the whole standard `AWS_*` chain
/// applies. `endpoint` and `region` are captured only to reconstruct the same
/// bucket's base URL for native readers (netCDF-c), which open by URL rather
/// than going through the object store.
#[derive(Debug, Clone)]
pub struct S3Config {
    /// Whether the datasets store is an S3 bucket. When false every other field
    /// here is inert and the datasets store is `BEACON_DATA_DIR/datasets`.
    pub datasets_on_s3: bool,
    /// Bucket holding the datasets. Required when `datasets_on_s3` is set;
    /// [`Config::load`] rejects the combination if it is missing.
    pub bucket: Option<String>,
    /// Virtual-hosted-style addressing (`{bucket}.{host}`) instead of path-style
    /// (`{endpoint}/{bucket}`).
    pub enable_virtual_hosting: bool,
    /// Allow plain `http://` endpoints. Useful for a local MinIO; leave off in
    /// production.
    pub allow_http: bool,
    /// `AWS_ENDPOINT`, when set. Absent means real AWS.
    pub endpoint: Option<String>,
    /// `AWS_REGION`, when set.
    pub region: Option<String>,
}

impl S3Config {
    /// The base URL of the datasets bucket, for readers that open by URL instead
    /// of through the object store.
    ///
    /// Mirrors the addressing `AmazonS3Builder` will use, so a native read and an
    /// object-store read of the same dataset resolve to the same bytes. Returns
    /// `None` when no bucket is configured.
    pub fn native_base_url(&self) -> Option<String> {
        let bucket = self.bucket.as_deref()?;
        let base = match self.endpoint.as_deref() {
            Some(endpoint) => {
                let endpoint = endpoint.trim_end_matches('/');
                if self.enable_virtual_hosting {
                    // Splice the bucket in as the leading host label:
                    // `https://minio:9000` -> `https://bucket.minio:9000`.
                    match endpoint.split_once("://") {
                        Some((scheme, host)) => format!("{scheme}://{bucket}.{host}"),
                        None => format!("{bucket}.{endpoint}"),
                    }
                } else {
                    format!("{endpoint}/{bucket}")
                }
            }
            // No endpoint configured: address the bucket on real AWS. Region is
            // part of the hostname there, defaulting to us-east-1 as the AWS SDKs do.
            None => {
                let region = self.region.as_deref().unwrap_or("us-east-1");
                if self.enable_virtual_hosting {
                    format!("https://{bucket}.s3.{region}.amazonaws.com")
                } else {
                    format!("https://s3.{region}.amazonaws.com/{bucket}")
                }
            }
        };
        Some(base)
    }
}

/// Settings of the cache in front of the local datasets store.
///
/// The cache keeps file handles open and can keep file blocks in memory. An S3
/// datasets store ignores these settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetsCacheConfig {
    /// Whether the local datasets store uses the cache. When false every other
    /// field here is inert.
    pub enabled: bool,
    /// The target number of open file handles. The cache can hold more for a short time.
    pub max_open_files: u64,
    /// The seconds an unused file handle stays open.
    pub handle_idle_secs: u64,
    /// The milliseconds after which a cached handle checks its file again.
    pub revalidate_ms: u64,
    /// The block size in bytes. 0 turns the block cache off.
    pub block_size: u64,
    /// The capacity of the block cache in bytes.
    pub block_cache_bytes: u64,
}

impl DatasetsCacheConfig {
    /// The store options these settings give.
    ///
    /// The coalesce gap and the stream chunk keep their default values.
    pub fn options(&self) -> CachedLocalOptions {
        CachedLocalOptions {
            max_open_files: self.max_open_files,
            handle_idle: Duration::from_secs(self.handle_idle_secs),
            revalidate_after: Duration::from_millis(self.revalidate_ms),
            block_size: self.block_size,
            block_cache_bytes: self.block_cache_bytes,
            ..CachedLocalOptions::default()
        }
    }
}

#[derive(Debug, Envconfig)]
struct RawConfig {
    #[envconfig(from = "BEACON_ADMIN_USERNAME", default = "beacon-admin")]
    admin_username: String,
    #[envconfig(from = "BEACON_ADMIN_PASSWORD", default = "beacon-password")]
    admin_password: String,
    #[envconfig(from = "BEACON_AUTH_ANONYMOUS_ENABLED", default = "true")]
    auth_anonymous_enabled: bool,
    #[envconfig(from = "BEACON_AUTH_ENFORCE", default = "false")]
    auth_enforce: bool,
    #[envconfig(from = "BEACON_OIDC_ENABLED", default = "false")]
    oidc_enabled: bool,
    #[envconfig(from = "BEACON_OIDC_ISSUER", default = "")]
    oidc_issuer: String,
    #[envconfig(from = "BEACON_OIDC_JWKS_URL", default = "")]
    oidc_jwks_url: String,
    #[envconfig(from = "BEACON_OIDC_AUDIENCE", default = "")]
    oidc_audience: String,
    #[envconfig(from = "BEACON_OIDC_ROLES_CLAIM", default = "realm_access.roles")]
    oidc_roles_claim: String,
    #[envconfig(from = "BEACON_OIDC_USERNAME_CLAIM", default = "preferred_username")]
    oidc_username_claim: String,
    #[envconfig(from = "BEACON_OIDC_JWKS_CACHE_TTL_SECS", default = "300")]
    oidc_jwks_cache_ttl_secs: u64,
    #[envconfig(from = "BEACON_PORT", default = "5001")]
    port: u16,
    #[envconfig(from = "BEACON_HOST", default = "0.0.0.0")]
    host: String,
    /// Level for Beacon's own crates. Validated in [`Config::load`], so a typo
    /// stops the process instead of silently logging at the default level.
    #[envconfig(from = "BEACON_LOG_LEVEL", default = "info")]
    log_level: String,
    /// Log destinations. Validated in [`Config::load`], like `log_level`.
    #[envconfig(from = "BEACON_LOG_OUTPUT", default = "both")]
    log_output: String,

    //VM Settings
    /// Query memory pool size, in **megabytes**.
    #[envconfig(from = "BEACON_VM_MEMORY_SIZE", default = "8192")]
    vm_memory_size: usize,
    #[envconfig(from = "BEACON_DEFAULT_TABLE", default = "default")]
    default_table: String,
    #[envconfig(from = "BEACON_ENABLE_SQL", default = "true")]
    enable_sql: bool,
    #[envconfig(from = "BEACON_FLIGHT_SQL_ENABLE", default = "true")]
    flight_sql_enable: bool,
    #[envconfig(from = "BEACON_FLIGHT_SQL_ALLOW_ANONYMOUS", default = "false")]
    flight_sql_allow_anonymous: bool,
    #[envconfig(from = "BEACON_FLIGHT_SQL_HOST", default = "0.0.0.0")]
    flight_sql_host: String,
    #[envconfig(from = "BEACON_FLIGHT_SQL_PORT", default = "32011")]
    flight_sql_port: u16,
    #[envconfig(from = "BEACON_FLIGHT_SQL_TOKEN_TTL_SECS", default = "3600")]
    flight_sql_token_ttl_secs: u64,
    #[envconfig(from = "BEACON_FLIGHT_SQL_STATEMENT_TTL_SECS", default = "300")]
    flight_sql_statement_ttl_secs: u64,
    #[envconfig(
        from = "BEACON_FLIGHT_SQL_PREPARED_STATEMENT_TTL_SECS",
        default = "900"
    )]
    flight_sql_prepared_statement_ttl_secs: u64,
    #[envconfig(from = "BEACON_SQL_STREAM_COALESCE_ENABLED", default = "true")]
    sql_stream_coalesce_enabled: bool,
    #[envconfig(from = "BEACON_SQL_STREAM_COALESCE_TARGET_ROWS", default = "65536")]
    sql_stream_coalesce_target_rows: usize,
    #[envconfig(from = "BEACON_SQL_STREAM_COALESCE_FLUSH_TIMEOUT_MS", default = "25")]
    sql_stream_coalesce_flush_timeout_ms: u64,
    #[envconfig(from = "BEACON_SQL_STREAM_COALESCE_MAX_ROWS", default = "262144")]
    sql_stream_coalesce_max_rows: usize,
    #[envconfig(from = "BEACON_WORKER_THREADS", default = "8")]
    worker_threads: usize,
    #[envconfig(from = "BEACON_API_THREADS", default = "4")]
    api_threads: usize,
    #[envconfig(from = "BEACON_BASE_PATH", default = "")]
    base_path: String,
    /// Directory containing the built admin web UI. Defaults to `web` (resolved
    /// relative to the working directory; `/beacon/web` in the Docker image).
    #[envconfig(from = "BEACON_WEB_UI_DIR", default = "web")]
    web_ui_dir: String,

    // S3-backed datasets store. Off by default: the datasets store is the local
    // `datasets/` directory unless BEACON_S3_DATASETS is set.
    #[envconfig(from = "BEACON_S3_DATASETS", default = "false")]
    s3_datasets: bool,
    // Former name of `BEACON_S3_DATASETS`, kept so existing deployments keep working.
    // `Config::load` warns when it is the one that turned the S3 store on. Remove it
    // one major version after 2.0.
    #[envconfig(from = "BEACON_S3_DATA_LAKE", default = "false")]
    s3_data_lake_deprecated: bool,
    #[envconfig(from = "BEACON_S3_BUCKET")]
    s3_bucket: Option<String>,
    #[envconfig(from = "BEACON_S3_ENABLE_VIRTUAL_HOSTING", default = "false")]
    s3_enable_virtual_hosting: bool,
    #[envconfig(from = "BEACON_S3_ALLOW_HTTP", default = "true")]
    s3_allow_http: bool,
    // S3-compatible endpoint and region. The store itself is built with
    // `AmazonS3Builder::from_env()`, which reads these directly; they are captured
    // here only so the native-reader base URL is derived from the same values.
    #[envconfig(from = "AWS_ENDPOINT")]
    aws_endpoint: Option<String>,
    #[envconfig(from = "AWS_REGION")]
    aws_region: Option<String>,

    // Cache in front of the local datasets store. Off by default.
    #[envconfig(from = "BEACON_DATASETS_CACHE_ENABLED", default = "false")]
    datasets_cache_enabled: bool,
    #[envconfig(from = "BEACON_DATASETS_CACHE_MAX_OPEN_FILES", default = "256")]
    datasets_cache_max_open_files: u64,
    #[envconfig(from = "BEACON_DATASETS_CACHE_HANDLE_IDLE_SECS", default = "30")]
    datasets_cache_handle_idle_secs: u64,
    #[envconfig(from = "BEACON_DATASETS_CACHE_REVALIDATE_MS", default = "1000")]
    datasets_cache_revalidate_ms: u64,
    #[envconfig(from = "BEACON_DATASETS_CACHE_BLOCK_SIZE", default = "0")]
    datasets_cache_block_size: ByteSize,
    #[envconfig(from = "BEACON_DATASETS_CACHE_BLOCK_CACHE_SIZE", default = "256MiB")]
    datasets_cache_block_cache_size: ByteSize,

    // Maximum size, in bytes, accepted for a single dataset upload through the
    // admin API. `0` disables the cap. Default 50 GiB.
    #[envconfig(from = "BEACON_MAX_UPLOAD_BYTES", default = "53687091200")]
    max_upload_bytes: u64,

    // Others
    #[envconfig(from = "BEACON_ENABLE_SYS_INFO", default = "false")]
    enable_sys_info: bool,
    /// CORS CONFIG
    #[envconfig(
        from = "BEACON_CORS_ALLOWED_METHODS",
        default = "GET,POST,PUT,DELETE,OPTIONS"
    )]
    allowed_methods: String,
    #[envconfig(from = "BEACON_CORS_ALLOWED_ORIGINS", default = "*")]
    allowed_origins: String,
    #[envconfig(
        from = "BEACON_CORS_ALLOWED_HEADERS",
        default = "Content-Type,Authorization"
    )]
    allowed_headers: String,
    #[envconfig(from = "BEACON_CORS_EXPOSE_HEADERS", default = "x-beacon-query-id")]
    expose_headers: String,
    #[envconfig(from = "BEACON_CORS_ALLOWED_CREDENTIALS", default = "false")]
    allowed_credentials: bool,
    #[envconfig(from = "BEACON_CORS_MAX_AGE", default = "3600")]
    max_age: u64,
    #[envconfig(from = "BEACON_MCP_ALLOWED_HOSTS", default = "")]
    mcp_allowed_hosts: String,
    /// Comma list of `name=source`. Beacon installs each one at startup if not installed.
    #[envconfig(from = "BEACON_PLUGINS", default = "")]
    plugins: String,
    #[envconfig(from = "BEACON_ENABLE_PUSHDOWN_PROJECTION", default = "true")]
    enable_pushdown_projection: bool,
    #[envconfig(from = "BEACON_ENABLE_ND_PIPELINE", default = "true")]
    enable_nd_pipeline: bool,

    /// What a schema merge does with a column that two files type in two
    /// families, e.g. a number and a string.
    ///
    /// `fail`, the default, refuses the collection and names the column, both
    /// types and both files.
    ///
    /// `keep_first` reads the type of the first file. Every other file casts to
    /// it, and a value that type cannot hold reads as null. The merge then
    /// reads the listing order, so it drops no repeat and starts no thread.
    #[envconfig(from = "BEACON_TYPE_WIDENING_ON_CONFLICT", default = "fail")]
    type_widening_on_conflict: String,

    /// The rule a schema merge applies.
    ///
    /// `default` widens along the lattice of the type widening module and
    /// refuses the rest. `numpy` promotes as `numpy.result_type` does: a boolean
    /// joins the numbers, `Float16` joins the floats, a narrow integer beside a
    /// `Float32` stays a `Float32`, and a number beside a string reads as text.
    #[envconfig(from = "BEACON_TYPE_WIDENING_STRATEGY", default = "default")]
    type_widening_strategy: String,

    /// Root directory for Beacon's local data (datasets, tables, tmp, etc.).
    #[envconfig(from = "BEACON_DATA_DIR", default = "./data")]
    data_dir: String,

    #[envconfig(from = "BEACON_NETCDF_ENABLE_STATISTICS", default = "true")]
    netcdf_enable_statistics: bool,

    #[envconfig(from = "BEACON_HDF5_ENABLE_STATISTICS", default = "true")]
    hdf5_enable_statistics: bool,

    /// Give every dimension netCDF invents for a plain HDF5 file one name per
    /// length, over every group of the file.
    ///
    /// On by default, and the reason a plain HDF5 file reads as one table: the
    /// payload of one group and the description of each column in another then
    /// share an axis and broadcast.
    ///
    /// Set it to false to keep the names the reader gave, one per length per
    /// group, which is right for a file whose groups hold unrelated axes of one
    /// length. A file that names its dimensions, such as any NetCDF-4 file, is
    /// unaffected either way.
    #[envconfig(from = "BEACON_HDF5_UNIFY_PHONY_DIMENSIONS", default = "true")]
    hdf5_unify_phony_dimensions: bool,

    /// The layout convention every HDF5 table of this server reads.
    ///
    /// `none` by default, so a file is read as its container describes it and
    /// nothing is assumed. `optodas` reads an ASN OptoDAS acquisition file: it
    /// names the axes of the payload, builds the `time` and `distance`
    /// coordinates the file describes, and decodes the payload to the unit the
    /// file records. A table sets its own with `OPTIONS ('convention' 'optodas')`.
    #[envconfig(from = "BEACON_HDF5_CONVENTION", default = "none")]
    hdf5_convention: String,

    /// Compute per-file statistics for Zarr stores.
    ///
    /// On by default. A store answers from its `actual_range` metadata where it
    /// can, and otherwise reads only its rank-0 and rank-1 arrays — the
    /// coordinates a `WHERE` clause names. A data grid of rank 2 or higher is
    /// never read, so a scan costs what it always did. Turn it off for a
    /// collection of many small stores, where even a rank-1 read per store adds
    /// up.
    #[envconfig(from = "BEACON_ZARR_ENABLE_STATISTICS", default = "true")]
    zarr_enable_statistics: bool,

    /// The batch size for NetCDF reads, in number of rows. This is used for both local and MPIO reads.
    #[envconfig(from = "BEACON_BATCH_SIZE", default = "64000")]
    beacon_batch_size: usize,

    // Base64-encoded 32-byte master key for encrypting persisted secrets
    // (external-database credentials). Optional; validated in `Config::load`.
    #[envconfig(from = "BEACON_SECRETS_KEY")]
    secrets_key: Option<String>,

    // Crawler subsystem
    #[envconfig(from = "BEACON_CRAWLER_ENABLE", default = "true")]
    crawler_enable: bool,
    #[envconfig(from = "BEACON_CRAWLER_DEFAULT_INTERVAL_SECS", default = "900")]
    crawler_default_interval_secs: u64,

    // File statistics of external tables
    //
    // An external table with the option `use_statistics_pruning` keeps the
    // column range of each file. A query then skips a file that its predicate
    // cannot match. The table sets its own refresh interval.
    //
    // On by default. When false, no table keeps statistics.
    #[envconfig(from = "BEACON_FILE_STATS_ENABLE", default = "true")]
    file_stats_enable: bool,
    /// Files analyzed at once, over all tables. Empty takes a quarter of the
    /// cores, which leaves room for queries. Raise it well above the core count
    /// for datasets in object storage, where the work is waiting rather than parsing.
    #[envconfig(from = "BEACON_FILE_STATS_CONCURRENCY")]
    file_stats_concurrency: Option<usize>,
    /// Tables that refresh their statistics at the same time. The other tables
    /// wait for a free slot.
    #[envconfig(from = "BEACON_FILE_STATS_MAX_REFRESHES", default = "2")]
    file_stats_max_refreshes: usize,

    // OpenAPI documentation metadata
    #[envconfig(from = "BEACON_API_TITLE", default = "Beacon Rest API")]
    api_title: String,
    #[envconfig(
        from = "BEACON_API_DESCRIPTION",
        default = "Beacon HTTP API. Exposes read-only client endpoints for querying the Beacon runtime (datasets, tables, functions, SQL queries) and authenticated admin endpoints for managing tables and dataset files."
    )]
    api_description: String,
    #[envconfig(from = "BEACON_API_TERMS_OF_SERVICE")]
    api_terms_of_service: Option<String>,
    #[envconfig(from = "BEACON_API_CONTACT_NAME")]
    api_contact_name: Option<String>,
    #[envconfig(from = "BEACON_API_CONTACT_URL")]
    api_contact_url: Option<String>,
    #[envconfig(from = "BEACON_API_CONTACT_EMAIL")]
    api_contact_email: Option<String>,
    #[envconfig(from = "BEACON_API_LICENSE_NAME")]
    api_license_name: Option<String>,
    #[envconfig(from = "BEACON_API_LICENSE_URL")]
    api_license_url: Option<String>,
    #[envconfig(from = "BEACON_API_LICENSE_IDENTIFIER")]
    api_license_identifier: Option<String>,
}

impl From<RawConfig> for Config {
    fn from(raw: RawConfig) -> Self {
        Self {
            admin: AdminConfig {
                username: raw.admin_username,
                password: raw.admin_password,
            },
            auth: AuthConfig {
                anonymous_enabled: raw.auth_anonymous_enabled,
                enforce: raw.auth_enforce,
            },
            oidc: OidcConfig {
                enabled: raw.oidc_enabled,
                issuer: raw.oidc_issuer,
                jwks_url: raw.oidc_jwks_url,
                audience: raw.oidc_audience,
                roles_claim: raw.oidc_roles_claim,
                username_claim: raw.oidc_username_claim,
                jwks_cache_ttl_secs: raw.oidc_jwks_cache_ttl_secs,
            },
            server: ServerConfig {
                port: raw.port,
                host: raw.host,
                worker_threads: raw.worker_threads,
                api_threads: raw.api_threads,
                base_path: raw.base_path,
                web_ui_dir: raw.web_ui_dir,
                max_upload_bytes: raw.max_upload_bytes,
                log_level: raw.log_level,
                // `Config::load` rejects a bad value before this mapping runs.
                log_output: raw.log_output.parse().unwrap_or(LogOutput::Both),
            },
            runtime: RuntimeConfig {
                vm_memory_size: raw.vm_memory_size,
                enable_sys_info: raw.enable_sys_info,
                batch_size: raw.beacon_batch_size,
                type_widening: type_widening(
                    &raw.type_widening_strategy,
                    &raw.type_widening_on_conflict,
                ),
            },
            sql: SqlConfig {
                enable: raw.enable_sql,
                default_table: raw.default_table,
                enable_pushdown_projection: raw.enable_pushdown_projection,
                enable_nd_pipeline: raw.enable_nd_pipeline,
                stream_coalesce: SqlStreamCoalesceConfig {
                    enabled: raw.sql_stream_coalesce_enabled,
                    target_rows: raw.sql_stream_coalesce_target_rows,
                    flush_timeout_ms: raw.sql_stream_coalesce_flush_timeout_ms,
                    max_rows: raw.sql_stream_coalesce_max_rows,
                },
            },
            flight_sql: FlightSqlConfig {
                enable: raw.flight_sql_enable,
                allow_anonymous: raw.flight_sql_allow_anonymous,
                host: raw.flight_sql_host,
                port: raw.flight_sql_port,
                token_ttl_secs: raw.flight_sql_token_ttl_secs,
                statement_ttl_secs: raw.flight_sql_statement_ttl_secs,
                prepared_statement_ttl_secs: raw.flight_sql_prepared_statement_ttl_secs,
            },
            cors: CorsConfig {
                allowed_methods: raw.allowed_methods,
                allowed_origins: raw.allowed_origins,
                allowed_headers: raw.allowed_headers,
                expose_headers: raw.expose_headers,
                allowed_credentials: raw.allowed_credentials,
                max_age: raw.max_age,
            },
            mcp: McpConfig {
                allowed_hosts: raw
                    .mcp_allowed_hosts
                    .split(',')
                    .map(str::trim)
                    .filter(|host| !host.is_empty())
                    .map(str::to_string)
                    .collect(),
            },
            plugins: PluginConfig {
                // `Config::load` rejects a bad entry first; this default is never used there.
                startup: parse_startup_plugins(&raw.plugins).unwrap_or_default(),
            },
            netcdf: NetcdfConfig {
                enable_statistics: raw.netcdf_enable_statistics,
            },
            hdf5: Hdf5Config {
                unify_phony_dimensions: raw.hdf5_unify_phony_dimensions,
                // An unknown name reads as no convention. A server that cannot
                // start over a typo is worse than one that reads the container.
                convention: Hdf5Convention::parse(&raw.hdf5_convention).unwrap_or_else(|value| {
                    tracing::warn!(
                        "BEACON_HDF5_CONVENTION names no convention: '{value}'. \
                         The conventions are 'none'. Reading with none."
                    );
                    Hdf5Convention::None
                }),
                enable_statistics: raw.hdf5_enable_statistics,
            },
            zarr: ZarrConfig {
                enable_statistics: raw.zarr_enable_statistics,
            },
            file_stats: FileStatsConfig {
                enable: raw.file_stats_enable,
                concurrency: raw
                    .file_stats_concurrency
                    .filter(|n| *n > 0)
                    .unwrap_or_else(beacon_common::file_stats_config::default_concurrency),
                max_refreshes: raw.file_stats_max_refreshes.max(1),
            },
            crawler: CrawlerConfig {
                enable: raw.crawler_enable,
                default_interval_secs: raw.crawler_default_interval_secs,
            },
            api_docs: ApiDocsConfig {
                title: raw.api_title,
                description: raw.api_description,
                terms_of_service: raw.api_terms_of_service,
                contact_name: raw.api_contact_name,
                contact_url: raw.api_contact_url,
                contact_email: raw.api_contact_email,
                license_name: raw.api_license_name,
                license_url: raw.api_license_url,
                license_identifier: raw.api_license_identifier,
            },
            data: {
                let root = PathBuf::from(&raw.data_dir);
                DataDirsConfig {
                    datasets: root.join("datasets"),
                    db_file: root.join("tables").join("beacon.db"),
                    tmp: root.join("tmp"),
                    plugins: root.join("plugins"),
                }
            },
            s3: S3Config {
                datasets_on_s3: raw.s3_datasets || raw.s3_data_lake_deprecated,
                bucket: raw.s3_bucket,
                enable_virtual_hosting: raw.s3_enable_virtual_hosting,
                allow_http: raw.s3_allow_http,
                endpoint: raw.aws_endpoint,
                region: raw.aws_region,
            },
            datasets_cache: DatasetsCacheConfig {
                enabled: raw.datasets_cache_enabled,
                max_open_files: raw.datasets_cache_max_open_files,
                handle_idle_secs: raw.datasets_cache_handle_idle_secs,
                revalidate_ms: raw.datasets_cache_revalidate_ms,
                block_size: raw.datasets_cache_block_size.as_u64(),
                block_cache_bytes: raw.datasets_cache_block_cache_size.as_u64(),
            },
            // Decoded and validated in `Config::load` (see `secrets_key`).
            secrets: SecretsConfig { master_key: None },
        }
    }
}

/// Rejects storage settings that cannot produce a working datasets store.
///
/// An S3 datasets store without a bucket would otherwise surface as an opaque object-store
/// error on the first query rather than at startup.
fn validate_storage(s3: &S3Config) -> Result<()> {
    if s3.datasets_on_s3 && s3.bucket.is_none() {
        return Err(ConfigError::InvalidStorage(
            "BEACON_S3_DATASETS is set but BEACON_S3_BUCKET is missing; \
             the bucket is never inferred from AWS_ENDPOINT"
                .to_string(),
        ));
    }
    Ok(())
}

/// Rejects datasets cache settings that the store cannot use.
///
/// Checks only an enabled cache. The message names the variable to change.
fn validate_datasets_cache(cache: &DatasetsCacheConfig) -> Result<()> {
    if !cache.enabled {
        return Ok(());
    }
    cache.options().validate().map_err(|message| {
        // The store names its fields; the operator sets variables.
        let message = [
            ("max_open_files", "BEACON_DATASETS_CACHE_MAX_OPEN_FILES"),
            ("block_size", "BEACON_DATASETS_CACHE_BLOCK_SIZE"),
        ]
        .into_iter()
        .find_map(|(field, var)| {
            message
                .strip_prefix(field)
                .map(|rest| format!("{var}{rest}"))
        })
        .unwrap_or(message);
        // A decimal unit such as 1MB gives a size that is no power of two.
        let message = if message.starts_with("BEACON_DATASETS_CACHE_BLOCK_SIZE")
            && !cache.block_size.is_power_of_two()
        {
            format!("{message}; use binary units such as 64KiB or 1MiB; 1MB is 1000000 bytes")
        } else {
            message
        };
        ConfigError::InvalidDatasetsCache(message)
    })?;
    // A time to idle of 0 closes each handle at once.
    if cache.handle_idle_secs == 0 {
        return Err(ConfigError::InvalidDatasetsCache(
            "BEACON_DATASETS_CACHE_HANDLE_IDLE_SECS must be at least 1".to_string(),
        ));
    }
    // A cache smaller than one block never keeps a block.
    if cache.block_size > 0 && cache.block_cache_bytes < cache.block_size {
        return Err(ConfigError::InvalidDatasetsCache(format!(
            "BEACON_DATASETS_CACHE_BLOCK_CACHE_SIZE must be at least BEACON_DATASETS_CACHE_BLOCK_SIZE \
             ({} bytes) when the block cache is on, got {} bytes",
            cache.block_size, cache.block_cache_bytes
        )));
    }
    Ok(())
}

/// Parses `BEACON_PLUGINS`: a comma list of `name=source`.
///
/// The name is trimmed and lowercased. Empty items are dropped.
fn parse_startup_plugins(raw: &str) -> std::result::Result<Vec<(String, String)>, String> {
    let mut plugins = Vec::new();
    for entry in raw.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let parsed = entry
            .split_once('=')
            .map(|(name, source)| (name.trim().to_ascii_lowercase(), source.trim().to_string()))
            .filter(|(name, source)| !name.is_empty() && !source.is_empty());
        match parsed {
            Some(pair) => plugins.push(pair),
            None => {
                return Err(format!(
                    "BEACON_PLUGINS entry '{entry}' must be name=source"
                ))
            }
        }
    }
    Ok(plugins)
}

/// Rejects a runtime with no threads.
///
/// Tokio panics on a zero thread count. A clean error at startup names the
/// variable instead.
fn validate_threads(server: &ServerConfig) -> Result<()> {
    for (name, count) in [
        ("BEACON_WORKER_THREADS", server.worker_threads),
        ("BEACON_API_THREADS", server.api_threads),
    ] {
        if count == 0 {
            return Err(ConfigError::InvalidThreads(format!(
                "{name} must be at least 1"
            )));
        }
    }
    Ok(())
}

/// Levels accepted by `BEACON_LOG_LEVEL`, in the spelling `tracing` expects.
const LOG_LEVELS: [&str; 6] = ["trace", "debug", "info", "warn", "error", "off"];

/// Lowercases and validates `BEACON_LOG_LEVEL`, so `DEBUG`, `Debug`, and `debug`
/// all work.
///
/// Errors on an unknown level instead of falling back to the default: a typo that
/// silently keeps the server at `info` is the failure this variable exists to
/// avoid.
fn normalize_log_level(raw: &str) -> std::result::Result<String, String> {
    let level = raw.trim().to_ascii_lowercase();
    if LOG_LEVELS.contains(&level.as_str()) {
        return Ok(level);
    }
    Err(format!(
        "`{raw}` is not a log level; expected one of {}",
        LOG_LEVELS.join(", ")
    ))
}

/// Decode a base64-encoded 32-byte master key from `BEACON_SECRETS_KEY`.
fn decode_master_key(b64: &str) -> std::result::Result<[u8; 32], String> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(b64.trim())
        .map_err(|e| format!("not valid base64: {e}"))?;
    bytes
        .try_into()
        .map_err(|v: Vec<u8>| format!("expected 32 bytes, got {}", v.len()))
}

/// Normalizes and validates a configured base path. Returns the canonical form:
/// exactly one leading `/` and no trailing `/`. A blank value yields `""` (root).
/// Errors (with a descriptive message) if the path contains characters outside the
/// URL "unreserved" set or has an empty internal segment, instead of letting an
/// invalid value reach axum/utoipa, which panic on malformed paths.
fn normalize_base_path(raw: &str) -> std::result::Result<String, String> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    for segment in trimmed.split('/') {
        if segment.is_empty() {
            return Err(format!("'{raw}' contains an empty path segment"));
        }
        if let Some(bad) = segment
            .chars()
            .find(|c| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~')))
        {
            return Err(format!(
                "'{raw}' contains invalid character '{bad}'; only letters, digits, \
                 '-', '_', '.', '~' and '/' are allowed"
            ));
        }
    }
    Ok(format!("/{trimmed}"))
}

impl Config {
    /// Loads the configuration from the environment, normalizing and validating
    /// fields. Returns a descriptive error instead of panicking, so callers can
    /// report the problem cleanly and exit.
    pub fn load() -> Result<Config> {
        let raw = RawConfig::init_from_env().map_err(|e| ConfigError::EnvLoad(e.to_string()))?;
        // Capture the secrets key before `raw` is consumed; decode/validate below.
        let secrets_key_b64 = raw.secrets_key.clone();
        parse_startup_plugins(&raw.plugins).map_err(ConfigError::InvalidPlugins)?;
        raw.log_output
            .parse::<LogOutput>()
            .map_err(ConfigError::InvalidLogOutput)?;
        // Same, for the one case the deprecation warning below has to distinguish:
        // the S3 store turned on by the old variable alone.
        let s3_via_deprecated_name = raw.s3_data_lake_deprecated && !raw.s3_datasets;
        let mut config: Config = raw.into();
        if s3_via_deprecated_name {
            tracing::warn!(
                "BEACON_S3_DATA_LAKE is deprecated; set BEACON_S3_DATASETS=true instead. \
                 The old name is removed one major version after 2.0."
            );
        }
        if let Some(b64) = secrets_key_b64 {
            config.secrets.master_key =
                Some(decode_master_key(&b64).map_err(ConfigError::InvalidSecretsKey)?);
        }
        config.server.base_path =
            normalize_base_path(&config.server.base_path).map_err(ConfigError::InvalidBasePath)?;
        config.server.log_level =
            normalize_log_level(&config.server.log_level).map_err(ConfigError::InvalidLogLevel)?;

        validate_threads(&config.server)?;
        validate_storage(&config.s3)?;
        validate_datasets_cache(&config.datasets_cache)?;

        // Create the configured data directories (idempotent). `db_file` is a file,
        // not a directory — its parent is created here. The local datasets
        // directory is skipped when the datasets store lives in S3.
        let mut dirs = vec![config.data.tmp.clone(), config.data.plugins.clone()];
        if let Some(parent) = config.data.db_file.parent() {
            dirs.push(parent.to_path_buf());
        }
        if !config.s3.datasets_on_s3 {
            dirs.push(config.data.datasets.clone());
        }
        for dir in &dirs {
            create_dir(dir)?;
        }
        tracing::debug!(
            host = %config.server.host,
            port = config.server.port,
            base_path = %config.server.base_path,
            "loaded Beacon configuration from environment"
        );
        Ok(config)
    }
}

static CONFIG_CELL: OnceLock<Config> = OnceLock::new();

/// Loads, normalizes, and validates the configuration and stores it in the
/// process-global cell. Returns a descriptive error instead of panicking, so the
/// binary can surface configuration problems and exit cleanly.
///
/// Call this once early in `main`. It is idempotent: subsequent calls return the
/// already-initialized [`Config`].
#[deprecated(
    note = "Config is no longer process-global; load it with `Config::load()` and pass \
            `Arc<Config>` to `Runtime::new`. This remains only for legacy unit tests."
)]
pub fn init() -> Result<&'static Config> {
    if let Some(config) = CONFIG_CELL.get() {
        return Ok(config);
    }
    let config = Config::load()?;
    // A concurrent caller may have won the race; either value is equally valid.
    let _ = CONFIG_CELL.set(config);
    Ok(CONFIG_CELL.get().expect("config cell populated above"))
}

/// Zero-sized handle that dereferences to the process-global [`Config`].
///
/// All `beacon_config::CONFIG.<field>` accesses go through this. Binaries should
/// call [`init`] in `main` to surface configuration errors cleanly; this handle
/// falls back to lazy loading for code paths (e.g. unit tests in other crates)
/// that do not call [`init`] first.
pub struct ConfigHandle;

impl std::ops::Deref for ConfigHandle {
    type Target = Config;

    fn deref(&self) -> &Self::Target {
        CONFIG_CELL.get_or_init(|| {
            Config::load().expect("failed to load Beacon configuration from environment")
        })
    }
}

/// Process-global configuration handle. Dereferences to [`Config`].
///
/// Deprecated: configuration is no longer process-global. Load it with
/// [`Config::load`] and pass an `Arc<Config>` into `Runtime::new`. This handle
/// remains only as a fallback for legacy unit tests.
#[deprecated(
    note = "Config is no longer process-global; load it with `Config::load()` and pass \
            `Arc<Config>` to `Runtime::new`. This remains only for legacy unit tests."
)]
pub static CONFIG: ConfigHandle = ConfigHandle;

/// Creates `path` (and any missing parents), returning a structured
/// [`ConfigError::CreateDir`] and logging the failure on error.
fn create_dir(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path).map_err(|source| {
        tracing::error!(path = %path.display(), error = %source, "failed to create data directory");
        ConfigError::CreateDir {
            path: path.to_path_buf(),
            source,
        }
    })
}

/// The merge rule that `BEACON_TYPE_WIDENING_STRATEGY` and
/// `BEACON_TYPE_WIDENING_ON_CONFLICT` name.
///
/// An unknown name reads as the rule a server ran before the variable existed:
/// `default` for the strategy, and `fail` for the setting. A server that cannot
/// start over a typo is worse than one that names the column.
fn type_widening(strategy: &str, on_conflict: &str) -> Arc<dyn ArrowTypeWideningStrategy> {
    let on_conflict = TypeConflict::parse(on_conflict).unwrap_or_else(|value| {
        tracing::warn!(
            "BEACON_TYPE_WIDENING_ON_CONFLICT names no setting: '{value}'. \
             The settings are 'fail' and 'keep_first'. Refusing a conflict."
        );
        TypeConflict::Fail
    });
    strategy_by_name(strategy, on_conflict).unwrap_or_else(|other| {
        tracing::warn!(
            "BEACON_TYPE_WIDENING_STRATEGY names no strategy: '{other}'. \
             The strategies are 'default' and 'numpy'. Taking 'default'."
        );
        Arc::new(DefaultArrowTypeWidening { on_conflict })
    })
}

#[cfg(test)]
mod tests {
    use super::{
        decode_master_key, normalize_base_path, normalize_log_level, parse_startup_plugins,
        validate_datasets_cache, validate_storage, validate_threads, Config, Hdf5Convention,
        LogOutput, PathBuf, RawConfig,
    };
    use envconfig::Envconfig;
    use std::collections::HashMap;

    /// Parses a `RawConfig` from an explicit variable map instead of the process
    /// environment, so these tests never race with each other (or with other
    /// crates) over global env state.
    fn raw(vars: &[(&str, &str)]) -> std::result::Result<RawConfig, envconfig::Error> {
        let map: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        RawConfig::init_from_hashmap(&map)
    }

    /// The `RawConfig -> Config` mapping for a given variable map. This is
    /// everything `Config::load` does apart from base-path normalization, secret
    /// decoding, and creating the data directories.
    fn config(vars: &[(&str, &str)]) -> Config {
        Config::from(raw(vars).expect("config should parse"))
    }

    /// `BEACON_TYPE_WIDENING_STRATEGY` names the merge rule, and
    /// `BEACON_TYPE_WIDENING_ON_CONFLICT` its setting. An unknown name reads as
    /// the rule a server ran before the variable existed.
    #[test]
    fn type_widening_variables_build_the_rule_and_fall_back() {
        let rule = |vars: &[(&str, &str)]| format!("{:?}", config(vars).runtime.type_widening);

        assert_eq!(rule(&[]), "DefaultArrowTypeWidening { on_conflict: Fail }");
        assert_eq!(
            rule(&[
                ("BEACON_TYPE_WIDENING_STRATEGY", "numpy"),
                ("BEACON_TYPE_WIDENING_ON_CONFLICT", "keep_first"),
            ]),
            "NumpyArrowTypeWidening { on_conflict: KeepFirst }"
        );
        assert_eq!(
            rule(&[
                ("BEACON_TYPE_WIDENING_STRATEGY", "polars"),
                ("BEACON_TYPE_WIDENING_ON_CONFLICT", "widen"),
            ]),
            "DefaultArrowTypeWidening { on_conflict: Fail }"
        );
    }

    /// Both runtimes have a default size, and neither accepts zero threads:
    /// Tokio would panic where the config can name the variable instead.
    #[test]
    fn thread_counts_default_and_reject_zero() {
        let defaults = config(&[]);
        assert_eq!(defaults.server.worker_threads, 8);
        assert_eq!(defaults.server.api_threads, 4);
        assert!(validate_threads(&defaults.server).is_ok());

        let no_query_threads = config(&[("BEACON_WORKER_THREADS", "0")]);
        let error = validate_threads(&no_query_threads.server)
            .unwrap_err()
            .to_string();
        assert!(error.contains("BEACON_WORKER_THREADS"), "{error}");

        let no_api_threads = config(&[("BEACON_API_THREADS", "0")]);
        let error = validate_threads(&no_api_threads.server)
            .unwrap_err()
            .to_string();
        assert!(error.contains("BEACON_API_THREADS"), "{error}");
    }

    /// Every data path derives from `BEACON_DATA_DIR`. This is a regression guard:
    /// the paths used to be `lazy_static`s pinned to `./data`, so setting the
    /// variable relocated only `indexes` and `cache` while the datasets, tables,
    /// and tmp directories silently stayed behind.
    #[test]
    fn every_data_path_follows_the_configured_root() {
        let config = config(&[("BEACON_DATA_DIR", "/srv/beacon")]);
        let root = PathBuf::from("/srv/beacon");

        assert_eq!(config.data.datasets, root.join("datasets"));
        assert_eq!(config.data.db_file, root.join("tables").join("beacon.db"));
        assert_eq!(config.data.tmp, root.join("tmp"));
    }

    #[test]
    fn plugins_dir_derives_from_data_dir() {
        let config = config(&[("BEACON_DATA_DIR", "/srv/beacon")]);
        assert_eq!(config.data.plugins, PathBuf::from("/srv/beacon/plugins"));
    }

    #[test]
    fn parses_startup_plugins() {
        let defaults = config(&[]);
        assert!(defaults.plugins.startup.is_empty());

        let config = config(&[(
            "BEACON_PLUGINS",
            "Demo=github:maris-development/demo@v1, extra = https://plugins.example.org/x?a=b,",
        )]);
        assert_eq!(
            config.plugins.startup,
            [
                (
                    "demo".to_string(),
                    "github:maris-development/demo@v1".to_string()
                ),
                (
                    "extra".to_string(),
                    "https://plugins.example.org/x?a=b".to_string()
                ),
            ]
        );
    }

    #[test]
    fn refuses_a_bad_startup_plugin_entry() {
        for entry in ["demo", "=source", "demo="] {
            let error = parse_startup_plugins(&format!("ok=file:///a,{entry}")).unwrap_err();
            assert_eq!(
                error,
                format!("BEACON_PLUGINS entry '{entry}' must be name=source")
            );
        }
    }

    /// The datasets store is local unless `BEACON_S3_DATASETS` opts in, and the
    /// bucket is never guessed from the endpoint.
    #[test]
    fn s3_datasets_store_is_opt_in() {
        assert!(!config(&[]).s3.datasets_on_s3);
        assert!(config(&[]).s3.bucket.is_none());

        let s3 = config(&[
            ("BEACON_S3_DATASETS", "true"),
            ("BEACON_S3_BUCKET", "my-bucket"),
        ])
        .s3;
        assert!(s3.datasets_on_s3);
        assert_eq!(s3.bucket.as_deref(), Some("my-bucket"));
        // Path-style addressing and plain HTTP are the defaults (local MinIO).
        assert!(!s3.enable_virtual_hosting);
        assert!(s3.allow_http);
    }

    /// `BEACON_S3_DATA_LAKE` is the pre-2.0 name of `BEACON_S3_DATASETS`. A
    /// deployment that still sets it must keep its S3 datasets store, so the two
    /// names stay independent inputs to the same flag.
    #[test]
    fn the_deprecated_s3_variable_still_turns_the_store_on() {
        let old = config(&[
            ("BEACON_S3_DATA_LAKE", "true"),
            ("BEACON_S3_BUCKET", "my-bucket"),
        ])
        .s3;
        assert!(old.datasets_on_s3);
        assert_eq!(old.bucket.as_deref(), Some("my-bucket"));

        // The old name off and the new one on is the ordinary 2.0 deployment.
        assert!(
            config(&[
                ("BEACON_S3_DATASETS", "true"),
                ("BEACON_S3_BUCKET", "my-bucket"),
            ])
            .s3
            .datasets_on_s3
        );

        // Neither name set leaves the datasets store local.
        assert!(
            !config(&[("BEACON_S3_BUCKET", "my-bucket")])
                .s3
                .datasets_on_s3
        );
    }

    /// The native-reader base URL must address the same bucket the object store
    /// does, under every combination of endpoint and addressing style.
    #[test]
    fn native_base_url_mirrors_the_object_store_addressing() {
        let with = |vars: &[(&str, &str)]| config(vars).s3.native_base_url();

        // A custom endpoint (MinIO): path-style appends the bucket, virtual-hosted
        // splices it in as the leading host label — port and scheme preserved.
        let minio = [
            ("BEACON_S3_DATASETS", "true"),
            ("BEACON_S3_BUCKET", "datasets"),
            ("AWS_ENDPOINT", "http://minio:9000"),
        ];
        assert_eq!(with(&minio).as_deref(), Some("http://minio:9000/datasets"));

        let mut virtual_minio = minio.to_vec();
        virtual_minio.push(("BEACON_S3_ENABLE_VIRTUAL_HOSTING", "true"));
        assert_eq!(
            with(&virtual_minio).as_deref(),
            Some("http://datasets.minio:9000")
        );

        // A trailing slash on the endpoint must not double up.
        let mut slashed = minio.to_vec();
        slashed[2] = ("AWS_ENDPOINT", "http://minio:9000/");
        assert_eq!(
            with(&slashed).as_deref(),
            Some("http://minio:9000/datasets")
        );

        // No endpoint: real AWS, where the region is part of the hostname.
        let aws = [
            ("BEACON_S3_DATASETS", "true"),
            ("BEACON_S3_BUCKET", "datasets"),
            ("AWS_REGION", "eu-west-1"),
        ];
        assert_eq!(
            with(&aws).as_deref(),
            Some("https://s3.eu-west-1.amazonaws.com/datasets")
        );

        let mut virtual_aws = aws.to_vec();
        virtual_aws.push(("BEACON_S3_ENABLE_VIRTUAL_HOSTING", "true"));
        assert_eq!(
            with(&virtual_aws).as_deref(),
            Some("https://datasets.s3.eu-west-1.amazonaws.com")
        );

        // Without a bucket there is nothing to address.
        assert_eq!(with(&[]), None);
    }

    /// An S3 datasets store with no bucket is rejected at load time rather than failing as
    /// an opaque object-store error on the first query.
    #[test]
    fn s3_lake_without_a_bucket_is_rejected() {
        let err = validate_storage(&config(&[("BEACON_S3_DATASETS", "true")]).s3)
            .expect_err("an S3 datasets store with no bucket must not load");
        assert!(err.to_string().contains("BEACON_S3_BUCKET"), "got: {err}");

        // With a bucket it passes, and a local datasets store never needs one.
        validate_storage(
            &config(&[
                ("BEACON_S3_DATASETS", "true"),
                ("BEACON_S3_BUCKET", "my-bucket"),
            ])
            .s3,
        )
        .expect("bucket supplied");
        validate_storage(&config(&[]).s3).expect("local server needs no bucket");
    }

    #[test]
    fn datasets_cache_defaults() {
        let cache = config(&[]).datasets_cache;
        assert!(!cache.enabled);
        assert_eq!(cache.max_open_files, 256);
        assert_eq!(cache.handle_idle_secs, 30);
        assert_eq!(cache.revalidate_ms, 1000);
        assert_eq!(cache.block_size, 0);
        assert_eq!(cache.block_cache_bytes, 268_435_456);
    }

    #[test]
    fn datasets_cache_reads_variables() {
        let cache = config(&[
            ("BEACON_DATASETS_CACHE_ENABLED", "true"),
            ("BEACON_DATASETS_CACHE_MAX_OPEN_FILES", "64"),
            ("BEACON_DATASETS_CACHE_HANDLE_IDLE_SECS", "5"),
            ("BEACON_DATASETS_CACHE_REVALIDATE_MS", "250"),
            ("BEACON_DATASETS_CACHE_BLOCK_SIZE", "65536"),
            ("BEACON_DATASETS_CACHE_BLOCK_CACHE_SIZE", "1048576"),
        ])
        .datasets_cache;
        assert!(cache.enabled);
        assert_eq!(cache.max_open_files, 64);
        assert_eq!(cache.handle_idle_secs, 5);
        assert_eq!(cache.revalidate_ms, 250);
        assert_eq!(cache.block_size, 65536);
        assert_eq!(cache.block_cache_bytes, 1_048_576);

        let opts = cache.options();
        assert_eq!(opts.max_open_files, 64);
        assert_eq!(opts.handle_idle, std::time::Duration::from_secs(5));
        assert_eq!(opts.revalidate_after, std::time::Duration::from_millis(250));
        assert_eq!(opts.block_size, 65536);
        assert_eq!(opts.block_cache_bytes, 1_048_576);
    }

    #[test]
    fn datasets_cache_rejects_bad_block_size() {
        let cache = config(&[
            ("BEACON_DATASETS_CACHE_ENABLED", "true"),
            ("BEACON_DATASETS_CACHE_BLOCK_SIZE", "1000"),
        ])
        .datasets_cache;
        let err = validate_datasets_cache(&cache).expect_err("1000 is no power of two");
        assert!(
            err.to_string().contains("BEACON_DATASETS_CACHE_BLOCK_SIZE"),
            "got: {err}"
        );
    }

    #[test]
    fn datasets_cache_sizes_accept_units() {
        let block_size = |value| {
            config(&[("BEACON_DATASETS_CACHE_BLOCK_SIZE", value)])
                .datasets_cache
                .block_size
        };
        assert_eq!(block_size("1MiB"), 1_048_576);
        assert_eq!(block_size("1048576"), 1_048_576);
        assert_eq!(block_size("1 MiB"), 1_048_576);
        assert_eq!(block_size("64kib"), 65_536);
        let cache = config(&[("BEACON_DATASETS_CACHE_BLOCK_CACHE_SIZE", "512MiB")]).datasets_cache;
        assert_eq!(cache.block_cache_bytes, 536_870_912);
    }

    #[test]
    fn datasets_cache_rejects_decimal_block_size() {
        let cache = config(&[
            ("BEACON_DATASETS_CACHE_ENABLED", "true"),
            ("BEACON_DATASETS_CACHE_BLOCK_SIZE", "1MB"),
        ])
        .datasets_cache;
        let err = validate_datasets_cache(&cache)
            .expect_err("1MB is no power of two")
            .to_string();
        assert!(
            err.contains("BEACON_DATASETS_CACHE_BLOCK_SIZE"),
            "got: {err}"
        );
        assert!(err.contains("MiB"), "got: {err}");
    }

    #[test]
    fn datasets_cache_rejects_unparsable_size() {
        let err = raw(&[("BEACON_DATASETS_CACHE_BLOCK_SIZE", "lots")])
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("BEACON_DATASETS_CACHE_BLOCK_SIZE"),
            "got: {err}"
        );
    }

    #[test]
    fn datasets_cache_rejects_cache_smaller_than_block() {
        let cache_with = |size| {
            config(&[
                ("BEACON_DATASETS_CACHE_ENABLED", "true"),
                ("BEACON_DATASETS_CACHE_BLOCK_SIZE", "1MiB"),
                ("BEACON_DATASETS_CACHE_BLOCK_CACHE_SIZE", size),
            ])
            .datasets_cache
        };
        for size in ["0", "1048575"] {
            let err = validate_datasets_cache(&cache_with(size))
                .expect_err("a block cache needs room for one block")
                .to_string();
            assert!(
                err.contains("BEACON_DATASETS_CACHE_BLOCK_CACHE_SIZE"),
                "got: {err}"
            );
        }
        validate_datasets_cache(&cache_with("1MiB")).expect("one block fits");
    }

    #[test]
    fn datasets_cache_rejects_zero_handle_idle() {
        let cache = config(&[
            ("BEACON_DATASETS_CACHE_ENABLED", "true"),
            ("BEACON_DATASETS_CACHE_HANDLE_IDLE_SECS", "0"),
        ])
        .datasets_cache;
        let err = validate_datasets_cache(&cache).expect_err("a handle needs an idle time");
        assert!(
            err.to_string()
                .contains("BEACON_DATASETS_CACHE_HANDLE_IDLE_SECS"),
            "got: {err}"
        );
    }

    #[test]
    fn datasets_cache_rejects_zero_open_files() {
        let cache = config(&[
            ("BEACON_DATASETS_CACHE_ENABLED", "true"),
            ("BEACON_DATASETS_CACHE_MAX_OPEN_FILES", "0"),
        ])
        .datasets_cache;
        let err = validate_datasets_cache(&cache).expect_err("a cache needs one handle");
        assert!(
            err.to_string()
                .contains("BEACON_DATASETS_CACHE_MAX_OPEN_FILES"),
            "got: {err}"
        );
    }

    #[test]
    fn datasets_cache_values_inert_when_off() {
        let cache = config(&[
            ("BEACON_DATASETS_CACHE_ENABLED", "false"),
            ("BEACON_DATASETS_CACHE_BLOCK_SIZE", "1000"),
        ])
        .datasets_cache;
        validate_datasets_cache(&cache).expect("a disabled cache is not checked");
    }

    /// The out-of-the-box deployment posture. These defaults decide how a Beacon
    /// with no environment at all behaves, so they are pinned deliberately.
    #[test]
    fn defaults_of_an_empty_environment() {
        let config = config(&[]);

        // The single config-defined super-user exists even with no env set.
        assert_eq!(config.admin.username, "beacon-admin");
        assert_eq!(config.admin.password, "beacon-password");

        // Anonymous access is on, query-time enforcement is off (documented as
        // the backwards-compatible default), OIDC is off.
        assert!(config.auth.anonymous_enabled);
        assert!(!config.auth.enforce);
        assert!(!config.oidc.enabled);
        assert_eq!(config.oidc.roles_claim, "realm_access.roles");
        assert_eq!(config.oidc.username_claim, "preferred_username");
        assert_eq!(config.oidc.jwks_cache_ttl_secs, 300);

        assert_eq!(config.server.port, 5001);
        assert_eq!(config.server.host, "0.0.0.0");
        assert_eq!(config.server.base_path, "");
        assert_eq!(config.cors.allowed_origins, "*");
        assert!(!config.cors.allowed_credentials);
        assert!(!config.flight_sql.allow_anonymous);

        // No secrets key configured: features that persist credentials must fail
        // closed rather than write plaintext.
        assert!(config.secrets.master_key().is_none());
    }

    /// Booleans are parsed by `bool::from_str`, which accepts only the exact
    /// lowercase literals. Anything else is a hard error — a security-relevant
    /// setting is never silently coerced to `false`.
    #[test]
    fn boolean_vars_accept_only_exact_true_false() {
        assert!(config(&[("BEACON_AUTH_ENFORCE", "true")]).auth.enforce);
        assert!(!config(&[("BEACON_AUTH_ENFORCE", "false")]).auth.enforce);
        for bad in ["1", "TRUE", "True", "yes", "on", ""] {
            assert!(
                raw(&[("BEACON_AUTH_ENFORCE", bad)]).is_err(),
                "'{bad}' must be rejected, not coerced"
            );
        }
    }

    /// Numeric values are range-checked by their target type and are never
    /// clamped: an out-of-range port fails to load instead of wrapping.
    #[test]
    fn numeric_vars_are_range_checked_not_clamped() {
        assert_eq!(config(&[("BEACON_PORT", "65535")]).server.port, 65535);
        assert!(raw(&[("BEACON_PORT", "65536")]).is_err());
        assert!(raw(&[("BEACON_PORT", "-1")]).is_err());
        assert!(raw(&[("BEACON_PORT", "5001.0")]).is_err());
        assert!(raw(&[("BEACON_WORKER_THREADS", "-1")]).is_err());
        // Zero is accepted as-is (no floor is applied anywhere).
        assert_eq!(config(&[("BEACON_PORT", "0")]).server.port, 0);
        assert_eq!(config(&[("BEACON_BATCH_SIZE", "0")]).runtime.batch_size, 0);
    }

    /// A parse failure names the offending variable, so `ConfigError::EnvLoad`
    /// tells the operator which value to fix.
    #[test]
    fn parse_errors_name_the_variable() {
        let err = raw(&[("BEACON_FLIGHT_SQL_PORT", "not-a-port")])
            .unwrap_err()
            .to_string();
        assert!(err.contains("BEACON_FLIGHT_SQL_PORT"), "got: {err}");
    }

    /// An unset upload cap is 50 GiB, and `0` turns the cap off.
    #[test]
    fn max_upload_bytes_defaults_to_50_gib() {
        assert_eq!(config(&[]).server.max_upload_bytes, 50 * 1024 * 1024 * 1024);
        let off = config(&[("BEACON_MAX_UPLOAD_BYTES", "0")]);
        assert_eq!(off.server.max_upload_bytes, 0);
    }

    /// Key material must never reach a log line, so `SecretsConfig`'s `Debug`
    /// (and the `Config` debug output that embeds it) only says whether it is set.
    #[test]
    fn secrets_key_is_never_printed() {
        let mut config = config(&[]);
        assert!(format!("{:?}", config.secrets).contains("<unset>"));

        config.secrets.master_key = Some([0xAB; 32]);
        let printed = format!("{:?}", config);
        assert!(printed.contains("<set>"), "got: {printed}");
        assert!(!printed.contains("171"), "raw key bytes leaked: {printed}");
        assert!(
            !printed.contains("ab, ab"),
            "raw key bytes leaked: {printed}"
        );
    }

    /// Statistics default on, with two table refreshes at a time.
    #[test]
    fn statistics_default_on_with_two_refreshes() {
        let defaults = config(&[]).file_stats;
        assert!(defaults.enable);
        assert_eq!(defaults.max_refreshes, 2);
        assert!(
            !config(&[("BEACON_FILE_STATS_ENABLE", "false")])
                .file_stats
                .enable
        );
        assert_eq!(
            config(&[("BEACON_FILE_STATS_MAX_REFRESHES", "4")])
                .file_stats
                .max_refreshes,
            4
        );
        assert_eq!(
            config(&[("BEACON_FILE_STATS_MAX_REFRESHES", "0")])
                .file_stats
                .max_refreshes,
            1,
            "zero refreshes would stop each refresh"
        );
    }

    #[test]
    fn log_level_defaults_to_info() {
        assert_eq!(config(&[]).server.log_level, "info");
    }

    #[test]
    fn log_level_accepts_any_case() {
        assert_eq!(normalize_log_level("DEBUG"), Ok("debug".to_string()));
        assert_eq!(normalize_log_level("Trace"), Ok("trace".to_string()));
        assert_eq!(normalize_log_level(" warn "), Ok("warn".to_string()));
    }

    /// A typo must stop the server, not leave it quietly at `info`.
    #[test]
    fn unknown_log_level_is_an_error() {
        assert!(normalize_log_level("verbose").is_err());
        assert!(normalize_log_level("").is_err());
    }

    #[test]
    fn log_output_defaults_to_both() {
        let output = config(&[]).server.log_output;
        assert_eq!(output, LogOutput::Both);
        assert!(output.to_stdout() && output.to_file());
    }

    #[test]
    fn log_output_selects_the_destinations() {
        let output = |value| config(&[("BEACON_LOG_OUTPUT", value)]).server.log_output;
        assert_eq!(output("stdout"), LogOutput::Stdout);
        assert_eq!(output(" FILE "), LogOutput::File);
        assert!(output("stdout").to_stdout() && !output("stdout").to_file());
        assert!(!output("file").to_stdout() && output("file").to_file());
    }

    /// A typo must stop the server, not quietly write to the wrong place.
    #[test]
    fn unknown_log_output_is_an_error() {
        assert!("stderr".parse::<LogOutput>().is_err());
        assert!("".parse::<LogOutput>().is_err());
    }

    #[test]
    fn empty_and_blank_serve_at_root() {
        assert_eq!(normalize_base_path(""), Ok(String::new()));
        assert_eq!(normalize_base_path("   "), Ok(String::new()));
        assert_eq!(normalize_base_path("/"), Ok(String::new()));
        assert_eq!(normalize_base_path("///"), Ok(String::new()));
    }

    #[test]
    fn normalizes_to_single_leading_slash_no_trailing() {
        assert_eq!(normalize_base_path("mybeacon"), Ok("/mybeacon".to_string()));
        assert_eq!(normalize_base_path("foo"), Ok("/foo".to_string()));
        assert_eq!(normalize_base_path("/foo"), Ok("/foo".to_string()));
        assert_eq!(normalize_base_path("/foo/"), Ok("/foo".to_string()));
        assert_eq!(normalize_base_path("///foo///"), Ok("/foo".to_string()));
        assert_eq!(normalize_base_path("  /foo/  "), Ok("/foo".to_string()));
    }

    #[test]
    fn preserves_nested_segments_and_unreserved_chars() {
        assert_eq!(normalize_base_path("foo/bar"), Ok("/foo/bar".to_string()));
        assert_eq!(normalize_base_path("/foo/bar/"), Ok("/foo/bar".to_string()));
        assert_eq!(
            normalize_base_path("my-app_v2.1~beta"),
            Ok("/my-app_v2.1~beta".to_string())
        );
    }

    #[test]
    fn rejects_invalid_characters() {
        assert!(normalize_base_path("my path").is_err());
        assert!(normalize_base_path("foo?bar").is_err());
        assert!(normalize_base_path("foo#bar").is_err());
        assert!(normalize_base_path("foo%20bar").is_err());
    }

    #[test]
    fn rejects_empty_internal_segment() {
        assert!(normalize_base_path("a//b").is_err());
    }

    #[test]
    fn decode_master_key_accepts_exactly_32_bytes() {
        use base64::Engine;
        let raw = [7u8; 32];
        let b64 = base64::engine::general_purpose::STANDARD.encode(raw);
        assert_eq!(decode_master_key(&b64), Ok(raw));
        // Surrounding whitespace is trimmed before decoding.
        assert_eq!(decode_master_key(&format!("  {b64}\n")), Ok(raw));
    }

    #[test]
    fn decode_master_key_rejects_invalid_base64() {
        let err = decode_master_key("not valid base64!!!").unwrap_err();
        assert!(err.contains("not valid base64"), "got: {err}");
    }

    #[test]
    fn decode_master_key_rejects_wrong_length() {
        use base64::Engine;
        let b64 = base64::engine::general_purpose::STANDARD.encode([1u8, 2, 3, 4]);
        let err = decode_master_key(&b64).unwrap_err();
        assert!(err.contains("expected 32 bytes, got 4"), "got: {err}");
    }

    // ── Reader flags ───────────────────────────────────────────────────

    /// A removed reader flag in the environment does not stop the server.
    #[test]
    fn a_removed_reader_flag_is_ignored() {
        config(&[
            ("BEACON_NETCDF_USE_RUST_READER", "false"),
            ("BEACON_HDF5_USE_RUST_READER", "false"),
        ]);
    }

    /// No file is read for a convention it may not follow, unless a server asks.
    #[test]
    fn the_hdf5_convention_is_none_by_default() {
        assert_eq!(config(&[]).hdf5.convention, Hdf5Convention::None);
        assert_eq!(
            config(&[("BEACON_HDF5_CONVENTION", "optodas")])
                .hdf5
                .convention,
            Hdf5Convention::OptoDas
        );
    }

    /// A name the server does not know reads the container, and says so. A
    /// typo must not stop a node from starting.
    #[test]
    fn an_unknown_hdf5_convention_falls_back_to_none() {
        assert_eq!(
            config(&[("BEACON_HDF5_CONVENTION", "opto-dass")])
                .hdf5
                .convention,
            Hdf5Convention::None
        );
    }

    /// A plain HDF5 file reads as one table by default, and one variable turns
    /// that off.
    #[test]
    fn the_dimension_unification_is_on_by_default() {
        assert!(config(&[]).hdf5.unify_phony_dimensions);
        assert!(
            !config(&[("BEACON_HDF5_UNIFY_PHONY_DIMENSIONS", "false")])
                .hdf5
                .unify_phony_dimensions
        );
    }
}
