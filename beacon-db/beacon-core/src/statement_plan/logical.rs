//! Beacon's custom statement [`LogicalPlan::Extension`] nodes.
//!
//! Each node carries just enough to perform its side effect; they produce no
//! rows, so they share an empty output schema. The matching physical nodes live
//! in [`super::physical`].
//!
//! [`LogicalPlan::Extension`]: datafusion::logical_expr::LogicalPlan::Extension

use std::{
    cmp::Ordering,
    hash::{Hash, Hasher},
    sync::{Arc, OnceLock},
};

use arrow::datatypes::{DataType, Field, Schema};
use datafusion::{
    common::{DFSchema, DFSchemaRef, TableReference},
    error::Result,
    logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore},
    sql::sqlparser::ast::{AlterTableOperation, ObjectName},
};


/// Shared empty schema returned by beacon's side-effecting statement nodes,
/// which produce no rows. `schema()` must return a reference, so the schema is
/// stored once rather than rebuilt per node.
fn empty_schema() -> &'static DFSchemaRef {
    static EMPTY: OnceLock<DFSchemaRef> = OnceLock::new();
    EMPTY.get_or_init(|| Arc::new(DFSchema::empty()))
}

/// The `count: UInt64` schema produced by row-mutating physical execs (INSERT,
/// CTAS), matching DataFusion's DML output schema.
pub(crate) fn count_arrow_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new(
        "count",
        DataType::UInt64,
        false,
    )]))
}

/// Wraps a payload that lacks `PartialOrd`/`Hash` (the sqlparser `ALTER TABLE`
/// AST) so it can live inside a [`UserDefinedLogicalNodeCore`], which requires
/// `Eq + PartialOrd + Hash`. Ordering, equality, and hashing use only the stable
/// string `key`.
#[derive(Debug, Clone)]
pub(crate) struct Keyed<T> {
    key: String,
    pub(crate) payload: T,
}

impl<T> Keyed<T> {
    pub(crate) fn new(key: String, payload: T) -> Self {
        Self { key, payload }
    }
}

impl<T> PartialEq for Keyed<T> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}
impl<T> Eq for Keyed<T> {}
impl<T> PartialOrd for Keyed<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<T> Ord for Keyed<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key.cmp(&other.key)
    }
}
impl<T> Hash for Keyed<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.key.hash(state);
    }
}

/// The `name` + `operations` of an `ALTER TABLE`, carried as an opaque payload
/// (sqlparser AST does not implement the ordering/hashing the node trait needs).
#[derive(Debug, Clone)]
pub(crate) struct AlterTableSpec {
    pub(crate) name: ObjectName,
    pub(crate) operations: Vec<AlterTableOperation>,
}

/// Logical node for `CREATE MATERIALIZED VIEW <name> AS <query>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CreateMaterializedViewNode {
    pub(crate) view_name: String,
    pub(crate) query_sql: String,
}

impl CreateMaterializedViewNode {
    pub(crate) fn new(view_name: String, query_sql: String) -> Self {
        Self {
            view_name,
            query_sql,
        }
    }
}

impl UserDefinedLogicalNodeCore for CreateMaterializedViewNode {
    fn name(&self) -> &str {
        "CreateMaterializedView"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CreateMaterializedView: name={}", self.view_name)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        _inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        Ok(Self {
            view_name: self.view_name.clone(),
            query_sql: self.query_sql.clone(),
        })
    }
}

/// Logical node for `REFRESH [TABLE] <name>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct RefreshNode {
    pub(crate) name: String,
}

impl RefreshNode {
    pub(crate) fn new(name: String) -> Self {
        Self { name }
    }
}

impl UserDefinedLogicalNodeCore for RefreshNode {
    fn name(&self) -> &str {
        "Refresh"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Refresh: name={}", self.name)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        _inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
        })
    }
}

/// Arrow schema produced by `SHOW CRAWLERS`.
pub(crate) fn show_crawlers_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("target_prefix", DataType::Utf8, false),
                Field::new("format_filter", DataType::Utf8, true),
                Field::new("detect_partitions", DataType::Boolean, false),
                Field::new("schedule_secs", DataType::UInt64, true),
                Field::new("event_driven", DataType::Boolean, false),
                Field::new("table_naming", DataType::Utf8, false),
                // JSON object: the per-crawler format options forwarded into every
                // discovered table's `OPTIONS`.
                Field::new("options", DataType::Utf8, false),
            ]))
        })
        .clone()
}

/// Arrow schema produced by `RUN CRAWLER`: the crawl report, one row.
///
/// The list-valued fields are JSON arrays rather than Arrow lists — they are
/// reported for a human or an API response, never joined against.
pub(crate) fn run_crawler_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("crawler", DataType::Utf8, false),
                Field::new("discovered", DataType::UInt64, false),
                Field::new("created", DataType::Utf8, false),
                Field::new("updated", DataType::Utf8, false),
                Field::new("skipped", DataType::Utf8, false),
                // JSON array of `[name, error]` pairs.
                Field::new("failed", DataType::Utf8, false),
                Field::new("skipped_files", DataType::UInt64, false),
            ]))
        })
        .clone()
}

fn run_crawler_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(run_crawler_arrow_schema().as_ref().clone())
                .expect("RUN CRAWLER schema is valid"),
        )
    })
}

fn show_crawlers_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(show_crawlers_arrow_schema().as_ref().clone())
                .expect("SHOW CRAWLERS schema is valid"),
        )
    })
}

/// Logical node for `CREATE CRAWLER <name> [ON '<prefix>'] [WITH (...)]`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CreateCrawlerNode {
    pub(crate) name: String,
    pub(crate) target_prefix: Option<String>,
    /// Options as a sorted `(key, value)` list (the node trait needs `Ord`/`Hash`,
    /// which `HashMap` is not).
    pub(crate) options: Vec<(String, String)>,
    /// `CREATE OR REPLACE CRAWLER`.
    pub(crate) or_replace: bool,
}

impl CreateCrawlerNode {
    pub(crate) fn new(
        name: String,
        target_prefix: Option<String>,
        mut options: Vec<(String, String)>,
        or_replace: bool,
    ) -> Self {
        options.sort();
        Self {
            name,
            target_prefix,
            options,
            or_replace,
        }
    }
}

impl UserDefinedLogicalNodeCore for CreateCrawlerNode {
    fn name(&self) -> &str {
        "CreateCrawler"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CreateCrawler: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            target_prefix: self.target_prefix.clone(),
            options: self.options.clone(),
            or_replace: self.or_replace,
        })
    }
}

/// Logical node for `RUN CRAWLER <name>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct RunCrawlerNode {
    pub(crate) name: String,
}

impl RunCrawlerNode {
    pub(crate) fn new(name: String) -> Self {
        Self { name }
    }
}

impl UserDefinedLogicalNodeCore for RunCrawlerNode {
    fn name(&self) -> &str {
        "RunCrawler"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        run_crawler_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "RunCrawler: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
        })
    }
}

/// The report `ANALYZE FILES` returns: one row for each table with a requested refresh.
pub(crate) fn analyze_files_arrow_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("table", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
    ]))
}

fn analyze_files_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(analyze_files_arrow_schema().as_ref().clone())
                .expect("ANALYZE FILES schema is valid"),
        )
    })
}

/// Logical node for `ANALYZE FILES [<table>]`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct AnalyzeFilesNode {
    /// The table to refresh. `None` refreshes each table with statistics.
    pub(crate) table: Option<String>,
}

impl AnalyzeFilesNode {
    pub(crate) fn new(table: Option<String>) -> Self {
        Self { table }
    }
}

impl UserDefinedLogicalNodeCore for AnalyzeFilesNode {
    fn name(&self) -> &str {
        "AnalyzeFiles"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        analyze_files_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "AnalyzeFiles: table={:?}", self.table)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            table: self.table.clone(),
        })
    }
}

/// Logical node for `DROP CRAWLER <name>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct DropCrawlerNode {
    pub(crate) name: String,
}

impl DropCrawlerNode {
    pub(crate) fn new(name: String) -> Self {
        Self { name }
    }
}

impl UserDefinedLogicalNodeCore for DropCrawlerNode {
    fn name(&self) -> &str {
        "DropCrawler"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DropCrawler: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
        })
    }
}

/// Logical node for `ATTACH '<url>' AS <name>` — mounts a remote Beacon as a catalog.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct AttachNode {
    pub(crate) name: String,
    pub(crate) url: String,
    pub(crate) credential: beacon_remote::RemoteCredential,
    /// Name of a `TYPE BEACON` secret to authenticate with, resolved at execution. Mutually
    /// exclusive with an inline `credential`.
    pub(crate) secret: Option<String>,
    pub(crate) tls: bool,
}

impl AttachNode {
    pub(crate) fn new(
        name: String,
        url: String,
        credential: beacon_remote::RemoteCredential,
        secret: Option<String>,
        tls: bool,
    ) -> Self {
        Self {
            name,
            url,
            credential,
            secret,
            tls,
        }
    }
}

impl UserDefinedLogicalNodeCore for AttachNode {
    fn name(&self) -> &str {
        "Attach"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // The token is a credential — never print it.
        write!(f, "Attach: name={} url={}", self.name, self.url)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            url: self.url.clone(),
            credential: self.credential.clone(),
            secret: self.secret.clone(),
            tls: self.tls,
        })
    }
}

/// Logical node for `INSTALL <name> FROM '<source>'`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct InstallPluginNode {
    pub(crate) name: String,
    pub(crate) source: String,
    /// The plugins directory of the runtime. `None` when plugins are disabled.
    pub(crate) plugins_dir: Option<std::path::PathBuf>,
}

impl UserDefinedLogicalNodeCore for InstallPluginNode {
    fn name(&self) -> &str {
        "InstallPlugin"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "InstallPlugin: name={} source={}",
            self.name, self.source
        )
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            source: self.source.clone(),
            plugins_dir: self.plugins_dir.clone(),
        })
    }
}

/// Logical node for `UNINSTALL <name>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct UninstallPluginNode {
    pub(crate) name: String,
    /// The plugins directory of the runtime. `None` when plugins are disabled.
    pub(crate) plugins_dir: Option<std::path::PathBuf>,
}

impl UserDefinedLogicalNodeCore for UninstallPluginNode {
    fn name(&self) -> &str {
        "UninstallPlugin"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "UninstallPlugin: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            plugins_dir: self.plugins_dir.clone(),
        })
    }
}

/// Logical node for `DETACH <name>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct DetachNode {
    pub(crate) name: String,
}

impl DetachNode {
    pub(crate) fn new(name: String) -> Self {
        Self { name }
    }
}

impl UserDefinedLogicalNodeCore for DetachNode {
    fn name(&self) -> &str {
        "Detach"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Detach: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
        })
    }
}

/// Logical node for `CREATE SECRET <name> (...)` — registers object-store credentials.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CreateSecretNode {
    pub(crate) name: String,
    pub(crate) secret_type: beacon_datafusion_ext::secrets::SecretType,
    pub(crate) scope: String,
    /// `object_store` config keys → values, sorted (so the node hashes/compares deterministically).
    /// Credentials, so never rendered in `fmt_for_explain`.
    pub(crate) options: Vec<(String, String)>,
    pub(crate) persistent: bool,
}

impl CreateSecretNode {
    pub(crate) fn new(
        name: String,
        secret_type: beacon_datafusion_ext::secrets::SecretType,
        scope: String,
        options: Vec<(String, String)>,
        persistent: bool,
    ) -> Self {
        Self {
            name,
            secret_type,
            scope,
            options,
            persistent,
        }
    }
}

impl UserDefinedLogicalNodeCore for CreateSecretNode {
    fn name(&self) -> &str {
        "CreateSecret"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // Credential values are never printed — only the name, type, scope, and persistence.
        write!(
            f,
            "CreateSecret: name={} type={} scope={} persistent={}",
            self.name,
            self.secret_type.as_str(),
            self.scope,
            self.persistent
        )
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            secret_type: self.secret_type,
            scope: self.scope.clone(),
            options: self.options.clone(),
            persistent: self.persistent,
        })
    }
}

/// Logical node for `DROP SECRET [IF EXISTS] <name>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct DropSecretNode {
    pub(crate) name: String,
    pub(crate) if_exists: bool,
}

impl DropSecretNode {
    pub(crate) fn new(name: String, if_exists: bool) -> Self {
        Self { name, if_exists }
    }
}

impl UserDefinedLogicalNodeCore for DropSecretNode {
    fn name(&self) -> &str {
        "DropSecret"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DropSecret: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            if_exists: self.if_exists,
        })
    }
}

/// Logical node for `SHOW SECRETS` — produces one row per secret (no credential values).
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct ShowSecretsNode;

impl UserDefinedLogicalNodeCore for ShowSecretsNode {
    fn name(&self) -> &str {
        "ShowSecrets"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        show_secrets_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ShowSecrets")
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self)
    }
}

/// Arrow schema produced by `SHOW SECRETS` — the option *keys* only, never values.
pub(crate) fn show_secrets_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("type", DataType::Utf8, false),
                Field::new("scope", DataType::Utf8, false),
                // Comma-separated option keys (e.g. "access_key_id,region"); values are secret.
                Field::new("option_keys", DataType::Utf8, false),
                Field::new("persistent", DataType::Boolean, false),
            ]))
        })
        .clone()
}

fn show_secrets_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(show_secrets_arrow_schema().as_ref().clone())
                .expect("SHOW SECRETS schema is valid"),
        )
    })
}

/// Logical node for `SHOW CRAWLERS`. Unlike the other crawler nodes it produces
/// rows, so it carries the listing schema.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct ShowCrawlersNode;

impl UserDefinedLogicalNodeCore for ShowCrawlersNode {
    fn name(&self) -> &str {
        "ShowCrawlers"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        show_crawlers_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ShowCrawlers")
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self)
    }
}

/// Arrow schema produced by `SHOW INDEXES`.
pub(crate) fn show_indexes_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("index_name", DataType::Utf8, false),
                Field::new("columns", DataType::Utf8, false),
            ]))
        })
        .clone()
}

fn show_indexes_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(show_indexes_arrow_schema().as_ref().clone())
                .expect("SHOW INDEXES schema is valid"),
        )
    })
}

/// Logical node for `CREATE INDEX [<name>] ON <table> (<column>) [USING <type>]`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CreateIndexNode {
    pub(crate) table: String,
    pub(crate) column: String,
    pub(crate) name: Option<String>,
    pub(crate) using: Option<String>,
}

impl UserDefinedLogicalNodeCore for CreateIndexNode {
    fn name(&self) -> &str {
        "CreateIndex"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CreateIndex: table={} column={}", self.table, self.column)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            table: self.table.clone(),
            column: self.column.clone(),
            name: self.name.clone(),
            using: self.using.clone(),
        })
    }
}

/// Logical node for `DROP INDEX <name> ON <table>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct DropIndexNode {
    pub(crate) table: String,
    pub(crate) name: String,
}

impl UserDefinedLogicalNodeCore for DropIndexNode {
    fn name(&self) -> &str {
        "DropIndex"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "DropIndex: table={} name={}", self.table, self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            table: self.table.clone(),
            name: self.name.clone(),
        })
    }
}

/// Logical node for `SHOW INDEXES ON <table>`. Produces rows, so it carries the
/// listing schema.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct ShowIndexesNode {
    pub(crate) table: String,
}

impl UserDefinedLogicalNodeCore for ShowIndexesNode {
    fn name(&self) -> &str {
        "ShowIndexes"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        show_indexes_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ShowIndexes: table={}", self.table)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            table: self.table.clone(),
        })
    }
}

fn count_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(count_arrow_schema().as_ref().clone())
                .expect("count schema is valid"),
        )
    })
}

/// Logical node for `CREATE TABLE` and `CREATE TABLE AS SELECT`. It replaces
/// DataFusion's DDL node, which has no field for the statement text.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CreateManagedTableNode {
    pub(crate) name: TableReference,
    pub(crate) if_not_exists: bool,
    /// Set at lowering, so an input that the optimizer empties stays a CTAS.
    pub(crate) is_ctas: bool,
    pub(crate) input: LogicalPlan,
    /// The `CREATE TABLE` statement, stored with the table.
    pub(crate) definition: Option<String>,
}

impl UserDefinedLogicalNodeCore for CreateManagedTableNode {
    fn name(&self) -> &str {
        "CreateManagedTable"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        // CTAS returns the inserted-row count, like `CreateTableExec`.
        if self.is_ctas {
            count_df_schema()
        } else {
            empty_schema()
        }
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CreateManagedTable: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
            if_not_exists: self.if_not_exists,
            is_ctas: self.is_ctas,
            input: inputs.swap_remove(0),
            definition: self.definition.clone(),
        })
    }
}

/// Arrow schema produced by `SHOW CREATE TABLE`. The columns match the
/// DataFusion statement that it replaces.
pub(crate) fn show_create_table_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("table_catalog", DataType::Utf8, false),
                Field::new("table_schema", DataType::Utf8, false),
                Field::new("table_name", DataType::Utf8, false),
                Field::new("definition", DataType::Utf8, true),
            ]))
        })
        .clone()
}

fn show_create_table_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(show_create_table_arrow_schema().as_ref().clone())
                .expect("SHOW CREATE TABLE schema is valid"),
        )
    })
}

/// Logical node for `SHOW CREATE TABLE <table>` and `SHOW CREATE VIEW <view>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct ShowCreateTableNode {
    pub(crate) table: TableReference,
}

impl UserDefinedLogicalNodeCore for ShowCreateTableNode {
    fn name(&self) -> &str {
        "ShowCreateTable"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        show_create_table_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ShowCreateTable: table={}", self.table)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            table: self.table.clone(),
        })
    }
}

/// Arrow schema produced by `DESCRIBE`. The columns match the DataFusion
/// statement that it replaces.
pub(crate) fn describe_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| Arc::new(LogicalPlan::describe_schema()))
        .clone()
}

fn describe_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(describe_arrow_schema().as_ref().clone())
                .expect("DESCRIBE schema is valid"),
        )
    })
}

/// One output row of `DESCRIBE`: a column of the described read.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct DescribeColumn {
    pub(crate) name: String,
    pub(crate) data_type: String,
    pub(crate) nullable: bool,
}

/// Logical node for `DESCRIBE <table>` and `DESCRIBE <query>`.
///
/// The described read is the input, so a plan validator finds its table scans
/// and checks them as it checks a `SELECT`. The node does not run the input.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct DescribeNode {
    /// The read that the statement describes.
    pub(crate) input: LogicalPlan,
    /// The columns of the input, set at lowering.
    pub(crate) columns: Vec<DescribeColumn>,
}

impl DescribeNode {
    /// A node that describes the output columns of `input`.
    pub(crate) fn new(input: LogicalPlan) -> Self {
        let columns = input
            .schema()
            .fields()
            .iter()
            .map(|field| DescribeColumn {
                name: field.name().clone(),
                data_type: field.data_type().to_string(),
                nullable: field.is_nullable(),
            })
            .collect();
        Self { input, columns }
    }
}

impl UserDefinedLogicalNodeCore for DescribeNode {
    fn name(&self) -> &str {
        "Describe"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        describe_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "Describe")
    }
    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if inputs.len() != 1 {
            return Err(datafusion::error::DataFusionError::Internal(
                "DESCRIBE takes exactly one input".to_string(),
            ));
        }
        Ok(Self {
            input: inputs.swap_remove(0),
            columns: self.columns.clone(),
        })
    }
}

/// Logical node for `CREATE [OR REPLACE] FUNCTION`. It holds the statement
/// text, which the physical node plans and stores.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CreateFunctionNode {
    pub(crate) definition: String,
}

impl UserDefinedLogicalNodeCore for CreateFunctionNode {
    fn name(&self) -> &str {
        "CreateFunction"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CreateFunction: {}", self.definition)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            definition: self.definition.clone(),
        })
    }
}

/// Arrow schema produced by `SHOW CREATE FUNCTION`.
pub(crate) fn show_create_function_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("function_name", DataType::Utf8, false),
                Field::new("definition", DataType::Utf8, false),
            ]))
        })
        .clone()
}

fn show_create_function_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(show_create_function_arrow_schema().as_ref().clone())
                .expect("SHOW CREATE FUNCTION schema is valid"),
        )
    })
}

/// Logical node for `SHOW CREATE FUNCTION <name>`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct ShowCreateFunctionNode {
    pub(crate) name: String,
}

impl UserDefinedLogicalNodeCore for ShowCreateFunctionNode {
    fn name(&self) -> &str {
        "ShowCreateFunction"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        show_create_function_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ShowCreateFunction: name={}", self.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            name: self.name.clone(),
        })
    }
}

/// The report `COMPACT TABLE` returns.
pub(crate) fn compact_table_arrow_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            Arc::new(Schema::new(vec![
                Field::new("fragments_removed", DataType::UInt64, false),
                Field::new("fragments_added", DataType::UInt64, false),
                Field::new("files_removed", DataType::UInt64, false),
                Field::new("files_added", DataType::UInt64, false),
                Field::new("versions_removed", DataType::UInt64, false),
                Field::new("bytes_removed", DataType::UInt64, false),
            ]))
        })
        .clone()
}

fn compact_table_df_schema() -> &'static DFSchemaRef {
    static SCHEMA: OnceLock<DFSchemaRef> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Arc::new(
            DFSchema::try_from(compact_table_arrow_schema().as_ref().clone())
                .expect("COMPACT TABLE schema is valid"),
        )
    })
}

/// Logical node for `COMPACT TABLE <table> [WITH (...)]`. Produces the
/// compaction report, so it carries that schema.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CompactTableNode {
    pub(crate) table: String,
    /// Options as a sorted `(key, value)` list (the node trait needs `Ord`/`Hash`,
    /// which `HashMap` is not).
    pub(crate) options: Vec<(String, String)>,
}

impl CompactTableNode {
    pub(crate) fn new(table: String, mut options: Vec<(String, String)>) -> Self {
        options.sort();
        Self { table, options }
    }
}

impl UserDefinedLogicalNodeCore for CompactTableNode {
    fn name(&self) -> &str {
        "CompactTable"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        compact_table_df_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CompactTable: table={}", self.table)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            table: self.table.clone(),
            options: self.options.clone(),
        })
    }
}

/// A native row mutation, derived best-effort at lowering time. When present and
/// the target is a Lance table, it is applied via Lance's native `delete`/update
/// (deletion vectors / fragment rewrite) instead of the copy-on-write `input`.
/// Iceberg always uses the copy-on-write `input`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) enum Mutation {
    /// `DELETE FROM t [WHERE predicate]`; `None` predicate deletes every row.
    Delete { predicate: Option<String> },
    /// `UPDATE t SET <assignments> [WHERE predicate]`, assignments as
    /// `(column, value_sql)`.
    Update {
        predicate: Option<String>,
        assignments: Vec<(String, String)>,
    },
}

/// Logical node for the copy-on-write replacement that backs `DELETE` and
/// `UPDATE`: `input` computes the table's full post-mutation contents, which
/// atomically replace the table's data files (used for Iceberg, and as the
/// fallback when no native [`Mutation`] could be derived). Produces no rows.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct ReplaceTableContentsNode {
    pub(crate) table: TableReference,
    pub(crate) input: LogicalPlan,
    /// Native mutation spec; `None` means copy-on-write only.
    pub(crate) mutation: Option<Mutation>,
}

impl UserDefinedLogicalNodeCore for ReplaceTableContentsNode {
    fn name(&self) -> &str {
        "ReplaceTableContents"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "ReplaceTableContents: table={}", self.table)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            table: self.table.clone(),
            input: inputs.swap_remove(0),
            mutation: self.mutation.clone(),
        })
    }
}

/// Logical node for `ALTER TABLE <name> <operations>`. DataFusion cannot plan
/// `ALTER TABLE`, so it is lowered straight from the parsed AST.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct AlterTableNode {
    pub(crate) spec: Keyed<AlterTableSpec>,
}

impl UserDefinedLogicalNodeCore for AlterTableNode {
    fn name(&self) -> &str {
        "AlterTable"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "AlterTable: name={}", self.spec.payload.name)
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            spec: self.spec.clone(),
        })
    }
}

/// The object a `COMMENT ON` statement targets.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) enum CommentTarget {
    Table(TableReference),
    Column {
        table: TableReference,
        column: String,
    },
    Function(String),
}

/// Logical node for `COMMENT ON TABLE | COLUMN | FUNCTION <name> IS '<text>' | NULL`.
#[derive(Debug, PartialEq, Eq, PartialOrd, Hash)]
pub(crate) struct CommentOnNode {
    pub(crate) target: CommentTarget,
    /// The new comment, or `None` to remove it.
    pub(crate) comment: Option<String>,
    pub(crate) if_exists: bool,
}

impl UserDefinedLogicalNodeCore for CommentOnNode {
    fn name(&self) -> &str {
        "CommentOn"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }
    fn schema(&self) -> &DFSchemaRef {
        empty_schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match &self.target {
            CommentTarget::Table(table) => write!(f, "CommentOn: table={table}"),
            CommentTarget::Column { table, column } => {
                write!(f, "CommentOn: table={table} column={column}")
            }
            CommentTarget::Function(name) => write!(f, "CommentOn: function={name}"),
        }
    }
    fn with_exprs_and_inputs(&self, _exprs: Vec<Expr>, _inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Self {
            target: self.target.clone(),
            comment: self.comment.clone(),
            if_exists: self.if_exists,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::Extension;

    /// Wrapping a node in `LogicalPlan::Extension` and displaying the plan
    /// exercises `fmt_for_explain`; this is what `EXPLAIN` would render once the
    /// statement reaches the logical-plan layer.
    #[test]
    fn create_materialized_view_node_explains() {
        let node = CreateMaterializedViewNode::new("mv1".to_string(), "SELECT 1".to_string());
        assert_eq!(node.name(), "CreateMaterializedView");
        assert!(node.inputs().is_empty());
        assert_eq!(node.schema().fields().len(), 0);

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });
        let display = format!("{}", plan.display_indent());
        assert!(
            display.contains("CreateMaterializedView: name=mv1"),
            "unexpected explain output: {display}"
        );
    }

    #[test]
    fn refresh_node_explains() {
        let node = RefreshNode::new("my_table".to_string());
        assert_eq!(node.name(), "Refresh");
        assert!(node.inputs().is_empty());
        assert_eq!(node.schema().fields().len(), 0);

        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });
        let display = format!("{}", plan.display_indent());
        assert!(
            display.contains("Refresh: name=my_table"),
            "unexpected explain output: {display}"
        );
    }
}
