//! Tests of nd plugin tables, through the FFI export and import.

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlanProperties, Partitioning, PlanProperties,
    SendableRecordBatchStream,
};

use async_trait::async_trait;
use beacon_datafusion_ext::nd::encoding::{
    encode_nd_array, encode_nd_record_batch, encoded_schema, nd_encoded_field,
};
use beacon_datafusion_ext::nd::{Dimension, Dimensions, GridMode, NdArrowArray, NdRecordBatch};
use beacon_nd_execution::{NdFilterPushdown, NdProjectionPushdown};
use beacon_plugin_sdk::datafusion_ffi::util::FFI_Result;
use beacon_plugin_sdk::table_type::{TableType, export_table_types};
use datafusion::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::catalog::{Session, TableProvider, TableProviderFactory};
use datafusion::common::Statistics;
use datafusion::common::stats::Precision;
use datafusion::datasource::{MemTable, TableType as DfTableType};
use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::object_store::DefaultObjectStoreRegistry;
use datafusion::logical_expr::{CreateExternalTable, Expr, TableProviderFilterPushDown, col, lit};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::nd::{TableKind, detect_kind, nd_plan};
use crate::tests::command;
use crate::{InstalledTableTypes, PluginHostInfo, create_plugin_table, import_table_types};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::expressions::lit as physical_lit;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::ensure_requirements::EnsureRequirements;
use datafusion::physical_plan::displayable;
use datafusion::physical_plan::filter::FilterExec;

/// What the plugin side saw in each `scan` call.
#[derive(Debug, Default)]
struct Probe {
    limits: Mutex<Vec<Option<usize>>>,
    projections: Mutex<Vec<Option<Vec<usize>>>>,
    filters: Mutex<Vec<usize>>,
    /// Set by a test: the plugin table then has one more column.
    grown: AtomicBool,
}

fn logical() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("lat", DataType::Float64, true),
        Field::new("lon", DataType::Float64, true),
        Field::new("temp", DataType::Int64, true),
        Field::new("station", DataType::Utf8, true),
    ]))
}

/// One nd batch on the grid `lat=2` x `lon=3`, with a rank-0 `station`.
fn grid_batch() -> RecordBatch {
    let lat = Dimension::new("lat", 2);
    let lon = Dimension::new("lon", 3);
    let grid = Dimensions::try_new(vec![lat.clone(), lon.clone()]).unwrap();
    let column = |values: ArrayRef, dims: Dimensions| NdArrowArray::try_new(values, dims).unwrap();
    let columns = vec![
        column(
            Arc::new(Float64Array::from(vec![10.0, 20.0])),
            Dimensions::try_new(vec![lat]).unwrap(),
        ),
        column(
            Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0])),
            Dimensions::try_new(vec![lon]).unwrap(),
        ),
        column(
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
            grid.clone(),
        ),
        column(
            Arc::new(StringArray::from(vec!["S1"])),
            Dimensions::scalar(),
        ),
    ];
    let batch = NdRecordBatch::try_new(logical(), columns, grid).unwrap();
    encode_nd_record_batch(&batch).unwrap()
}

#[derive(Debug)]
struct NdProbeTable {
    inner: MemTable,
    /// The table after `Probe::grown`: one more column in front, and no batch.
    grown: MemTable,
    answer: TableProviderFilterPushDown,
    lying: bool,
    wide_batches: bool,
    probe: Arc<Probe>,
}

#[async_trait]
impl TableProvider for NdProbeTable {
    fn schema(&self) -> SchemaRef {
        if self.probe.grown.load(Ordering::Acquire) {
            return self.grown.schema();
        }
        self.inner.schema()
    }

    fn table_type(&self) -> DfTableType {
        DfTableType::Base
    }

    fn statistics(&self) -> Option<Statistics> {
        let mut statistics = Statistics::new_unknown(&self.inner.schema());
        statistics.num_rows = Precision::Exact(1);
        Some(statistics)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![self.answer.clone(); filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.probe.limits.lock().unwrap().push(limit);
        self.probe
            .projections
            .lock()
            .unwrap()
            .push(projection.cloned());
        self.probe.filters.lock().unwrap().push(filters.len());
        if self.probe.grown.load(Ordering::Acquire) {
            return self.grown.scan(state, projection, &[], None).await;
        }
        if self.wide_batches {
            let claimed = self.inner.scan(state, projection, &[], None).await?;
            let inner = self.inner.scan(state, None, &[], None).await?;
            return Ok(Arc::new(WideBatchExec::new(claimed.schema(), inner)));
        }
        let projection = if self.lying { None } else { projection };
        self.inner.scan(state, projection, &[], None).await
    }
}

/// A plan that reports the schema `claimed`, and returns the batches of `inner` unchanged.
#[derive(Debug)]
struct WideBatchExec {
    inner: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl WideBatchExec {
    fn new(claimed: SchemaRef, inner: Arc<dyn ExecutionPlan>) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(claimed),
            Partitioning::UnknownPartitioning(1),
            inner.pipeline_behavior(),
            inner.boundedness(),
        ));
        Self { inner, properties }
    }
}

impl DisplayAs for WideBatchExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WideBatchExec")
    }
}

impl ExecutionPlan for WideBatchExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "WideBatchExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self.inner.execute(partition, context)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

/// Makes the `ndprobe` tables: `batches` copies of [`grid_batch`].
#[derive(Debug, Clone)]
struct NdProbeFactory {
    batches: usize,
    answer: TableProviderFilterPushDown,
    mixed: bool,
    lying: bool,
    wide_batches: bool,
    two_grids: bool,
    probe: Arc<Probe>,
}

impl NdProbeFactory {
    fn new(batches: usize) -> Self {
        Self {
            batches,
            answer: TableProviderFilterPushDown::Inexact,
            mixed: false,
            lying: false,
            wide_batches: false,
            two_grids: false,
            probe: Arc::new(Probe::default()),
        }
    }

    /// The answer of the plugin table to each filter.
    fn answer(mut self, answer: TableProviderFilterPushDown) -> Self {
        self.answer = answer;
        self
    }

    /// Makes `station` a flat column.
    fn mixed(mut self) -> Self {
        self.mixed = true;
        self
    }

    /// Makes `scan` ignore the projection.
    fn lying(mut self) -> Self {
        self.lying = true;
        self
    }

    /// Makes the plan report the projection, and its batches hold all columns.
    fn wide_batches(mut self) -> Self {
        self.wide_batches = true;
        self
    }

    /// Makes each batch a `profile_batch`, with two columns that have no common grid.
    fn two_grids(mut self) -> Self {
        self.two_grids = true;
        self
    }
}

#[async_trait]
impl TableProviderFactory for NdProbeFactory {
    async fn create(
        &self,
        _state: &dyn Session,
        _cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        let batch = if self.two_grids {
            profile_batch()
        } else {
            grid_batch()
        };
        let batches = vec![batch; self.batches];
        let mut schema = match batches.first() {
            Some(batch) => batch.schema(),
            None => Arc::new(encoded_schema(&logical())),
        };
        if self.mixed {
            let mut fields = schema.fields().to_vec();
            fields[3] = Arc::new(Field::new("station", DataType::Utf8, true));
            schema = Arc::new(Schema::new(fields));
        }
        let partitions = if self.mixed { vec![] } else { batches };
        let mut grown = vec![Arc::new(nd_encoded_field("extra", &DataType::Int64))];
        grown.extend(schema.fields().iter().cloned());
        Ok(Arc::new(NdProbeTable {
            inner: MemTable::try_new(schema, vec![partitions])?,
            grown: MemTable::try_new(Arc::new(Schema::new(grown)), vec![vec![]])?,
            answer: self.answer.clone(),
            lying: self.lying,
            wide_batches: self.wide_batches,
            probe: Arc::clone(&self.probe),
        }))
    }
}

thread_local! {
    // `export_table_types` takes a plain function, so the factory travels through here.
    static NEXT: RefCell<Option<NdProbeFactory>> = const { RefCell::new(None) };
}

fn make_types() -> Vec<TableType> {
    let factory = NEXT.with(|next| next.borrow_mut().take()).unwrap();
    vec![TableType::new("ndprobe", Arc::new(factory))]
}

/// A session with the nd optimizer rules and the `ndprobe` type of `factory`.
fn nd_context(factory: NdProbeFactory) -> (Arc<SessionContext>, Arc<InstalledTableTypes>) {
    let info = PluginHostInfo {
        runtime: tokio::runtime::Handle::current(),
        datasets_url: None,
        datasets_base_url: None,
    };
    let host = info.ffi_host(Arc::new(DefaultObjectStoreRegistry::new()));
    NEXT.with(|next| *next.borrow_mut() = Some(factory));
    let FFI_Result::Ok(ffi) = export_table_types(make_types, host) else {
        panic!("export failed");
    };
    let installed = Arc::new(InstalledTableTypes::default());
    installed.insert("p", import_table_types(ffi.into_iter().collect()).unwrap());
    let state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_extension(installed.clone()))
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(NdFilterPushdown::new()))
        .with_physical_optimizer_rule(Arc::new(NdProjectionPushdown::new()))
        .build();
    (Arc::new(SessionContext::new_with_state(state)), installed)
}

async fn try_nd_table(
    factory: NdProbeFactory,
) -> anyhow::Result<(Arc<SessionContext>, Arc<dyn TableProvider>)> {
    let (ctx, installed) = nd_context(factory);
    let cmd = command(
        &ctx,
        "CREATE EXTERNAL TABLE t STORED AS ndprobe LOCATION 'x'",
    )
    .await;
    let table = create_plugin_table(&ctx.state(), &installed, &cmd)
        .await?
        .unwrap();
    Ok((ctx, table))
}

async fn nd_table(factory: NdProbeFactory) -> Arc<dyn TableProvider> {
    try_nd_table(factory).await.unwrap().1
}

/// A session with the table `t` of `factory`.
async fn nd_session(factory: NdProbeFactory) -> Arc<SessionContext> {
    let (ctx, table) = try_nd_table(factory).await.unwrap();
    ctx.register_table("t", table).unwrap();
    ctx
}

/// The rows of `sql`, each as its values with `,` between them.
async fn sql_rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let values: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| array_value_to_string(column, row).unwrap())
                .collect();
            rows.push(values.join(","));
        }
    }
    rows
}

#[tokio::test(flavor = "multi_thread")]
async fn an_nd_table_shows_the_element_types() {
    let table = nd_table(NdProbeFactory::new(1)).await;
    let schema = table.schema();
    let types: Vec<_> = schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type().clone()))
        .collect();
    assert_eq!(
        types,
        vec![
            ("lat", DataType::Float64),
            ("lon", DataType::Float64),
            ("temp", DataType::Int64),
            ("station", DataType::Utf8),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mixed_schema_fails_at_create() {
    let error = try_nd_table(NdProbeFactory::new(1).mixed())
        .await
        .map(|_| ())
        .unwrap_err()
        .to_string();
    assert!(error.contains("station"), "{error}");
    assert!(error.contains("beacon.nd"), "{error}");
}

#[test]
fn an_empty_schema_is_flat() {
    assert!(matches!(
        detect_kind("t", &Schema::empty(), &HashMap::new()).unwrap(),
        TableKind::Flat
    ));
}

#[test]
fn a_flat_schema_is_flat() {
    assert!(matches!(
        detect_kind("t", &logical(), &HashMap::new()).unwrap(),
        TableKind::Flat
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_select_broadcasts_the_grid() {
    let ctx = nd_session(NdProbeFactory::new(1)).await;
    let rows = sql_rows(&ctx, "SELECT lat, lon, temp, station FROM t ORDER BY temp").await;
    assert_eq!(rows.len(), 6);
    assert_eq!(rows[0], "10.0,1.0,1,S1");
    assert_eq!(rows[5], "20.0,3.0,6,S1");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reordered_projection_keeps_the_values() {
    let ctx = nd_session(NdProbeFactory::new(1)).await;
    let rows = sql_rows(&ctx, "SELECT temp, lat FROM t ORDER BY temp").await;
    assert_eq!(rows[3], "4,20.0");
}

#[tokio::test(flavor = "multi_thread")]
async fn filters_give_the_rows_of_a_filter_after_the_broadcast() {
    let factory = NdProbeFactory::new(1).answer(TableProviderFilterPushDown::Exact);
    let ctx = nd_session(factory).await;
    assert_eq!(
        sql_rows(&ctx, "SELECT temp FROM t WHERE lat = 20.0 ORDER BY temp").await,
        ["4", "5", "6"]
    );
    assert_eq!(
        sql_rows(&ctx, "SELECT temp FROM t WHERE station = 'S1'")
            .await
            .len(),
        6
    );
    assert!(
        sql_rows(&ctx, "SELECT temp FROM t WHERE station = 'no'")
            .await
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_exact_answer_becomes_inexact() {
    let factory = NdProbeFactory::new(1).answer(TableProviderFilterPushDown::Exact);
    let table = nd_table(factory).await;
    let filter = col("lat").eq(lit(20.0));
    assert_eq!(
        table.supports_filters_pushdown(&[&filter]).unwrap(),
        vec![TableProviderFilterPushDown::Inexact]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_plugin_gets_the_filters_and_no_limit() {
    let factory = NdProbeFactory::new(2);
    let probe = Arc::clone(&factory.probe);
    let ctx = nd_session(factory).await;
    let rows = sql_rows(&ctx, "SELECT temp FROM t WHERE lat = 20.0 LIMIT 5").await;
    assert_eq!(rows.len(), 5);
    assert_eq!(*probe.limits.lock().unwrap(), vec![None]);
    assert_eq!(*probe.filters.lock().unwrap(), vec![1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_limit_without_a_filter_does_not_reach_the_plugin() {
    let factory = NdProbeFactory::new(2);
    let probe = Arc::clone(&factory.probe);
    let ctx = nd_session(factory).await;
    assert_eq!(sql_rows(&ctx, "SELECT temp FROM t LIMIT 8").await.len(), 8);
    assert_eq!(*probe.limits.lock().unwrap(), vec![None]);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_nd_table_has_no_statistics() {
    assert!(
        nd_table(NdProbeFactory::new(1))
            .await
            .statistics()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_table_of_no_batch_reads_no_row() {
    let ctx = nd_session(NdProbeFactory::new(0)).await;
    assert!(sql_rows(&ctx, "SELECT temp FROM t").await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_plan_schema_is_a_query_error() {
    let ctx = nd_session(NdProbeFactory::new(1).lying()).await;
    let error = match ctx.sql("SELECT temp FROM t").await {
        Ok(frame) => frame.collect().await.unwrap_err(),
        Err(error) => error,
    }
    .to_string();
    assert!(error.contains("table 't'"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_plan_has_the_nd_nodes() {
    let ctx = nd_session(NdProbeFactory::new(1)).await;
    // The filter rule leaves a filter that also projects, so the query reads its filter column.
    let rows = sql_rows(&ctx, "EXPLAIN SELECT lat, temp FROM t WHERE lat = 20.0").await;
    let plan = rows.join("\n");
    for node in ["NdBroadcastExec", "NdSourceExec", "NdFilterExec"] {
        assert!(plan.contains(node), "{plan}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn count_star_counts_the_grid_cells() {
    let factory = NdProbeFactory::new(2);
    let probe = Arc::clone(&factory.probe);
    let ctx = nd_session(factory).await;
    assert_eq!(sql_rows(&ctx, "SELECT COUNT(*) FROM t").await, ["12"]);
    // The plugin reads all columns, to give the grid size.
    assert_eq!(*probe.projections.lock().unwrap(), vec![None]);
}

#[tokio::test(flavor = "multi_thread")]
async fn count_star_of_no_batch_is_zero() {
    let ctx = nd_session(NdProbeFactory::new(0)).await;
    assert_eq!(sql_rows(&ctx, "SELECT COUNT(*) FROM t").await, ["0"]);
}

/// The error text of `sql`, from the plan or from the run.
async fn sql_error(ctx: &SessionContext, sql: &str) -> String {
    match ctx.sql(sql).await {
        Ok(frame) => frame.collect().await.unwrap_err(),
        Err(error) => error,
    }
    .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_with_other_columns_is_a_query_error() {
    let ctx = nd_session(NdProbeFactory::new(1).wide_batches()).await;
    let error = sql_error(&ctx, "SELECT temp FROM t").await;
    assert!(error.contains("table 't'"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_schema_change_after_create_is_a_query_error() {
    let factory = NdProbeFactory::new(1);
    let probe = Arc::clone(&factory.probe);
    let ctx = nd_session(factory).await;
    probe.grown.store(true, Ordering::Release);
    let error = sql_error(&ctx, "SELECT temp FROM t").await;
    assert!(error.contains("table 't'"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_plugin_plan_keeps_the_nd_nodes_together() {
    // A memory scan reports its exact row count: one row for each nd batch.
    let batch = grid_batch();
    let table = MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).unwrap();
    let ctx = SessionContext::new();
    let scan = table.scan(&ctx.state(), None, &[], None).await.unwrap();
    let strict = GridMode::Strict { skip: false };
    let plan = nd_plan("t", &batch.schema(), None, scan, &strict).unwrap();
    let filter = Arc::new(FilterExec::try_new(physical_lit(true), plan).unwrap());
    let mut config = ConfigOptions::new();
    config.execution.target_partitions = 4;
    // The rule must not put a repartition between the two nd nodes.
    let optimized = EnsureRequirements::new().optimize(filter, &config).unwrap();
    let text = displayable(optimized.as_ref()).indent(false).to_string();
    assert!(text.contains("NdBroadcastExec\n    NdSourceExec"), "{text}");
}

fn profile_logical() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("pres", DataType::Int64, true),
        Field::new("param", DataType::Int64, true),
        Field::new("lat", DataType::Float64, true),
        Field::new("station", DataType::Utf8, true),
    ]))
}

/// One nd batch with `pres(prof=2, level=3)`, `param(prof=2, calib=2)`, `lat(prof=2)`
/// and a rank-0 `station`. `pres` and `param` have no common grid.
fn profile_batch() -> RecordBatch {
    let dims = |spec: &[(&str, usize)]| {
        let dims = spec.iter().map(|(name, size)| Dimension::new(*name, *size));
        Dimensions::try_new(dims.collect()).unwrap()
    };
    let column = |values: ArrayRef, dims: Dimensions| {
        encode_nd_array(&NdArrowArray::try_new(values, dims).unwrap())
    };
    let columns = vec![
        column(
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
            dims(&[("prof", 2), ("level", 3)]),
        ),
        column(
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            dims(&[("prof", 2), ("calib", 2)]),
        ),
        column(
            Arc::new(Float64Array::from(vec![10.0, 20.0])),
            dims(&[("prof", 2)]),
        ),
        column(
            Arc::new(StringArray::from(vec!["S1"])),
            Dimensions::scalar(),
        ),
    ];
    let schema = Arc::new(encoded_schema(&profile_logical()));
    RecordBatch::try_new(schema, columns).unwrap()
}

/// A session with the table `t` of `factory`, made with the `OPTIONS` text `options`.
async fn nd_session_with(
    factory: NdProbeFactory,
    options: &str,
) -> anyhow::Result<Arc<SessionContext>> {
    let (ctx, installed) = nd_context(factory);
    let sql = format!("CREATE EXTERNAL TABLE t STORED AS ndprobe LOCATION 'x' OPTIONS ({options})");
    let cmd = command(&ctx, &sql).await;
    let table = create_plugin_table(&ctx.state(), &installed, &cmd)
        .await?
        .unwrap();
    ctx.register_table("t", table).unwrap();
    Ok(ctx)
}

fn profiles() -> NdProbeFactory {
    NdProbeFactory::new(1).two_grids()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_default_fails_on_two_grids() {
    let ctx = nd_session_with(profiles(), "'k' 'v'").await.unwrap();
    let error = sql_error(&ctx, "SELECT pres, param FROM t").await;
    assert!(error.contains("table 't'"), "{error}");
    assert!(error.contains("have no common grid"), "{error}");
    // One grid is fine.
    let rows = sql_rows(&ctx, "SELECT pres, lat, station FROM t").await;
    assert_eq!(rows.len(), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn skip_unbroadcastable_skips_the_batch() {
    let ctx = nd_session_with(profiles(), "'skip_unbroadcastable' 'true'")
        .await
        .unwrap();
    assert!(sql_rows(&ctx, "SELECT pres, param FROM t").await.is_empty());
    assert_eq!(sql_rows(&ctx, "SELECT pres FROM t").await.len(), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn skip_inferred_unbroadcastable_gives_nulls() {
    let ctx = nd_session_with(profiles(), "'skip_inferred_unbroadcastable' 'true'")
        .await
        .unwrap();
    let sql = "SELECT pres, param, lat FROM t WHERE param IS NULL";
    assert_eq!(sql_rows(&ctx, sql).await.len(), 6);
}

#[tokio::test(flavor = "multi_thread")]
async fn read_dimensions_gives_the_grid() {
    let ctx = nd_session_with(profiles(), "'read_dimensions' 'prof,calib'")
        .await
        .unwrap();
    assert_eq!(sql_rows(&ctx, "SELECT pres, param FROM t").await.len(), 4);
    let sql = "SELECT pres, param FROM t WHERE pres IS NOT NULL";
    assert!(sql_rows(&ctx, sql).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn count_star_follows_the_mode() {
    let strict = nd_session_with(profiles(), "'k' 'v'").await.unwrap();
    let error = sql_error(&strict, "SELECT COUNT(*) FROM t").await;
    assert!(error.contains("have no common grid"), "{error}");
    let skip = nd_session_with(profiles(), "'skip_unbroadcastable' 'true'")
        .await
        .unwrap();
    assert_eq!(sql_rows(&skip, "SELECT COUNT(*) FROM t").await, ["0"]);
    let given = nd_session_with(profiles(), "'read_dimensions' 'prof,level'")
        .await
        .unwrap();
    assert_eq!(sql_rows(&given, "SELECT COUNT(*) FROM t").await, ["6"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn two_options_fail_at_create() {
    let options = "'skip_unbroadcastable' 'true', 'skip_inferred_unbroadcastable' 'true'";
    let error = nd_session_with(NdProbeFactory::new(1), options)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("table 't'"), "{error}");
    assert!(error.contains("are both enabled"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_bool_fails_at_create() {
    let error = nd_session_with(NdProbeFactory::new(1), "'skip_unbroadcastable' 'maybe'")
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("has the value 'maybe'"), "{error}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restored_table_with_two_options_fails_in_the_scan() {
    let (ctx, installed) = nd_context(NdProbeFactory::new(1));
    let sql = "CREATE EXTERNAL TABLE t STORED AS ndprobe LOCATION 'x' \
               OPTIONS ('skip_unbroadcastable' 'true', 'read_dimensions' 'lat')";
    let cmd = command(&ctx, sql).await;
    let table = crate::table::restore_plugin_table(&ctx.state(), &installed, &cmd)
        .await
        .unwrap()
        .unwrap();
    ctx.register_table("t", table).unwrap();
    for sql in ["SELECT lat FROM t", "SELECT COUNT(*) FROM t"] {
        let error = sql_error(&ctx, sql).await;
        assert!(error.contains("table 't'"), "{error}");
        assert!(error.contains("are both enabled"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_plan_shows_the_grid_mode() {
    let ctx = nd_session_with(NdProbeFactory::new(1), "'read_dimensions' 'lat'")
        .await
        .unwrap();
    let plan = sql_rows(&ctx, "EXPLAIN SELECT lat FROM t").await.join("\n");
    assert!(plan.contains("NdSourceExec: grid=given[lat]"), "{plan}");
    let ctx = nd_session(NdProbeFactory::new(1)).await;
    let plan = sql_rows(&ctx, "EXPLAIN SELECT lat FROM t").await.join("\n");
    assert!(plan.contains("NdSourceExec: grid=strict"), "{plan}");
}

/// The count of filters that the plugin got in the last scan of `sql`.
async fn filters_sent(options: &str, sql: &str) -> usize {
    let factory = profiles();
    let probe = Arc::clone(&factory.probe);
    let ctx = nd_session_with(factory, options).await.unwrap();
    sql_rows(&ctx, sql).await;
    let sent = probe.filters.lock().unwrap();
    *sent.last().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mode_that_gives_nulls_keeps_null_filters_from_the_plugin() {
    let null_filter = "SELECT pres FROM t WHERE param IS NULL";
    let value_filter = "SELECT pres FROM t WHERE pres > 2";
    for options in [
        "'skip_inferred_unbroadcastable' 'true'",
        "'read_dimensions' 'prof,level'",
    ] {
        assert_eq!(filters_sent(options, null_filter).await, 0, "{options}");
        assert_eq!(filters_sent(options, value_filter).await, 1, "{options}");
    }
    // The strict modes change no value, so each filter goes to the plugin.
    let strict = "'skip_unbroadcastable' 'true'";
    assert_eq!(filters_sent(strict, "SELECT pres FROM t WHERE pres IS NULL").await, 1);
}
