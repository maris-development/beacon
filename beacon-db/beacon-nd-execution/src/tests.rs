use std::sync::Arc;

use arrow::array::{AsArray, Float64Array, Int32Array};
use arrow::compute::concat_batches;
use arrow::datatypes::{Float64Type, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::ExecutionPlan;
use futures::TryStreamExt;

use beacon_nd_encoding::*;
use beacon_nd_encoding::encoding::*;

use crate::exec::{NdBroadcastExec, NdSourceExec};
use crate::optimizer::*;

fn dims(spec: &[(&str, usize)]) -> Dimensions {
    Dimensions::try_new(
        spec.iter()
            .map(|(name, size)| Dimension::new(*name, *size))
            .collect(),
    )
    .unwrap()
}

/// A (time=4, lat=3, lon=2) grid with coordinate variables and one data
/// variable, encoded into two nd-encoded `RecordBatch`es (split along
/// `time`) and served from an in-memory `DataSourceExec` — the shape a file
/// opener produces.
fn test_source() -> Arc<NdSourceExec> {
    let logical = Arc::new(Schema::new(vec![
        arrow::datatypes::Field::new("time", arrow::datatypes::DataType::Int32, true),
        arrow::datatypes::Field::new("lat", arrow::datatypes::DataType::Int32, true),
        arrow::datatypes::Field::new("lon", arrow::datatypes::DataType::Int32, true),
        arrow::datatypes::Field::new("sst", arrow::datatypes::DataType::Float64, true),
    ]));

    let lat = || {
        NdArrowArray::try_new(
            Arc::new(Int32Array::from(vec![-30, 0, 30])),
            dims(&[("lat", 3)]),
        )
        .unwrap()
    };
    let lon = || {
        NdArrowArray::try_new(Arc::new(Int32Array::from(vec![5, 15])), dims(&[("lon", 2)]))
            .unwrap()
    };

    let mut encoded = Vec::new();
    for chunk in 0..2u32 {
        let t0 = chunk * 2;
        let time = NdArrowArray::try_new(
            Arc::new(Int32Array::from(vec![100 + t0 as i32, 101 + t0 as i32])),
            dims(&[("time", 2)]),
        )
        .unwrap();
        let sst_values: Vec<f64> = (0..12).map(|i| (t0 * 6 + i) as f64).collect();
        let sst = NdArrowArray::try_new(
            Arc::new(Float64Array::from(sst_values)),
            dims(&[("time", 2), ("lat", 3), ("lon", 2)]),
        )
        .unwrap();
        let nd = NdRecordBatch::try_new(
            logical.clone(),
            vec![time, lat(), lon(), sst],
            dims(&[("time", 2), ("lat", 3), ("lon", 2)]),
        )
        .unwrap();
        encoded.push(encode_nd_record_batch(&nd).unwrap());
    }

    let encoded_schema = encoded[0].schema();
    // One partition, each nd chunk its own single-row encoded batch.
    let source = MemorySourceConfig::try_new_exec(
        &[encoded.into_iter().map(|b| vec![b]).flatten().collect()],
        encoded_schema,
        None,
    )
    .unwrap();
    Arc::new(NdSourceExec::try_new(source).unwrap())
}

async fn run(plan: Arc<dyn ExecutionPlan>) -> Result<RecordBatch> {
    let schema = plan.schema();
    let batches: Vec<_> = plan
        .execute(0, Arc::new(TaskContext::default()))?
        .try_collect()
        .await?;
    Ok(concat_batches(&schema, &batches)?)
}

#[tokio::test]
async fn source_alone_materializes_full_grid() {
    // NdSourceExec's own `execute` materializes (no broadcast node needed).
    let batch = run(test_source()).await.unwrap();
    assert_eq!(batch.num_rows(), 24);
    assert_eq!(batch.column(0).as_primitive::<Int32Type>().value(0), 100);
    assert_eq!(batch.column(1).as_primitive::<Int32Type>().value(0), -30);
    assert_eq!(batch.column(2).as_primitive::<Int32Type>().value(0), 5);
}

#[tokio::test]
async fn source_then_broadcast_materializes_full_grid() {
    let plan = Arc::new(NdBroadcastExec::try_new(test_source()).unwrap());
    let batch = run(plan).await.unwrap();

    // 4 time x 3 lat x 2 lon = 24 rows, C-order (time outer, lon inner).
    assert_eq!(batch.num_rows(), 24);

    // time repeats over the 6 (lat,lon) cells of each step.
    assert_eq!(
        batch.column(0).as_primitive::<Int32Type>().values(),
        &[
            100, 100, 100, 100, 100, 100, 101, 101, 101, 101, 101, 101, 102, 102, 102, 102,
            102, 102, 103, 103, 103, 103, 103, 103
        ]
    );
    // lat repeats over lon, tiles over time.
    assert_eq!(
        &batch.column(1).as_primitive::<Int32Type>().values()[..6],
        &[-30, -30, 0, 0, 30, 30]
    );
    // lon tiles over everything.
    assert_eq!(
        &batch.column(2).as_primitive::<Int32Type>().values()[..6],
        &[5, 15, 5, 15, 5, 15]
    );
    // sst is full-rank: passes through unbroadcast, values 0..24.
    assert_eq!(
        batch.column(3).as_primitive::<Float64Type>().values(),
        &(0..24).map(|v| v as f64).collect::<Vec<_>>()[..]
    );
}

#[tokio::test]
async fn nodes_report_metrics() {
    let source = test_source();
    let broadcast = Arc::new(NdBroadcastExec::try_new(source.clone()).unwrap());

    // Drain the plan so the streams run to completion and finalize metrics.
    let out = run(broadcast.clone() as Arc<dyn ExecutionPlan>).await.unwrap();
    assert_eq!(out.num_rows(), 24);

    // Broadcast reports the flattened output rows.
    let broadcast_metrics = broadcast.metrics().unwrap();
    assert_eq!(broadcast_metrics.output_rows(), Some(24));

    // Each chunk broadcasts time/lat/lon (3) and passes sst through (1);
    // two chunks → 6 implicit broadcasts, 2 pass-throughs.
    assert_eq!(
        broadcast_metrics
            .sum_by_name("implicit_broadcasts")
            .map(|v| v.as_usize()),
        Some(6)
    );
    assert_eq!(
        broadcast_metrics
            .sum_by_name("passthrough_columns")
            .map(|v| v.as_usize()),
        Some(2)
    );

    // Source reports the grid rows it decoded (12 + 12) and the number of
    // nd batches.
    let source_metrics = source.metrics().unwrap();
    assert_eq!(source_metrics.output_rows(), Some(24));
    assert_eq!(
        source_metrics
            .sum_by_name("nd_batches")
            .map(|v| v.as_usize()),
        Some(2)
    );
}

#[tokio::test]
async fn broadcast_requires_nd_input() {
    // A non-nd child is rejected at construction.
    let broadcast = Arc::new(NdBroadcastExec::try_new(test_source()).unwrap());
    // Wrapping a broadcast (which is not nd-aware) must fail.
    assert!(NdBroadcastExec::try_new(broadcast).is_err());
}

// ── projection pushdown ──────────────────────────────────────────────

use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{binary, col, lit};
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

use crate::exec::NdProjectionExec;

/// A mix of projection expressions with different footprints:
/// `lat*2` (footprint {lat}), `lon+1` ({lon}), `sst` passthrough
/// ({time,lat,lon}), and a constant ({}).
fn projection_exprs(schema: &arrow::datatypes::SchemaRef) -> Vec<(Arc<dyn PhysicalExpr>, String)> {
    vec![
        (
            binary(col("lat", schema).unwrap(), Operator::Multiply, lit(2i32), schema).unwrap(),
            "lat2".to_string(),
        ),
        (
            binary(col("lon", schema).unwrap(), Operator::Plus, lit(1i32), schema).unwrap(),
            "lon1".to_string(),
        ),
        (col("sst", schema).unwrap(), "sst".to_string()),
        (lit(7i32), "seven".to_string()),
    ]
}

/// Evaluating a projection *before* broadcast (on footprint sub-grids) yields
/// byte-identical output to evaluating it *after* broadcasting the full grid.
#[tokio::test]
async fn projection_before_broadcast_matches_after() {
    let schema = test_source().schema();
    let exprs = projection_exprs(&schema);

    // Reference: broadcast the full grid, then project (plain ProjectionExec).
    let reference = Arc::new(
        ProjectionExec::try_new(
            exprs
                .iter()
                .cloned()
                .map(|(expr, alias)| ProjectionExpr { expr, alias }),
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );
    let expected = run(reference).await.unwrap();

    // Optimized: project on footprints first, then broadcast.
    let nd_proj = Arc::new(NdProjectionExec::try_new(test_source(), exprs).unwrap());
    let optimized = Arc::new(NdBroadcastExec::try_new(nd_proj).unwrap());
    let actual = run(optimized).await.unwrap();

    assert_eq!(actual.num_rows(), 24);
    assert_eq!(actual, expected);
}

/// An expression combining two columns on *different* axes (`lat + lon`,
/// dims {lat} and {lon}) co-broadcasts both onto their union footprint
/// {lat, lon} before evaluating — matching a post-broadcast projection.
#[tokio::test]
async fn projection_combines_columns_of_different_dims() {
    let schema = test_source().schema();
    // lat{lat} + lon{lon}  → footprint {lat, lon}, evaluated over 3·2 = 6
    // cells, then broadcast across time to the full 24-row grid.
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![(
        binary(
            col("lat", &schema).unwrap(),
            Operator::Plus,
            col("lon", &schema).unwrap(),
            &schema,
        )
        .unwrap(),
        "lat_plus_lon".to_string(),
    )];

    let reference = Arc::new(
        ProjectionExec::try_new(
            exprs
                .iter()
                .cloned()
                .map(|(expr, alias)| ProjectionExpr { expr, alias }),
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );
    let expected = run(reference).await.unwrap();

    let nd_proj = Arc::new(NdProjectionExec::try_new(test_source(), exprs).unwrap());
    let optimized = Arc::new(NdBroadcastExec::try_new(nd_proj).unwrap());
    let actual = run(optimized).await.unwrap();

    assert_eq!(actual.num_rows(), 24);
    assert_eq!(actual, expected);
    // Spot-check the outer-product semantics: first (lat,lon) cell is
    // lat[-30] + lon[5] = -25.
    assert_eq!(actual.column(0).as_primitive::<Int32Type>().value(0), -25);
}

/// Single-column expressions take the fast path: the projection does no
/// co-broadcast (footprint == the column's own dims), leaving the single
/// gather to the terminal broadcast. `lat * 2` (single column) and `sst`
/// (bare passthrough) both report zero implicit broadcasts, with unchanged
/// results.
#[tokio::test]
async fn single_column_projection_skips_broadcast() {
    let schema = test_source().schema();
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![
        (
            binary(col("lat", &schema).unwrap(), Operator::Multiply, lit(2i32), &schema)
                .unwrap(),
            "lat2".to_string(),
        ),
        (col("sst", &schema).unwrap(), "sst".to_string()),
    ];

    let reference = Arc::new(
        ProjectionExec::try_new(
            exprs
                .iter()
                .cloned()
                .map(|(expr, alias)| ProjectionExpr { expr, alias }),
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );
    let expected = run(reference).await.unwrap();

    let projection = Arc::new(NdProjectionExec::try_new(test_source(), exprs).unwrap());
    let broadcast = Arc::new(NdBroadcastExec::try_new(projection.clone()).unwrap());
    let actual = run(broadcast).await.unwrap();

    assert_eq!(actual, expected);
    // The projection performed no gather; only the terminal broadcast did.
    assert_eq!(
        projection
            .metrics()
            .unwrap()
            .sum_by_name("implicit_broadcasts")
            .map(|v| v.as_usize()),
        Some(0)
    );
}

/// NdProjectionExec reports the work it did and saved: elements evaluated on
/// footprints, elements avoided versus the full grid, and implicit
/// co-broadcasts.
#[tokio::test]
async fn projection_reports_metrics() {
    let schema = test_source().schema();
    // lat{lat} + lon{lon} → footprint {lat, lon}; both inputs co-broadcast.
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![(
        binary(
            col("lat", &schema).unwrap(),
            Operator::Plus,
            col("lon", &schema).unwrap(),
            &schema,
        )
        .unwrap(),
        "lat_plus_lon".to_string(),
    )];

    let projection = Arc::new(NdProjectionExec::try_new(test_source(), exprs).unwrap());
    let broadcast = Arc::new(NdBroadcastExec::try_new(projection.clone()).unwrap());
    let out = run(broadcast).await.unwrap();
    assert_eq!(out.num_rows(), 24);

    let m = projection.metrics().unwrap();
    let count = |name: &str| m.sum_by_name(name).map(|v| v.as_usize());
    // Per chunk: full grid = 2·3·2 = 12, footprint {lat=3, lon=2} = 6; two
    // chunks. Evaluated 6·2 = 12, saved (12−6)·2 = 12.
    assert_eq!(count("elements_evaluated"), Some(12));
    assert_eq!(count("elements_saved"), Some(12));
    // Both referenced columns gather onto the footprint: 2 per chunk · 2 = 4.
    assert_eq!(count("implicit_broadcasts"), Some(4));
}

/// The rule rewrites `ProjectionExec → NdBroadcastExec` into
/// `NdBroadcastExec → NdProjectionExec`, preserving schema and results.
#[tokio::test]
async fn pushdown_rule_sinks_projection_below_broadcast() {
    use datafusion::common::config::ConfigOptions;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::displayable;

    let schema = test_source().schema();
    let exprs = projection_exprs(&schema);

    let original: Arc<dyn ExecutionPlan> = Arc::new(
        ProjectionExec::try_new(
            exprs
                .iter()
                .cloned()
                .map(|(expr, alias)| ProjectionExpr { expr, alias }),
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );
    let original_schema = original.schema();
    let expected = run(original.clone()).await.unwrap();

    let optimized = NdProjectionPushdown::new()
        .optimize(original, &ConfigOptions::default())
        .unwrap();

    // Schema is preserved (the rule reports schema_check = true).
    assert_eq!(optimized.schema(), original_schema);

    // The projection now sits *below* the broadcast.
    let rendered = displayable(optimized.as_ref()).indent(true).to_string();
    let broadcast = rendered.find("NdBroadcastExec");
    let projection = rendered.find("NdProjectionExec");
    let source = rendered.find("NdSourceExec");
    assert!(
        broadcast < projection && projection < source,
        "expected NdBroadcastExec → NdProjectionExec → NdSourceExec:\n{rendered}"
    );

    // Results are unchanged by the rewrite.
    let actual = run(optimized).await.unwrap();
    assert_eq!(actual, expected);
}

/// The rule leaves a projection in place when any expression is not
/// element-wise (here a volatile scalar function): no `NdProjectionExec`.
#[tokio::test]
async fn pushdown_rule_skips_non_elementwise() {
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    };
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::displayable;
    use datafusion::scalar::ScalarValue;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct VolatileUdf {
        signature: Signature,
    }
    impl ScalarUDFImpl for VolatileUdf {
        fn name(&self) -> &str {
            "test_volatile"
        }
        fn signature(&self) -> &Signature {
            &self.signature
        }
        fn return_type(&self, _: &[arrow::datatypes::DataType]) -> Result<arrow::datatypes::DataType> {
            Ok(arrow::datatypes::DataType::Float64)
        }
        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Float64(Some(0.0))))
        }
    }

    let schema = test_source().schema();
    let udf = Arc::new(ScalarUDF::new_from_impl(VolatileUdf {
        signature: Signature::exact(vec![], Volatility::Volatile),
    }));
    let volatile: Arc<dyn PhysicalExpr> = Arc::new(
        ScalarFunctionExpr::try_new(udf, vec![], &schema, Arc::new(ConfigOptions::default()))
            .unwrap(),
    );

    let original: Arc<dyn ExecutionPlan> = Arc::new(
        ProjectionExec::try_new(
            [ProjectionExpr {
                expr: volatile,
                alias: "r".to_string(),
            }],
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );

    let optimized = NdProjectionPushdown::new()
        .optimize(original, &ConfigOptions::default())
        .unwrap();
    let rendered = displayable(optimized.as_ref()).indent(true).to_string();
    assert!(
        !rendered.contains("NdProjectionExec"),
        "volatile projection must not be pushed below the broadcast:\n{rendered}"
    );
}

// ── filter pushdown ──────────────────────────────────────────────────

use datafusion::physical_plan::filter::FilterExec;

use crate::exec::NdFilterExec;

/// Filtering *before* broadcast (as a grid selection applied by the broadcast)
/// yields byte-identical output to filtering *after* broadcasting the full
/// grid — for coordinate-axis, cross-axis, and data-variable predicates.
#[tokio::test]
async fn filter_before_broadcast_matches_after() {
    let schema = test_source().schema();
    let predicates: Vec<Arc<dyn PhysicalExpr>> = vec![
        // Coordinate axis: keeps lat ∈ {0, 30}.
        binary(col("lat", &schema).unwrap(), Operator::Gt, lit(-1i32), &schema).unwrap(),
        // Single-axis range as one ANDed conjunct: time ∈ {101, 102}.
        binary(
            binary(col("time", &schema).unwrap(), Operator::GtEq, lit(101i32), &schema)
                .unwrap(),
            Operator::And,
            binary(col("time", &schema).unwrap(), Operator::LtEq, lit(102i32), &schema)
                .unwrap(),
            &schema,
        )
        .unwrap(),
        // Inequality on a coordinate axis: drops the time=101 slices.
        binary(col("time", &schema).unwrap(), Operator::NotEq, lit(101i32), &schema).unwrap(),
        // Cross-axis: footprint {lat, lon}.
        binary(
            binary(
                col("lat", &schema).unwrap(),
                Operator::Plus,
                col("lon", &schema).unwrap(),
                &schema,
            )
            .unwrap(),
            Operator::Gt,
            lit(10i32),
            &schema,
        )
        .unwrap(),
        // Disjunction across two axes: footprint {lat, lon}.
        binary(
            binary(col("lat", &schema).unwrap(), Operator::Lt, lit(0i32), &schema).unwrap(),
            Operator::Or,
            binary(col("lon", &schema).unwrap(), Operator::Eq, lit(15i32), &schema).unwrap(),
            &schema,
        )
        .unwrap(),
        // Full-rank data variable: footprint {time, lat, lon}.
        binary(col("sst", &schema).unwrap(), Operator::Gt, lit(5.0f64), &schema).unwrap(),
        // Coordinate axis combined with a data variable in one conjunct.
        binary(
            binary(col("lat", &schema).unwrap(), Operator::Gt, lit(-30i32), &schema).unwrap(),
            Operator::And,
            binary(col("sst", &schema).unwrap(), Operator::Lt, lit(20.0f64), &schema).unwrap(),
            &schema,
        )
        .unwrap(),
    ];

    for predicate in predicates {
        // Reference: broadcast the full grid, then filter (plain FilterExec).
        let reference = Arc::new(
            FilterExec::try_new(
                predicate.clone(),
                Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
            )
            .unwrap(),
        );
        let expected = run(reference).await.unwrap();

        // Optimized: filter on footprints first (as a selection), then broadcast.
        let nd_filter =
            Arc::new(NdFilterExec::try_new(test_source(), vec![predicate.clone()]).unwrap());
        let optimized = Arc::new(NdBroadcastExec::try_new(nd_filter).unwrap());
        let actual = run(optimized).await.unwrap();

        assert_eq!(actual, expected, "mismatch for predicate {predicate}");
    }
}

/// Several *separate* conjuncts across different axes handed to one
/// `NdFilterExec` intersect correctly, matching a single `FilterExec` whose
/// predicate is their `AND`.
#[tokio::test]
async fn multiple_conjuncts_across_axes_match_reference() {
    let schema = test_source().schema();
    let c1 = binary(col("time", &schema).unwrap(), Operator::Gt, lit(100i32), &schema).unwrap();
    let c2 = binary(col("lat", &schema).unwrap(), Operator::GtEq, lit(0i32), &schema).unwrap();
    let c3 = binary(col("lon", &schema).unwrap(), Operator::Eq, lit(5i32), &schema).unwrap();

    // Reference: one FilterExec over `c1 AND c2 AND c3`.
    let combined: Arc<dyn PhysicalExpr> = binary(
        binary(c1.clone(), Operator::And, c2.clone(), &schema).unwrap(),
        Operator::And,
        c3.clone(),
        &schema,
    )
    .unwrap();
    let reference = Arc::new(
        FilterExec::try_new(
            combined,
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );
    let expected = run(reference).await.unwrap();

    // Optimized: the three conjuncts as separate selections.
    let nd_filter =
        Arc::new(NdFilterExec::try_new(test_source(), vec![c1, c2, c3]).unwrap());
    let optimized = Arc::new(NdBroadcastExec::try_new(nd_filter).unwrap());
    let actual = run(optimized).await.unwrap();

    assert_eq!(actual, expected);
}

/// A predicate no cell satisfies yields an empty result — the broadcast emits
/// nothing, matching a `FilterExec` that drops every row.
#[tokio::test]
async fn filter_selecting_no_rows_is_empty() {
    let schema = test_source().schema();
    let predicate: Arc<dyn PhysicalExpr> =
        binary(col("time", &schema).unwrap(), Operator::Gt, lit(1000i32), &schema).unwrap();

    let reference = Arc::new(
        FilterExec::try_new(
            predicate.clone(),
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );
    let expected = run(reference).await.unwrap();

    let nd_filter = Arc::new(NdFilterExec::try_new(test_source(), vec![predicate]).unwrap());
    let optimized = Arc::new(NdBroadcastExec::try_new(nd_filter).unwrap());
    let actual = run(optimized).await.unwrap();

    assert_eq!(actual.num_rows(), 0);
    assert_eq!(actual, expected);
}

/// A predicate every cell satisfies retains the whole grid, byte-identical to
/// the unfiltered broadcast.
#[tokio::test]
async fn filter_selecting_all_rows_matches_unfiltered() {
    let schema = test_source().schema();
    // time is always ≥ 100, so `time > 0` keeps every cell.
    let predicate: Arc<dyn PhysicalExpr> =
        binary(col("time", &schema).unwrap(), Operator::Gt, lit(0i32), &schema).unwrap();

    let unfiltered =
        run(Arc::new(NdBroadcastExec::try_new(test_source()).unwrap())).await.unwrap();

    let nd_filter = Arc::new(NdFilterExec::try_new(test_source(), vec![predicate]).unwrap());
    let optimized = Arc::new(NdBroadcastExec::try_new(nd_filter).unwrap());
    let actual = run(optimized).await.unwrap();

    assert_eq!(actual.num_rows(), 24);
    assert_eq!(actual, unfiltered);
}

/// A filter below a projection: the selection accumulated by the nd filter is
/// carried through the nd projection and applied by the terminal broadcast,
/// matching `Projection(Filter(full grid))`.
#[tokio::test]
async fn filter_then_projection_matches_reference() {
    let schema = test_source().schema();
    let predicate: Arc<dyn PhysicalExpr> =
        binary(col("lat", &schema).unwrap(), Operator::Gt, lit(-1i32), &schema).unwrap();
    let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![
        (
            binary(col("lat", &schema).unwrap(), Operator::Multiply, lit(2i32), &schema)
                .unwrap(),
            "lat2".to_string(),
        ),
        (col("sst", &schema).unwrap(), "sst".to_string()),
    ];

    // Reference: project over filter over the broadcast full grid.
    let reference = Arc::new(
        ProjectionExec::try_new(
            exprs
                .iter()
                .cloned()
                .map(|(expr, alias)| ProjectionExpr { expr, alias }),
            Arc::new(
                FilterExec::try_new(
                    predicate.clone(),
                    Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
                )
                .unwrap(),
            ),
        )
        .unwrap(),
    );
    let expected = run(reference).await.unwrap();

    // Optimized: nd filter → nd projection → broadcast.
    let nd_filter = Arc::new(NdFilterExec::try_new(test_source(), vec![predicate]).unwrap());
    let nd_proj = Arc::new(NdProjectionExec::try_new(nd_filter, exprs).unwrap());
    let optimized = Arc::new(NdBroadcastExec::try_new(nd_proj).unwrap());
    let actual = run(optimized).await.unwrap();

    assert_eq!(actual, expected);
}

/// The rule rewrites `FilterExec → NdBroadcastExec` into
/// `NdBroadcastExec → NdFilterExec`, dropping the filter when every conjunct
/// is element-wise, and preserving schema and results.
#[tokio::test]
async fn pushdown_rule_sinks_filter_below_broadcast() {
    use datafusion::common::config::ConfigOptions;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::displayable;

    let schema = test_source().schema();
    // `lat > -1 AND lon = 5`: two element-wise conjuncts.
    let predicate: Arc<dyn PhysicalExpr> = binary(
        binary(col("lat", &schema).unwrap(), Operator::Gt, lit(-1i32), &schema).unwrap(),
        Operator::And,
        binary(col("lon", &schema).unwrap(), Operator::Eq, lit(5i32), &schema).unwrap(),
        &schema,
    )
    .unwrap();

    let original: Arc<dyn ExecutionPlan> = Arc::new(
        FilterExec::try_new(
            predicate,
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );
    let original_schema = original.schema();
    let expected = run(original.clone()).await.unwrap();

    let optimized = NdFilterPushdown::new()
        .optimize(original, &ConfigOptions::default())
        .unwrap();

    assert_eq!(optimized.schema(), original_schema);

    // Every conjunct is pushable, so no FilterExec remains and the nd filter
    // sits below the broadcast, above the source.
    let rendered = displayable(optimized.as_ref()).indent(true).to_string();
    assert!(
        !rendered
            .lines()
            .any(|l| l.trim_start().starts_with("FilterExec:")),
        "all-pushable filter should leave no residual FilterExec:\n{rendered}"
    );
    let broadcast = rendered.find("NdBroadcastExec");
    let filter = rendered.find("NdFilterExec");
    let source = rendered.find("NdSourceExec");
    assert!(
        broadcast < filter && filter < source,
        "expected NdBroadcastExec → NdFilterExec → NdSourceExec:\n{rendered}"
    );

    let actual = run(optimized).await.unwrap();
    assert_eq!(actual, expected);
}

/// A non-element-wise conjunct (a volatile function) stays in a residual
/// `FilterExec` above the broadcast, while the element-wise conjunct sinks
/// into an `NdFilterExec` below it.
#[tokio::test]
async fn pushdown_rule_splits_mixed_predicate() {
    use datafusion::common::config::ConfigOptions;
    use datafusion::logical_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
    };
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::displayable;
    use datafusion::scalar::ScalarValue;

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct VolatilePred {
        signature: Signature,
    }
    impl ScalarUDFImpl for VolatilePred {
        fn name(&self) -> &str {
            "test_volatile_pred"
        }
        fn signature(&self) -> &Signature {
            &self.signature
        }
        fn return_type(&self, _: &[arrow::datatypes::DataType]) -> Result<arrow::datatypes::DataType> {
            Ok(arrow::datatypes::DataType::Boolean)
        }
        fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Boolean(Some(true))))
        }
    }

    let schema = test_source().schema();
    let udf = Arc::new(ScalarUDF::new_from_impl(VolatilePred {
        signature: Signature::exact(vec![], Volatility::Volatile),
    }));
    let volatile: Arc<dyn PhysicalExpr> = Arc::new(
        ScalarFunctionExpr::try_new(udf, vec![], &schema, Arc::new(ConfigOptions::default()))
            .unwrap(),
    );
    // `lat > -1 AND volatile()`: one pushable, one not.
    let predicate: Arc<dyn PhysicalExpr> = binary(
        binary(col("lat", &schema).unwrap(), Operator::Gt, lit(-1i32), &schema).unwrap(),
        Operator::And,
        volatile,
        &schema,
    )
    .unwrap();

    let original: Arc<dyn ExecutionPlan> = Arc::new(
        FilterExec::try_new(
            predicate,
            Arc::new(NdBroadcastExec::try_new(test_source()).unwrap()),
        )
        .unwrap(),
    );

    let optimized = NdFilterPushdown::new()
        .optimize(original, &ConfigOptions::default())
        .unwrap();
    let rendered = displayable(optimized.as_ref()).indent(true).to_string();

    // Residual FilterExec on top, nd filter below the broadcast. Match the
    // residual by a line starting with `FilterExec:` (not `NdFilterExec:`).
    let line_of = |needle: &str| {
        rendered
            .lines()
            .position(|l| l.trim_start().starts_with(needle))
    };
    let residual = line_of("FilterExec:");
    let broadcast = line_of("NdBroadcastExec");
    let nd_filter = line_of("NdFilterExec:");
    assert!(
        residual.is_some() && residual < broadcast && broadcast < nd_filter,
        "expected FilterExec → NdBroadcastExec → NdFilterExec:\n{rendered}"
    );
}

/// One encoded row with the `Int32` columns `pres` and `param` on the given dimensions.
fn profile_row(pres: &[(&str, usize)], param: &[(&str, usize)]) -> RecordBatch {
    let column = |spec: &[(&str, usize)]| {
        let dims = dims(spec);
        let values = Int32Array::from_iter_values(0..dims.num_elements() as i32);
        encode_nd_array(&NdArrowArray::try_new(Arc::new(values), dims).unwrap())
    };
    let schema = Schema::new(vec![
        nd_encoded_field("pres", &arrow::datatypes::DataType::Int32),
        nd_encoded_field("param", &arrow::datatypes::DataType::Int32),
    ]);
    RecordBatch::try_new(Arc::new(schema), vec![column(pres), column(param)]).unwrap()
}

/// `pres(prof=2, level=3)` and `param(prof=2, calib=2)`: no common grid.
fn two_grids() -> RecordBatch {
    profile_row(&[("prof", 2), ("level", 3)], &[("prof", 2), ("calib", 2)])
}

/// `pres(prof=2, level=3)` and `param(prof=2)`: one grid of 6 cells.
fn one_grid() -> RecordBatch {
    profile_row(&[("prof", 2), ("level", 3)], &[("prof", 2)])
}

/// A source over the encoded `rows`, for the table `obs`, with the grid mode `mode`.
fn grid_source(rows: Vec<RecordBatch>, mode: GridMode) -> Arc<NdSourceExec> {
    let schema = rows[0].schema();
    let source = MemorySourceConfig::try_new_exec(&[rows], schema, None).unwrap();
    Arc::new(NdSourceExec::try_new_with_grid(source, mode, "obs").unwrap())
}

fn given(names: &[&str]) -> GridMode {
    GridMode::Given {
        names: names.iter().map(|name| name.to_string()).collect(),
    }
}

#[tokio::test]
async fn strict_source_fails_on_two_grids() {
    let plan = grid_source(vec![two_grids()], GridMode::Strict { skip: false });
    let error = run(plan).await.unwrap_err().to_string();
    assert!(error.contains("table 'obs'"), "{error}");
}

#[tokio::test]
async fn skip_drops_only_the_row_off_the_grid() {
    // One encoded batch with two rows, as a coalesce makes it.
    let both = concat_batches(&one_grid().schema(), &[one_grid(), two_grids()]).unwrap();
    let plan = grid_source(vec![both], GridMode::Strict { skip: true });
    let batch = run(plan.clone()).await.unwrap();
    assert_eq!(batch.num_rows(), 6);
    let metrics = plan.metrics().unwrap();
    let sum = |name: &str| metrics.sum_by_name(name).map(|v| v.as_usize());
    assert_eq!(sum("nd_batches_skipped"), Some(1));
    assert_eq!(sum("nd_batches"), Some(1));
}

#[tokio::test]
async fn inferred_source_gives_null_for_the_other_grid() {
    let plan = grid_source(vec![two_grids()], GridMode::Inferred);
    let batch = run(plan).await.unwrap();
    // pres and param both keep one variable; pres has more rows and wins.
    assert_eq!(batch.num_rows(), 6);
    assert_eq!(batch.column(1).null_count(), 6);
    assert_eq!(batch.column(0).null_count(), 0);
}

#[tokio::test]
async fn given_source_reads_the_given_grid() {
    let plan = grid_source(vec![two_grids()], given(&["prof", "calib"]));
    let batch = run(plan).await.unwrap();
    assert_eq!(batch.num_rows(), 4);
    assert_eq!(batch.column(0).null_count(), 4);
    assert_eq!(batch.column(1).null_count(), 0);
}

#[tokio::test]
async fn a_filter_on_a_null_column_gives_no_rows() {
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{binary, col, lit};

    let source = grid_source(vec![two_grids()], GridMode::Inferred);
    let schema = source.schema();
    let predicate = binary(
        col("param", &schema).unwrap(),
        Operator::GtEq,
        lit(0i32),
        &schema,
    )
    .unwrap();
    let filter = Arc::new(crate::exec::NdFilterExec::try_new(source, vec![predicate]).unwrap());
    let plan = Arc::new(NdBroadcastExec::try_new(filter).unwrap());
    let batch = run(plan).await.unwrap();
    assert_eq!(batch.num_rows(), 0);
}

#[test]
#[allow(deprecated)]
fn the_mode_stays_after_with_new_children() {
    let source = grid_source(vec![one_grid()], given(&["prof"]));
    let child = source.children()[0].clone();
    let again = source.clone().with_new_children(vec![child]).unwrap();
    let again = again.downcast_ref::<NdSourceExec>().unwrap();
    assert_eq!(again.grid_mode(), source.grid_mode());
    let error = format!("{again:?}");
    assert!(error.contains("obs"), "{error}");
}

#[test]
fn explain_shows_the_mode() {
    use datafusion::physical_plan::displayable;

    let show = |mode| {
        let plan = grid_source(vec![one_grid()], mode);
        let text = displayable(plan.as_ref()).indent(false).to_string();
        text.lines().next().unwrap().trim().to_string()
    };
    assert_eq!(show(GridMode::Union), "NdSourceExec");
    assert_eq!(
        show(GridMode::Strict { skip: false }),
        "NdSourceExec: grid=strict"
    );
    assert_eq!(
        show(GridMode::Strict { skip: true }),
        "NdSourceExec: grid=strict, skip"
    );
    assert_eq!(show(GridMode::Inferred), "NdSourceExec: grid=inferred");
    assert_eq!(
        show(given(&["prof", "calib"])),
        "NdSourceExec: grid=given[prof, calib]"
    );
}

// ---- review fixes: filter fetch and fallible projections ----

use datafusion::common::config::ConfigOptions;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::FilterExecBuilder;

fn broadcast_source() -> Arc<dyn ExecutionPlan> {
    Arc::new(NdBroadcastExec::try_new(test_source()).unwrap())
}

fn lat_above(schema: &arrow::datatypes::SchemaRef, value: i32) -> Arc<dyn PhysicalExpr> {
    binary(col("lat", schema).unwrap(), Operator::Gt, lit(value), schema).unwrap()
}

fn optimize_nd(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let config = ConfigOptions::default();
    let plan = NdFilterPushdown::new().optimize(plan, &config).unwrap();
    NdProjectionPushdown::new().optimize(plan, &config).unwrap()
}

/// LimitPushdown moves a LIMIT into `FilterExec.fetch` on a single-partition plan.
#[tokio::test]
async fn pushdown_rule_keeps_the_filter_fetch() {
    let schema = test_source().schema();
    let filter = FilterExecBuilder::new(lat_above(&schema, -1), broadcast_source())
        .with_fetch(Some(3))
        .build()
        .unwrap();
    let optimized = optimize_nd(Arc::new(filter));
    assert_eq!(run(optimized).await.unwrap().num_rows(), 3);
}

/// The fetch stays on the residual filter when a conjunct cannot sink.
#[tokio::test]
async fn pushdown_rule_keeps_the_fetch_on_the_residual_filter() {
    use datafusion::physical_expr::expressions::in_list;

    let schema = test_source().schema();
    let residual = in_list(
        col("lat", &schema).unwrap(),
        vec![lit(0i32), lit(30i32)],
        &false,
        &schema,
    )
    .unwrap();
    let lon = binary(col("lon", &schema).unwrap(), Operator::Eq, lit(5i32), &schema).unwrap();
    let predicate = binary(lon, Operator::And, residual, &schema).unwrap();
    let filter = FilterExecBuilder::new(predicate, broadcast_source())
        .with_fetch(Some(1))
        .build()
        .unwrap();
    let optimized = optimize_nd(Arc::new(filter));
    let rendered = datafusion::physical_plan::displayable(optimized.as_ref())
        .indent(true)
        .to_string();
    assert!(rendered.contains("NdFilterExec"), "{rendered}");
    assert_eq!(run(optimized).await.unwrap().num_rows(), 1);
}

/// `SELECT 100 / lat ... WHERE lat <> 0`: the division must not see lat = 0.
#[tokio::test]
async fn a_fallible_projection_stays_above_an_nd_filter() {
    let schema = test_source().schema();
    let predicate =
        binary(col("lat", &schema).unwrap(), Operator::NotEq, lit(0i32), &schema).unwrap();
    let divide =
        binary(lit(100i32), Operator::Divide, col("lat", &schema).unwrap(), &schema).unwrap();

    // Evaluated on every cell, the division fails.
    let nd_filter = Arc::new(NdFilterExec::try_new(test_source(), vec![predicate.clone()]).unwrap());
    let nd_projection = Arc::new(
        NdProjectionExec::try_new(nd_filter, vec![(divide.clone(), "q".to_string())]).unwrap(),
    );
    let unsafe_plan = Arc::new(NdBroadcastExec::try_new(nd_projection).unwrap());
    assert!(run(unsafe_plan).await.is_err());

    let filter = Arc::new(FilterExec::try_new(predicate, broadcast_source()).unwrap());
    let original: Arc<dyn ExecutionPlan> = Arc::new(
        ProjectionExec::try_new(
            vec![ProjectionExpr {
                expr: divide,
                alias: "q".to_string(),
            }],
            filter,
        )
        .unwrap(),
    );
    let expected = run(original.clone()).await.unwrap();
    assert_eq!(expected.num_rows(), 16);
    let actual = run(optimize_nd(original)).await.unwrap();
    assert_eq!(actual, expected);
}

/// A projection that cannot fail still sinks below the broadcast.
#[tokio::test]
async fn an_infallible_projection_sinks_over_an_nd_filter() {
    let schema = test_source().schema();
    let filter = Arc::new(FilterExec::try_new(lat_above(&schema, -1), broadcast_source()).unwrap());
    let as_float = datafusion::physical_expr::expressions::cast(
        col("lat", &schema).unwrap(),
        &schema,
        arrow::datatypes::DataType::Float64,
    )
    .unwrap();
    let original: Arc<dyn ExecutionPlan> = Arc::new(
        ProjectionExec::try_new(
            vec![
                ProjectionExpr {
                    expr: as_float,
                    alias: "lat".to_string(),
                },
                ProjectionExpr {
                    expr: col("sst", &schema).unwrap(),
                    alias: "sst".to_string(),
                },
            ],
            filter,
        )
        .unwrap(),
    );
    let expected = run(original.clone()).await.unwrap();
    let optimized = optimize_nd(original);
    let rendered = datafusion::physical_plan::displayable(optimized.as_ref())
        .indent(true)
        .to_string();
    assert!(rendered.contains("NdProjectionExec"), "{rendered}");
    assert_eq!(run(optimized).await.unwrap(), expected);
}
