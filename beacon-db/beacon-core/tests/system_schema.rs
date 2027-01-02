//! The `beacon.system` schema: runtime introspection reachable through SQL.
//!
//! These tables replaced `Runtime::get_query_metrics` (and the HTTP routes over
//! it), so the coverage here is what guarantees that information is still
//! obtainable. Functions are not among them: DataFusion's own catalog
//! (`SHOW FUNCTIONS`) is the only one, read through `Runtime::show_functions`.
//!
//! `query_metrics` is the internal managed table `__beacon_query_metrics` under a
//! public name, so the rows a query writes are durable — see
//! `query_metrics_survive_a_restart`.

use crate::common;

use common::{restartable_runtime, runtime, scalar_i64, total_rows, TestRuntime};
use datafusion::arrow::array::{Array, AsArray, StringArray, UInt64Array};
use datafusion::arrow::record_batch::RecordBatch;
use futures::StreamExt;

/// The tables are registered and visible through the standard catalog.
#[tokio::test(flavor = "multi_thread")]
async fn system_tables_are_listed_in_information_schema() {
    let rt = runtime("system-schema-listing").await;

    let batches = rt
        .sql(
            "SELECT table_name FROM information_schema.tables \
             WHERE table_schema = 'system' ORDER BY table_name",
        )
        .await;

    let names: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("table_name is Utf8");
            (0..column.len())
                .map(|i| column.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect();

    assert_eq!(
        names,
        vec![
            "comments",
            "failed_queries",
            "plugins",
            "query_metrics",
            "running_queries",
            "table_sizes"
        ],
        "the system schema should expose exactly these tables"
    );
}

/// `Runtime::show_functions` reads DataFusion's own function catalog and hands
/// back its rows as Arrow — one row per overload signature, which is what the
/// transports shape into a per-name listing.
#[tokio::test(flavor = "multi_thread")]
async fn show_functions_returns_the_function_catalog() {
    let rt = runtime("system-schema-functions").await;

    let batches = rt
        .runtime
        .show_functions()
        .await
        .expect("the function catalog is readable");

    let mut names = Vec::new();
    let mut described_abs = false;
    for batch in &batches {
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .and_then(|array| array.as_string_opt::<i32>())
                .unwrap_or_else(|| panic!("SHOW FUNCTIONS should carry a `{name}` column"))
        };
        let (functions, descriptions) = (column("function_name"), column("description"));
        for row in 0..batch.num_rows() {
            let name = functions.value(row);
            names.push(name.to_string());
            if name == "abs" && !descriptions.is_null(row) {
                described_abs = true;
            }
        }
    }

    assert!(names.iter().any(|name| name == "abs"), "got: {names:?}");
    assert!(described_abs, "`abs` carries its description");
    // One row per overload signature: `abs` alone has several.
    assert!(names.iter().filter(|name| *name == "abs").count() > 1);
}

/// A completed query is observable in `beacon.system.query_metrics`: its row
/// carries the output row count and a populated physical-plan metric tree.
#[tokio::test(flavor = "multi_thread")]
async fn query_metrics_table_records_completed_queries() {
    let rt = runtime("system-schema-query-metrics").await;

    let table = "metrics_src";
    rt.sql(&format!("CREATE TABLE {table} (a BIGINT)")).await;
    rt.sql(&format!("INSERT INTO {table} VALUES (1), (2), (3)"))
        .await;

    // The metrics for a query are consolidated when its stream ends, so this
    // SELECT is fully drained by `rt.sql` before the next statement runs.
    rt.sql(&format!("SELECT a FROM {table}")).await;

    let batches = rt
        .sql(
            "SELECT result_num_rows, node_metrics, query FROM beacon.system.query_metrics \
             WHERE query LIKE '%SELECT a FROM metrics_src%'",
        )
        .await;
    assert_eq!(
        total_rows(&batches),
        1,
        "the completed SELECT should have exactly one metrics row"
    );

    let result_num_rows = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("result_num_rows is UInt64")
        .value(0);
    assert_eq!(
        result_num_rows, 3,
        "the recorded output row count should match the rows the query returned"
    );

    // `node_metrics` is the physical plan's metric tree. It is only non-empty
    // because `run_query` registers the physical plan with the tracker.
    let node_metrics = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("node_metrics is Utf8")
        .value(0);
    let tree: serde_json::Value =
        serde_json::from_str(node_metrics).expect("node_metrics should be valid JSON");
    assert!(
        tree.get("operator").and_then(|v| v.as_str()).is_some(),
        "node_metrics should carry the root operator, got: {tree}"
    );
}

/// The metrics row counts the rows the scans read and names the files they opened.
#[tokio::test(flavor = "multi_thread")]
async fn query_metrics_record_the_scanned_rows_and_files() {
    let rt = runtime("system-schema-scan-metrics").await;
    common::write_file(&rt.datasets_dir().join("m/data.csv"), "a,b\n1,x\n2,y\n3,z\n");

    rt.sql("SELECT a FROM read_csv('m/data.csv') WHERE a > 1").await;

    let batches = rt
        .sql(
            "SELECT input_rows, file_paths FROM beacon.system.query_metrics \
             WHERE query LIKE '%m/data.csv%' AND query NOT LIKE '%query_metrics%'",
        )
        .await;
    assert_eq!(total_rows(&batches), 1, "one metrics row for the scan");

    let input_rows = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("input_rows is UInt64")
        .value(0);
    assert_eq!(input_rows, 3, "the scan read every row of the file");

    let file_paths = batches[0].column(1).as_string::<i32>().value(0).to_string();
    assert!(file_paths.contains("m/data.csv"), "file_paths: {file_paths}");
}

/// The metrics row carries both logical plans — parsed and optimized — because
/// `run_query` registers the plan with the tracker before execution. This is
/// what `EXPLAIN`-style introspection over past queries is built on.
#[tokio::test(flavor = "multi_thread")]
async fn query_metrics_capture_the_logical_plans() {
    let rt = runtime("system-schema-metrics-plans").await;

    rt.sql("CREATE TABLE plan_src (a BIGINT)").await;
    rt.sql("INSERT INTO plan_src VALUES (1)").await;
    rt.sql("SELECT a FROM plan_src WHERE a > 0").await;

    let batches = rt
        .sql(
            "SELECT parsed_logical_plan, optimized_logical_plan \
             FROM beacon.system.query_metrics \
             WHERE query LIKE '%SELECT a FROM plan_src%'",
        )
        .await;
    assert_eq!(total_rows(&batches), 1);

    for (col, name) in [(0, "parsed_logical_plan"), (1, "optimized_logical_plan")] {
        let plan = batches[0]
            .column(col)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("plan columns are Utf8")
            .value(0);
        assert!(
            plan.contains("plan_src"),
            "{name} should render the plan over plan_src, got: {plan:?}"
        );
    }
}

/// `table_sizes` reports the figures of a managed table after each write.
#[tokio::test(flavor = "multi_thread")]
async fn table_sizes_reports_a_managed_table() {
    let rt = runtime("system-schema-table-sizes").await;
    rt.sql("CREATE TABLE sized (id BIGINT)").await;
    rt.sql("INSERT INTO sized VALUES (1), (2), (3)").await;
    rt.sql("INSERT INTO sized VALUES (4), (5)").await;

    let batches = rt
        .sql(
            "SELECT engine, row_count, fragment_count, version_count, bytes_on_disk \
             FROM beacon.system.table_sizes WHERE table_name = 'sized'",
        )
        .await;

    assert_eq!(total_rows(&batches), 1, "one row for the table");
    let batch = &batches[0];
    let figure = |column: usize| {
        batch
            .column(column)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .expect("the figure is UInt64")
            .value(0)
    };
    assert_eq!(batch.column(0).as_string::<i32>().value(0), "lance");
    assert_eq!((figure(1), figure(2), figure(3)), (5, 2, 3));
    assert!(figure(4) > 0, "the table holds bytes");
}

/// `table_sizes` shows the internal tables and leaves out tables that Beacon
/// does not store.
#[tokio::test(flavor = "multi_thread")]
async fn table_sizes_lists_internal_tables_and_no_views() {
    let rt = runtime("system-schema-table-sizes-scope").await;
    rt.sql("CREATE TABLE zeta (id BIGINT)").await;
    rt.sql("CREATE TABLE alpha (id BIGINT)").await;
    rt.sql("CREATE VIEW alpha_view AS SELECT id FROM alpha")
        .await;

    let batches = rt
        .sql("SELECT table_name FROM beacon.system.table_sizes")
        .await;

    let names = common::column_strings(&batches, 0);
    let mut sorted = names.clone();
    sorted.sort();
    assert_eq!(names, sorted, "the rows are in name order");
    assert!(names.iter().any(|name| name == "alpha"));
    assert!(names.iter().any(|name| name == "zeta"));
    assert!(
        names.iter().any(|name| name.starts_with("__beacon_")),
        "the internal tables are listed: {names:?}"
    );
    assert!(!names.iter().any(|name| name == "alpha_view"));
}

/// The system schema is read-only: it rejects `CREATE TABLE` into it.
#[tokio::test(flavor = "multi_thread")]
async fn system_schema_rejects_writes() {
    let rt = runtime("system-schema-read-only").await;

    let err = rt
        .try_sql("CREATE TABLE beacon.system.intruder (a BIGINT)")
        .await
        .err()
        .expect("creating a table in the system schema should fail");
    assert!(
        err.to_string().contains("read-only") || err.to_string().contains("system"),
        "unexpected error: {err}"
    );
}

/// A validator can refuse the whole schema, with the facts that the engine gives it.
#[tokio::test(flavor = "multi_thread")]
async fn a_validator_can_refuse_the_system_schema() {
    let rt = runtime("system-schema-auth-gate").await;

    for sql in [
        // The rest of the schema is no more readable: query_metrics carries the
        // text and plans of what other users ran.
        "SELECT count(*) FROM beacon.system.query_metrics",
        "SELECT * FROM beacon.system.table_sizes",
        // Reached indirectly: the gate matches the scan, not the statement shape.
        "SELECT count(*) FROM (SELECT * FROM beacon.system.comments)",
    ] {
        let err = rt
            .try_sql_as(sql, common::unprivileged())
            .await
            .err()
            .unwrap_or_else(|| panic!("non-super read should be rejected: {sql}"));
        assert!(
            err.to_string().contains("super-user"),
            "expected a super-user error for `{sql}`, got: {err}"
        );
    }

    // `information_schema` is no more readable than `beacon.system`, and function
    // documentation stays available to every caller through the accessor the
    // transports use, which reads that catalog as the engine.
    assert!(rt
        .try_sql_as(
            "SELECT count(*) FROM information_schema.routines",
            common::unprivileged()
        )
        .await
        .is_err_and(|err| err.to_string().contains("super-user")));
    assert!(!rt
        .runtime
        .show_functions()
        .await
        .expect("the function catalog is readable")
        .is_empty());
}

/// Metrics are persisted, not held in memory: a query recorded before a restart
/// is still readable after one, through both the SQL name and the accessor the
/// transports use.
#[tokio::test(flavor = "multi_thread")]
async fn query_metrics_survive_a_restart() {
    let rt = restartable_runtime("system-schema-metrics-restart", |builder| builder).await;

    rt.sql("CREATE TABLE persisted_src (a BIGINT)").await;
    rt.sql("INSERT INTO persisted_src VALUES (1), (2)").await;
    rt.sql("SELECT a FROM persisted_src").await;

    let batches = rt
        .sql(
            "SELECT query_id, username FROM beacon.system.query_metrics \
             WHERE query LIKE '%SELECT a FROM persisted_src%' \
               AND finished_at IS NOT NULL",
        )
        .await;
    assert_eq!(total_rows(&batches), 1, "the SELECT should be recorded");
    assert_eq!(
        common::column_strings(&batches, 1),
        vec![beacon_core::plan_validator::ALLOW_ALL_CALLER],
        "the row names the principal that ran the query"
    );
    let query_id: uuid::Uuid = common::column_strings(&batches, 0)[0]
        .parse()
        .expect("query_id is a uuid");

    let rt = rt.restart().await;

    // The row is still there after the restart. Matched on the id, not the query
    // text: reading the metrics table is itself a query, so a `LIKE` over the text
    // also matches the read that went looking for it.
    assert_eq!(
        scalar_i64(
            &rt.sql(&format!(
                "SELECT count(*) FROM beacon.system.query_metrics WHERE query_id = '{query_id}'"
            ))
            .await,
        ),
        1,
        "recorded metrics should survive a restart"
    );

    // …and reachable by id through the accessor the HTTP layer uses.
    let rows = rt
        .runtime
        .get_query_metrics(query_id)
        .await
        .expect("reading metrics by id succeeds");
    assert_eq!(total_rows(&rows), 1, "the id should resolve to its row");

    // An unknown id resolves to nothing rather than erroring.
    let unknown = rt
        .runtime
        .get_query_metrics(uuid::Uuid::nil())
        .await
        .expect("reading an unknown id succeeds");
    assert_eq!(total_rows(&unknown), 0);
}

/// The rows of `beacon.system.failed_queries` whose text contains `text`.
async fn failed_queries(rt: &TestRuntime, text: &str) -> Vec<RecordBatch> {
    rt.sql(&format!(
        "SELECT username, error, query, query_id FROM beacon.system.failed_queries \
         WHERE query LIKE '%{text}%'"
    ))
    .await
}

/// Runs `sql` and drains its result. Gives the error message.
async fn error_of(rt: &TestRuntime, sql: &str) -> String {
    let query = beacon_core::query::Query::sql(sql.to_string());
    let result = match rt.runtime.run_query(query, rt.admin()).await {
        Ok(result) => result,
        Err(error) => return error.to_string(),
    };
    let mut stream = result.into_record_stream().unwrap();
    while let Some(batch) = stream.next().await {
        if let Err(error) = batch {
            // A caller can poll once more after the error.
            assert!(!matches!(stream.next().await, Some(Ok(_))));
            return error.to_string();
        }
    }
    panic!("`{sql}` did not fail");
}

/// A query that fails is in the list with its error, and not with the finished queries.
#[tokio::test(flavor = "multi_thread")]
async fn failed_queries_record_the_error() {
    let rt = restartable_runtime("system-schema-failed", |builder| builder).await;

    let planning = error_of(&rt, "SELECT no_such_column AS fail_plan FROM (SELECT 1 AS a)").await;
    // The rows are only known to be wrong while the query runs.
    let running = error_of(
        &rt,
        "SELECT 1 / (value - 9) AS fail_run FROM generate_series(1, 20)",
    )
    .await;

    let rt = rt.restart().await;
    for (text, error) in [("fail_plan", planning), ("fail_run", running)] {
        let rows = failed_queries(&rt, text).await;
        // The reads of the list complete, so they are not in it.
        assert_eq!(total_rows(&rows), 1, "{text}");
        assert_eq!(
            common::column_strings(&rows, 0),
            vec![beacon_core::plan_validator::ALLOW_ALL_CALLER]
        );
        assert_eq!(common::column_strings(&rows, 1), vec![error]);
        let id = common::column_strings(&rows, 3)[0].parse().unwrap();
        let finished = rt.runtime.get_query_metrics(id).await.unwrap();
        assert_eq!(total_rows(&finished), 0, "{text} did not finish");
    }
}

/// A client such as Flight SQL asks for the schema first, and stops at the error.
#[tokio::test(flavor = "multi_thread")]
async fn failed_queries_record_an_error_of_the_schema_request() {
    let rt = runtime("system-schema-failed-schema").await;
    let query = beacon_core::query::Query::sql("SELECT fail_schema FROM nothing".to_string());
    rt.runtime
        .result_schema(query, rt.admin())
        .await
        .unwrap_err();
    assert_eq!(total_rows(&failed_queries(&rt, "fail_schema").await), 1);
}

/// The query that reads the list of live queries is in the list.
#[tokio::test(flavor = "multi_thread")]
async fn running_queries_lists_the_query_that_reads_it() {
    let rt = runtime("system-schema-running-queries").await;

    let batches = rt
        .sql("SELECT * FROM beacon.system.running_queries")
        .await;

    assert_eq!(total_rows(&batches), 1);
    let batch = batches.iter().find(|batch| batch.num_rows() == 1).unwrap();
    let names: Vec<&str> = batch
        .schema_ref()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(
        names,
        [
            "query_id",
            "username",
            "state",
            "started_at",
            "elapsed_ms",
            "cpu_time_ms",
            "input_rows",
            "input_bytes",
            "result_num_rows",
            "query",
        ]
    );
    assert_eq!(common::column_strings(&batches, 2), vec!["running".to_string()]);
    let query = &common::column_strings(&batches, 9)[0];
    assert!(query.contains("beacon.system.running_queries"), "{query}");
    let query_id = &common::column_strings(&batches, 0)[0];
    assert!(uuid::Uuid::parse_str(query_id).is_ok(), "{query_id}");
}
