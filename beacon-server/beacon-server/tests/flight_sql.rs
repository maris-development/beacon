use crate::common;

use std::{collections::HashMap, net::SocketAddr, time::Duration};

use arrow::array::AsArray;
use arrow::datatypes::Schema;
use arrow_flight::sql::{CommandGetDbSchemas, CommandGetTables};
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::IpcMessage;
use futures::TryStreamExt;
use tonic::transport::{Channel, Endpoint, Server};

/// A running loopback Flight SQL server: its address, the server it serves (held
/// so its temp root outlives the server), and the serve task's handle.
pub(crate) struct FlightHarness {
    pub(crate) addr: SocketAddr,
    pub(crate) harness: common::TestServer,
    pub(crate) handle: tokio::task::JoinHandle<()>,
}

/// Spawns a Flight SQL server on an ephemeral loopback port, backed by a fresh
/// ephemeral server. `allow_anonymous` sets the service's anonymous-access policy.
pub(crate) async fn spawn_server(allow_anonymous: bool) -> FlightHarness {
    spawn_server_with(common::config(false), allow_anonymous).await
}

/// [`spawn_server`] over a server built from `config`.
async fn spawn_server_with(
    config: beacon_server_config::Config,
    allow_anonymous: bool,
) -> FlightHarness {
    let tmp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = tmp.local_addr().unwrap().port();
    drop(tmp);

    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let harness = common::server_with(config).await;
    let service =
        beacon_server::flight_sql::flight_service(harness.server.clone(), allow_anonymous).unwrap();

    let handle = tokio::spawn(async move {
        Server::builder()
            .add_service(service)
            .serve(addr)
            .await
            .unwrap();
    });

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        if std::net::TcpStream::connect(addr).is_ok() {
            break;
        }
        if std::time::Instant::now() > deadline {
            panic!("Flight SQL test server did not become ready within 5 seconds");
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    FlightHarness { addr, harness, handle }
}

pub(crate) async fn run_sql_rows(
    runtime: &beacon_server::Server,
    sql: &str,
) -> Vec<arrow::array::RecordBatch> {
    runtime
        .run_query(beacon_core::query::Query::sql(sql.to_string()), beacon_auth::AuthIdentity::system())
        .await
        .expect("query should run")
        .into_record_stream()
        .expect("streamed result")
        .try_collect::<Vec<_>>()
        .await
        .expect("stream should drain")
}

/// The BIGINT that `sql` gives.
async fn read_number(runtime: &beacon_server::Server, sql: &str) -> i64 {
    let rows = run_sql_rows(runtime, sql).await;
    rows[0]
        .column(0)
        .as_primitive::<arrow::datatypes::Int64Type>()
        .value(0)
}

async fn client(addr: SocketAddr) -> FlightSqlServiceClient<Channel> {
    let channel = Endpoint::new(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    FlightSqlServiceClient::new(channel)
}

/// End-to-end federation over a loopback: one Runtime serves `obs` over Flight
/// SQL, and a `remote_obs` table in the same Runtime points back at that port.
/// Querying `remote_obs` pushes a filtered aggregate to the (loopback) remote and
/// streams the reduced result back.
#[tokio::test(flavor = "multi_thread")]
async fn federated_remote_table_pushes_down_and_streams() {
    // Anonymous access on the remote: remote tables connect without credentials.
    let server = spawn_server(true).await;
    let port = server.addr.port();
    let runtime = &server.harness.server;

    // Unique names so the shared process-wide test state can't collide.
    let suffix = uuid::Uuid::new_v4().simple();
    let obs = format!("obs_{suffix}");
    let remote_obs = format!("remote_obs_{suffix}");

    // Seed the "remote" table.
    run_sql_rows(runtime, &format!("CREATE TABLE {obs} (id BIGINT, val DOUBLE)")).await;
    run_sql_rows(
        runtime,
        &format!("INSERT INTO {obs} VALUES (1, 10.0), (2, 20.0), (3, 30.0)"),
    )
    .await;

    // Register a federated remote table pointing at the loopback Flight SQL port.
    // No credentials — the remote allows anonymous access.
    run_sql_rows(
        runtime,
        &format!(
            "CREATE EXTERNAL TABLE {remote_obs} STORED AS REMOTE \
             LOCATION 'beacon://127.0.0.1:{port}/{obs}'"
        ),
    )
    .await;

    // Schema was fetched from the remote at registration: two columns are
    // visible through the catalog (`information_schema.columns`).
    let column_count = run_sql_rows(
        runtime,
        &format!(
            "SELECT count(*) FROM information_schema.columns WHERE table_name = '{remote_obs}'"
        ),
    )
    .await;
    let columns = column_count[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .expect("count is Int64")
        .value(0);
    assert_eq!(columns, 2, "the remote table should expose its two columns");

    // A filtered aggregate over the remote table returns the correct result.
    let batches = run_sql_rows(
        runtime,
        &format!("SELECT count(*) AS c, sum(val) AS s FROM {remote_obs} WHERE id > 1"),
    )
    .await;
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(rows, 1);
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .expect("count column is Int64")
        .value(0);
    assert_eq!(count, 2, "id > 1 should match two rows");

    // The plan federates the scan (pushed to the remote), rather than scanning
    // locally — confirm a federated/virtual node appears in the physical plan.
    let explain = run_sql_rows(
        runtime,
        &format!("EXPLAIN SELECT count(*) FROM {remote_obs} WHERE id > 1"),
    )
    .await;
    let explain_text = arrow::util::pretty::pretty_format_batches(&explain)
        .expect("explain should format")
        .to_string();
    assert!(
        explain_text.contains("Virtual")
            || explain_text.to_lowercase().contains("federat")
            || explain_text.contains("SchemaCast"),
        "expected a federated scan node in the plan, got:\n{explain_text}"
    );

    run_sql_rows(runtime, &format!("DROP TABLE {remote_obs}")).await;
    run_sql_rows(runtime, &format!("DROP TABLE {obs}")).await;

    server.handle.abort();
}

/// A local embedded database with a private temp folder for its query output files.
///
/// Each open deletes the `beacon_out_*` files in its temp folder. A shared folder lets
/// one test delete the output file of a different test.
struct LocalDatabase {
    db: beacon_core::embedded::Database,
    _tmp: tempfile::TempDir,
}

impl std::ops::Deref for LocalDatabase {
    type Target = beacon_core::embedded::Database;

    fn deref(&self) -> &Self::Target {
        &self.db
    }
}

/// Open an in-memory embedded database with its own temp folder.
async fn open_local() -> LocalDatabase {
    use beacon_core::embedded::{Database, DbPath, OpenOptions, PluginsOption};

    let tmp = tempfile::tempdir().expect("create the temp folder");
    let options = OpenOptions::default()
        .with_tmp_dir(tmp.path().to_path_buf())
        .with_plugins(PluginsOption::Disabled);
    let db = Database::open(DbPath::Memory, options)
        .await
        .expect("open local embedded database");
    LocalDatabase { db, _tmp: tmp }
}

/// Collect a query run against a local embedded [`Database`].
pub(crate) async fn run_local(
    db: &beacon_core::embedded::Database,
    sql: &str,
) -> Vec<arrow::array::RecordBatch> {
    db.sql(sql.to_string())
        .await
        .expect("local query should run")
        .into_record_stream()
        .expect("streamed result")
        .try_collect::<Vec<_>>()
        .await
        .expect("stream should drain")
}

/// End-to-end catalog federation: a *separate* embedded Beacon attaches a loopback
/// remote as a catalog, then queries its tables as `remote.<schema>.<table>` — the
/// remote's schemas/tables are enumerated at attach, each table resolves lazily, and
/// a filtered aggregate pushes down to the remote. Detaching stops it resolving.
#[tokio::test(flavor = "multi_thread")]
async fn attached_remote_catalog_resolves_and_queries_tables() {
    // Anonymous access on the remote: attach connects without credentials.
    let server = spawn_server(true).await;
    let port = server.addr.port();
    let runtime = &server.harness.server;

    let suffix = uuid::Uuid::new_v4().simple();
    let obs = format!("obs_{suffix}");

    // Seed the remote table.
    run_sql_rows(runtime, &format!("CREATE TABLE {obs} (id BIGINT, val DOUBLE)")).await;
    run_sql_rows(
        runtime,
        &format!("INSERT INTO {obs} VALUES (1, 10.0), (2, 20.0), (3, 30.0)"),
    )
    .await;

    // A separate, LOCAL embedded database attaches the remote as a catalog.
    let local = open_local().await;
    local
        .attach_remote(
            "remote",
            &format!("beacon://127.0.0.1:{port}"),
            HashMap::new(),
        )
        .await
        .expect("attach should enumerate the remote");
    assert_eq!(local.attached_catalogs(), vec!["remote".to_string()]);

    // The remote table is queryable as `remote.public.<obs>`; the filtered aggregate
    // is pushed to the remote and only the one-row result comes back.
    let batches = run_local(
        &local,
        &format!("SELECT count(*) AS c, sum(val) AS s FROM remote.public.{obs} WHERE id > 1"),
    )
    .await;
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let c = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .expect("count is Int64")
        .value(0);
    let s = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .expect("sum is Float64")
        .value(0);
    assert_eq!(c, 2, "id > 1 matches two rows");
    assert_eq!(s, 50.0, "20.0 + 30.0");

    // The scan federates to the remote rather than running locally.
    let explain = run_local(
        &local,
        &format!("EXPLAIN SELECT count(*) FROM remote.public.{obs} WHERE id > 1"),
    )
    .await;
    let explain_text = arrow::util::pretty::pretty_format_batches(&explain)
        .expect("explain should format")
        .to_string();
    assert!(
        explain_text.contains("Virtual")
            || explain_text.to_lowercase().contains("federat")
            || explain_text.contains("SchemaCast"),
        "expected a federated scan node in the plan, got:\n{explain_text}"
    );

    // Detaching removes it: the catalog list is empty and the table no longer resolves.
    assert!(local.detach("remote").await.expect("detach"));
    assert!(local.attached_catalogs().is_empty());
    assert!(
        local
            .sql(
                format!("SELECT * FROM remote.public.{obs}"),
            )
            .await
            .is_err(),
        "after detach the remote table must not resolve"
    );

    run_sql_rows(runtime, &format!("DROP TABLE {obs}")).await;
    server.handle.abort();
}

/// The same catalog federation, driven entirely from **SQL** (`ATTACH`/`DETACH`) instead of the
/// embedded API — so it works over any SQL entry point (server, CLI, SQLAlchemy). Also pins that
/// a SQL-attached catalog shows up in `attached_catalogs()` (the state is session-derived, so the
/// SQL and embedded paths agree).
#[tokio::test(flavor = "multi_thread")]
async fn sql_attach_and_detach_a_remote_catalog() {
    let server = spawn_server(true).await;
    let port = server.addr.port();
    let runtime = &server.harness.server;

    let suffix = uuid::Uuid::new_v4().simple();
    let obs = format!("obs_{suffix}");
    run_sql_rows(runtime, &format!("CREATE TABLE {obs} (id BIGINT, val DOUBLE)")).await;
    run_sql_rows(runtime, &format!("INSERT INTO {obs} VALUES (1, 10.0), (2, 20.0)")).await;

    let local = open_local().await;

    // ATTACH over SQL, not the embedded method.
    run_local(
        &local,
        &format!("ATTACH 'beacon://127.0.0.1:{port}' AS remote"),
    )
    .await;
    // The SQL-attached catalog is visible through the embedded introspection (shared state).
    assert_eq!(local.attached_catalogs(), vec!["remote".to_string()]);

    let batches = run_local(
        &local,
        &format!("SELECT sum(val) AS s FROM remote.public.{obs}"),
    )
    .await;
    let s = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .expect("sum is Float64")
        .value(0);
    assert_eq!(s, 30.0, "10.0 + 20.0");

    // DETACH over SQL; the catalog is gone and a typo'd detach errors.
    run_local(&local, "DETACH remote").await;
    assert!(local.attached_catalogs().is_empty());
    assert!(
        local
            .sql("DETACH nope")
            .await
            .is_err(),
        "detaching an unattached catalog must error"
    );

    run_sql_rows(runtime, &format!("DROP TABLE {obs}")).await;
    server.handle.abort();
}

/// The outer server has an attached catalog of its own. A `schema.table` name on the outer server
/// always means its own table, so the mirror must not list the tables of the inner server.
#[tokio::test(flavor = "multi_thread")]
async fn attach_lists_only_the_tables_of_the_remote_itself() {
    let inner = spawn_server(true).await;
    run_sql_rows(&inner.harness.server, "CREATE TABLE inner_t (id BIGINT)").await;
    let outer = spawn_server(true).await;
    run_sql_rows(&outer.harness.server, "CREATE TABLE outer_t (id BIGINT)").await;
    let attach_inner = format!("ATTACH 'beacon://127.0.0.1:{}' AS lake", inner.addr.port());
    run_sql_rows(&outer.harness.server, &attach_inner).await;

    let local = open_local().await;
    let attach_outer = format!("ATTACH 'beacon://127.0.0.1:{}' AS remote", outer.addr.port());
    run_local(&local, &attach_outer).await;

    let batches = run_local(
        &local,
        "SELECT table_name FROM information_schema.tables \
         WHERE table_catalog = 'remote' AND table_schema = 'public' ORDER BY table_name",
    )
    .await;
    let mut names = Vec::new();
    for batch in &batches {
        for name in batch.column(0).as_string::<i32>().iter().flatten() {
            names.push(name.to_string());
        }
    }
    // Each server has the table `default`.
    assert_eq!(names, ["default", "outer_t"]);

    inner.handle.abort();
    outer.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn attach_authenticates_with_a_token() {
    let server = spawn_server(false).await;
    let mut client = client(server.addr).await;
    client
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();
    let token = client.token().unwrap();

    let local = open_local().await;
    let attach = format!("ATTACH 'beacon://{}' AS remote WITH ('token' '{token}')", server.addr);
    run_local(&local, &attach).await;
    assert_eq!(local.attached_catalogs(), ["remote"]);
}

/// Attaching a remote that requires authentication: username/password (HTTP Basic) authenticates
/// and lets the catalog resolve, while an anonymous attach is refused. Proves the credential
/// path end to end against a server with anonymous access disabled.
#[tokio::test(flavor = "multi_thread")]
async fn attach_authenticates_with_username_and_password() {
    // Anonymous access disabled: the remote demands credentials.
    let server = spawn_server(false).await;
    let port = server.addr.port();
    let runtime = &server.harness.server;

    let suffix = uuid::Uuid::new_v4().simple();
    let obs = format!("obs_{suffix}");
    run_sql_rows(runtime, &format!("CREATE TABLE {obs} (id BIGINT)")).await;
    run_sql_rows(runtime, &format!("INSERT INTO {obs} VALUES (1), (2), (3)")).await;

    let local = open_local().await;
    let url = format!("beacon://127.0.0.1:{port}");

    // Anonymous attach is rejected — enumeration needs credentials the remote won't waive.
    assert!(
        local
            .attach_remote("nope", &url, HashMap::new())
            .await
            .is_err(),
        "anonymous attach must fail when the remote disallows anonymous access"
    );
    assert!(local.attached_catalogs().is_empty());

    // Username/password authenticates (sent as HTTP Basic).
    local
        .attach_remote(
            "remote",
            &url,
            HashMap::from([
                ("username".to_string(), common::ADMIN_USERNAME.to_string()),
                ("password".to_string(), common::ADMIN_PASSWORD.to_string()),
            ]),
        )
        .await
        .expect("username/password attach should authenticate");
    assert_eq!(local.attached_catalogs(), vec!["remote".to_string()]);

    let batches = run_local(
        &local,
        &format!("SELECT count(*) AS c FROM remote.public.{obs}"),
    )
    .await;
    let c = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .expect("count is Int64")
        .value(0);
    assert_eq!(c, 3);

    run_sql_rows(runtime, &format!("DROP TABLE {obs}")).await;
    server.handle.abort();
}

/// `ATTACH … WITH ('secret' '<name>')` authenticates from a stored `TYPE BEACON` secret rather than
/// inline credentials, and `DROP SECRET` removes it. Runs against a remote with anonymous disabled,
/// so the secret's username/password is what makes the attach succeed.
#[tokio::test(flavor = "multi_thread")]
async fn attach_uses_a_stored_beacon_secret() {
    let server = spawn_server(false).await;
    let port = server.addr.port();
    let runtime = &server.harness.server;

    let suffix = uuid::Uuid::new_v4().simple();
    let obs = format!("obs_{suffix}");
    run_sql_rows(runtime, &format!("CREATE TABLE {obs} (id BIGINT)")).await;
    run_sql_rows(runtime, &format!("INSERT INTO {obs} VALUES (1), (2)")).await;

    let local = open_local().await;

    // Store the remote's credentials as a session BEACON secret, then attach by referencing it.
    run_local(
        &local,
        &format!(
            "CREATE SECRET lake_creds (TYPE BEACON, USERNAME '{}', PASSWORD '{}')",
            common::ADMIN_USERNAME,
            common::ADMIN_PASSWORD
        ),
    )
    .await;
    let secrets = run_local(&local, "SHOW SECRETS").await;
    let secret_type = arrow::util::pretty::pretty_format_batches(&secrets)
        .unwrap()
        .to_string();
    assert!(secret_type.contains("beacon"), "secret type shown: {secret_type}");

    run_local(
        &local,
        &format!("ATTACH 'beacon://127.0.0.1:{port}' AS remote WITH ('secret' 'lake_creds')"),
    )
    .await;
    assert_eq!(local.attached_catalogs(), vec!["remote".to_string()]);

    let batches = run_local(
        &local,
        &format!("SELECT count(*) AS c FROM remote.public.{obs}"),
    )
    .await;
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<arrow::array::Int64Array>()
        .expect("count is Int64")
        .value(0);
    assert_eq!(count, 2, "the attach authenticated via the stored secret");

    // The secret can be removed from the store.
    run_local(&local, "DROP SECRET lake_creds").await;
    assert!(run_local(&local, "SHOW SECRETS").await.iter().all(|b| b.num_rows() == 0));

    run_sql_rows(runtime, &format!("DROP TABLE {obs}")).await;
    server.handle.abort();
}

/// A loopback remote with an `obs` table (`depth` 0 to 9), attached as `lake` by a local
/// embedded database that also holds a one-row local table `one`.
struct AttachedLake {
    server: FlightHarness,
    local: LocalDatabase,
    obs: String,
}

impl AttachedLake {
    async fn new() -> Self {
        let server = spawn_server(true).await;
        let port = server.addr.port();
        let runtime = &server.harness.server;

        let obs = format!("obs_{}", uuid::Uuid::new_v4().simple());
        run_sql_rows(runtime, &format!("CREATE TABLE {obs} (depth BIGINT, val DOUBLE)")).await;
        let rows = (0..10)
            .map(|depth| format!("({depth}, {depth}.5)"))
            .collect::<Vec<_>>()
            .join(", ");
        run_sql_rows(runtime, &format!("INSERT INTO {obs} VALUES {rows}")).await;

        let local = open_local().await;
        run_local(&local, &format!("ATTACH 'beacon://127.0.0.1:{port}' AS lake")).await;
        run_local(&local, "CREATE TABLE one (k BIGINT)").await;
        run_local(&local, "INSERT INTO one VALUES (1)").await;

        Self { server, local, obs }
    }

    /// The fully qualified name of the attached remote table.
    fn remote(&self) -> String {
        format!("lake.public.{}", self.obs)
    }

    /// Run `sql` locally; fail with the query error when it does not run.
    async fn rows(&self, sql: &str) -> Vec<arrow::array::RecordBatch> {
        self.local
            .sql(sql.to_string())
            .await
            .unwrap_or_else(|error| panic!("`{sql}` should run: {error:#}"))
            .into_record_stream()
            .expect("streamed result")
            .try_collect::<Vec<_>>()
            .await
            .unwrap_or_else(|error| panic!("`{sql}` should stream: {error:#}"))
    }

    async fn row_count(&self, sql: &str) -> usize {
        self.rows(sql).await.iter().map(|batch| batch.num_rows()).sum()
    }

    /// Run a `count(*)` query and return the count.
    async fn count(&self, sql: &str) -> i64 {
        let batches = self.rows(sql).await;
        batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow::array::Int64Array>()
            .expect("count is Int64")
            .value(0)
    }

    /// Run `sql` with a CSV output format and return the file contents.
    async fn csv(&self, sql: &str) -> String {
        use beacon_core::query_result::QueryOutput;

        let mut query = beacon_core::query::Query::sql(sql.to_string());
        query.output = Some(
            serde_json::from_value(serde_json::json!({ "format": "csv" })).expect("valid output"),
        );
        let result = self
            .local
            .run_query(query)
            .await
            .unwrap_or_else(|error| panic!("`{sql}` with CSV output should run: {error:#}"));
        match result.query_output {
            QueryOutput::File(file) => {
                std::fs::read_to_string(file.path()).expect("read the CSV output file")
            }
            QueryOutput::Stream(_) => panic!("an output format should yield a file"),
        }
    }

    async fn drop(self) {
        run_sql_rows(&self.server.harness.server, &format!("DROP TABLE {}", self.obs))
            .await;
        self.server.handle.abort();
    }
}

/// A join with a local table must keep the filter on the remote table. The remote side
/// becomes a federated scan below the join, and the filter above it must still apply.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_on_a_remote_table_holds_across_a_join_with_a_local_table() {
    let lake = AttachedLake::new().await;
    let remote = lake.remote();

    assert_eq!(lake.count(&format!("SELECT count(*) FROM {remote} WHERE depth < 2")).await, 2);
    assert_eq!(
        lake.count(&format!("SELECT count(*) FROM {remote} o CROSS JOIN one")).await,
        10,
        "a remote scan with no columns must still count its rows"
    );
    assert_eq!(
        lake.count(&format!(
            "SELECT count(*) FROM {remote} o CROSS JOIN one WHERE o.depth < 2"
        ))
        .await,
        2,
        "a cross join with a one-row table must not change the filtered count"
    );
    assert_eq!(
        lake.count(&format!(
            "SELECT count(*) FROM {remote} o JOIN one ON one.k = 1 WHERE o.depth < 2"
        ))
        .await,
        2,
        "an inner join with a one-row table must not change the filtered count"
    );
    assert_eq!(
        lake.row_count(&format!(
            "SELECT o.depth, one.k FROM {remote} o CROSS JOIN one WHERE o.depth < 2"
        ))
        .await,
        2
    );

    let subquery = format!(
        "SELECT count(*) FROM (SELECT * FROM {remote} WHERE depth < 2) o CROSS JOIN one"
    );
    assert_eq!(lake.count(&subquery).await, 2);

    // The filter goes to the remote with the scan, above the join and in a subquery.
    for sql in [
        format!("SELECT count(*) FROM {remote} o CROSS JOIN one WHERE o.depth < 2"),
        format!("SELECT count(*) FROM {remote} o JOIN one ON one.k = 1 WHERE o.depth < 2"),
        subquery,
    ] {
        let explain = lake.rows(&format!("EXPLAIN {sql}")).await;
        let explain = arrow::util::pretty::pretty_format_batches(&explain).unwrap().to_string();
        let remote_sql = explain
            .lines()
            .find(|line| line.contains("VirtualExecutionPlan"))
            .unwrap_or_else(|| panic!("`{sql}` should scan the remote:\n{explain}"));
        assert!(
            remote_sql.contains("depth < 2"),
            "the remote SQL for `{sql}` should hold the filter:\n{remote_sql}"
        );
    }

    lake.drop().await;
}

/// A remote table read with no filter, aggregate or limit is a bare scan. It must still go
/// to the remote, for all columns and for one column.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_scan_of_a_remote_table_returns_every_row() {
    let lake = AttachedLake::new().await;
    let remote = lake.remote();

    assert_eq!(lake.row_count(&format!("SELECT * FROM {remote}")).await, 10);
    assert_eq!(lake.row_count(&format!("SELECT depth FROM {remote}")).await, 10);
    assert_eq!(lake.row_count(&format!("SELECT * FROM {remote} WHERE true")).await, 10);

    lake.drop().await;
}

/// A remote result can go to a file and into a local table. `COPY`, `INSERT` and
/// `CREATE TABLE AS` stay local, and only their query input goes to the remote.
#[tokio::test(flavor = "multi_thread")]
async fn a_remote_result_writes_to_a_file_and_to_a_local_table() {
    let lake = AttachedLake::new().await;
    let remote = lake.remote();

    let csv = lake.csv(&format!("SELECT * FROM {remote} WHERE depth < 2")).await;
    assert_eq!(csv.lines().count(), 3, "a header and two rows: {csv}");
    let csv = lake.csv(&format!("SELECT * FROM {remote}")).await;
    assert_eq!(csv.lines().count(), 11, "a header and ten rows: {csv}");

    lake.rows(&format!("CREATE TABLE shallow AS SELECT * FROM {remote} WHERE depth < 3"))
        .await;
    assert_eq!(lake.count("SELECT count(*) FROM shallow").await, 3);

    lake.rows(&format!("INSERT INTO shallow SELECT * FROM {remote} WHERE depth = 9"))
        .await;
    assert_eq!(lake.count("SELECT count(*) FROM shallow").await, 4);

    lake.drop().await;
}

/// An outer filter on the alias of a filtered remote subquery must reach the remote as
/// valid SQL.
#[tokio::test(flavor = "multi_thread")]
async fn an_outer_filter_on_a_filtered_remote_subquery_runs() {
    let lake = AttachedLake::new().await;
    let remote = lake.remote();

    let sql = format!(
        "SELECT count(*) FROM (SELECT * FROM {remote} WHERE depth < 2) w WHERE w.depth < 1"
    );
    assert_eq!(lake.count(&sql).await, 1);
    let csv = lake.csv(&sql).await;
    assert_eq!(csv.lines().nth(1), Some("1"), "the count row: {csv}");

    lake.drop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn handshake_execute_and_metadata_work() {
    let server = spawn_server(false).await;
    let mut client = client(server.addr).await;

    client
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();
    assert!(client.token().is_some());

    let flight_info = client
        .execute("SELECT 1 AS value".to_string(), None)
        .await
        .unwrap();
    let ticket = flight_info.endpoint[0].ticket.clone().unwrap();
    let batches = client
        .do_get(ticket)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);

    let catalogs = client.get_catalogs().await.unwrap();
    let catalog_batches = client
        .do_get(catalogs.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(!catalog_batches.is_empty());

    let schemas = client
        .get_db_schemas(CommandGetDbSchemas {
            catalog: None,
            db_schema_filter_pattern: None,
        })
        .await
        .unwrap();
    let schema_batches = client
        .do_get(schemas.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(!schema_batches.is_empty());

    let tables = client
        .get_tables(CommandGetTables {
            catalog: None,
            db_schema_filter_pattern: None,
            table_name_filter_pattern: None,
            table_types: vec![],
            include_schema: false,
        })
        .await
        .unwrap();
    let table_batches = client
        .do_get(tables.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(!table_batches.is_empty());

    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_statement_flow_works() {
    let server = spawn_server(false).await;
    let mut client = client(server.addr).await;

    client
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();

    let mut prepared = client
        .prepare("SELECT 42 AS value".to_string(), None)
        .await
        .unwrap();
    assert_eq!(prepared.dataset_schema().unwrap().fields().len(), 1);

    let flight_info = prepared.execute().await.unwrap();
    let ticket = flight_info.endpoint[0].ticket.clone().unwrap();
    let batches = client
        .do_get(ticket)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);

    prepared.close().await.unwrap();
    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn anonymous_metadata_and_select_work() {
    let server = spawn_server(true).await;
    let mut client = client(server.addr).await;

    let catalogs = client.get_catalogs().await.unwrap();
    let catalog_batches = client
        .do_get(catalogs.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(!catalog_batches.is_empty());

    let flight_info = client
        .execute("SELECT 7 AS value".to_string(), None)
        .await
        .unwrap();
    let ticket = flight_info.endpoint[0].ticket.clone().unwrap();
    let batches = client
        .do_get(ticket)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);

    let mut prepared = client
        .prepare("SELECT 9 AS value".to_string(), None)
        .await
        .unwrap();
    let prepared_info = prepared.execute().await.unwrap();
    let prepared_ticket = prepared_info.endpoint[0].ticket.clone().unwrap();
    let prepared_batches = client
        .do_get(prepared_ticket)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(prepared_batches.len(), 1);
    assert_eq!(prepared_batches[0].num_rows(), 1);

    prepared.close().await.unwrap();
    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn anonymous_write_statement_is_rejected() {
    let server = spawn_server(true).await;
    let mut client = client(server.addr).await;

    let error = client
        .execute(
            "CREATE VIEW anonymous_view AS SELECT 1 AS value".to_string(),
            None,
        )
        .await
        .unwrap_err();
    let error_message = error.to_string();
    assert!(
        error_message.contains("DDL not supported")
            || error_message.contains("anonymous Flight SQL access only supports")
    );

    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_error_does_not_show_the_server_paths() {
    let server = spawn_server(true).await;
    let datasets = server.harness.server.config().data.datasets.clone();
    std::fs::create_dir_all(&datasets).unwrap();
    std::fs::create_dir_all(datasets.join("grid.zarr/temp")).unwrap();
    std::fs::write(datasets.join("grid.zarr/temp/c0"), b"chunk").unwrap();
    let mut client = client(server.addr).await;

    // Windows refuses to open a directory as a file, and the store error names the full path.
    let error = client
        .execute("SELECT * FROM read_parquet(['grid.zarr'])".to_string(), None)
        .await
        .unwrap_err()
        .to_string();
    let root = std::path::absolute(&datasets).unwrap();
    let root = root.to_string_lossy();
    if cfg!(windows) {
        assert!(error.contains("grid.zarr"), "the error names the file: {error}");
    }
    assert!(!error.contains(root.as_ref()), "the error shows a server path: {error}");

    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn wrong_credentials_are_rejected_at_handshake() {
    let server = spawn_server(false).await;
    let mut client = client(server.addr).await;

    let err = client
        .handshake(common::ADMIN_USERNAME, "not-the-password")
        .await
        .expect_err("a wrong password must not authenticate");
    assert!(!err.to_string().is_empty());
    assert!(
        client.token().is_none(),
        "no session token should be issued on a failed handshake"
    );

    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn unauthenticated_execute_is_rejected_when_anonymous_is_off() {
    let server = spawn_server(false).await;
    let mut client = client(server.addr).await;

    // No handshake, anonymous disabled → the statement is refused.
    let err = client
        .execute("SELECT 1".to_string(), None)
        .await
        .expect_err("an unauthenticated query must be rejected when anonymous is off");
    assert!(!err.to_string().is_empty());

    server.handle.abort();
}

/// Flight SQL gives the engine the validator of the caller: a read needs a grant, and a user
/// statement needs the super-user.
#[tokio::test(flavor = "multi_thread")]
async fn flight_reads_and_user_statements_follow_the_roles() {
    let server = spawn_server_with(common::config(true), false).await;
    let mut admin = client(server.addr).await;
    admin
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();
    // The super-user manages users and roles through Flight SQL.
    for sql in [
        "CREATE TABLE flight_open (a BIGINT)",
        "CREATE TABLE flight_secret (a BIGINT)",
        "CREATE ROLE reader",
        "GRANT SELECT ON TABLE flight_open TO ROLE reader",
        "CREATE USER alice WITH PASSWORD 'pw'",
        "GRANT ROLE reader TO USER alice",
    ] {
        admin
            .execute(sql.to_string(), None)
            .await
            .unwrap_or_else(|error| panic!("`{sql}` should run: {error}"));
    }
    let mut alice = client(server.addr).await;
    alice.handshake("alice", "pw").await.unwrap();

    let granted = alice
        .execute("SELECT * FROM flight_open".to_string(), None)
        .await;
    let refused = alice
        .execute("SELECT * FROM flight_secret".to_string(), None)
        .await;
    let escalation = alice
        .execute("GRANT SELECT ON TABLE flight_secret TO ROLE reader".to_string(), None)
        .await;
    let still_refused = alice
        .execute("SELECT * FROM flight_secret".to_string(), None)
        .await;

    assert!(granted.is_ok(), "a granted table reads: {granted:?}");
    assert!(refused.is_err(), "a table without a grant is refused");
    assert!(escalation.is_err(), "only the super-user changes the rules");
    assert!(still_refused.is_err(), "the refused grant has no effect");

    server.handle.abort();
}

/// A client that executes a user statement and then gets its ticket applies the statement once.
#[tokio::test(flavor = "multi_thread")]
async fn a_user_statement_runs_once_when_the_client_gets_the_ticket() {
    let server = spawn_server(false).await;
    let mut admin = client(server.addr).await;
    admin
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();

    let info = admin
        .execute("CREATE USER once WITH PASSWORD 'pw'".to_string(), None)
        .await
        .expect("the statement runs");
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches = admin
        .do_get(ticket)
        .await
        .expect("the ticket gives the empty result, not a second run")
        .try_collect::<Vec<_>>()
        .await
        .expect("the stream ends");
    let mut prepared = admin
        .prepare("CREATE ROLE once_role".to_string(), None)
        .await
        .expect("the prepare step does not run the statement");
    let updated = prepared.execute_update().await;

    assert!(batches.iter().all(|batch| batch.num_rows() == 0));
    assert!(server.harness.server.auth().user_exists("once").await);
    assert!(updated.is_ok(), "the role is created once: {updated:?}");
    let roles = server.harness.server.auth().list_roles();
    assert_eq!(roles.len(), 1, "{roles:?}");

    server.handle.abort();
}

/// Anonymous Flight access needs the anonymous user. With it off in the auth model, a caller
/// without credentials is refused, not given a role-less context that reads everything.
#[tokio::test(flavor = "multi_thread")]
async fn anonymous_flight_access_needs_the_anonymous_user() {
    let mut config = common::config(false);
    config.auth.anonymous_enabled = false;
    let server = spawn_server_with(config, true).await;
    let mut client = client(server.addr).await;

    client
        .execute("SELECT 1".to_string(), None)
        .await
        .expect_err("no anonymous user, so an unauthenticated query must be refused");

    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn execute_over_a_managed_table_returns_the_rows() {
    let server = spawn_server(false).await;
    let runtime = &server.harness.server;

    // Seed a managed table directly against the shared runtime.
    let table = format!("fsql_{}", uuid::Uuid::new_v4().simple());
    run_sql_rows(runtime, &format!("CREATE TABLE {table} (a BIGINT)")).await;
    run_sql_rows(runtime, &format!("INSERT INTO {table} VALUES (1), (2), (3)")).await;

    let mut client = client(server.addr).await;
    client
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();

    let info = client
        .execute(format!("SELECT a FROM {table} ORDER BY a"), None)
        .await
        .unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches = client
        .do_get(ticket)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    let values: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .expect("a is Int64");
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(values, vec![1, 2, 3], "the streamed rows should match the table");

    run_sql_rows(runtime, &format!("DROP TABLE {table}")).await;
    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn get_tables_metadata_includes_a_created_table() {
    let server = spawn_server(false).await;
    let runtime = &server.harness.server;

    let table = format!("meta_{}", uuid::Uuid::new_v4().simple());
    run_sql_rows(runtime, &format!("CREATE TABLE {table} (a BIGINT)")).await;

    let mut client = client(server.addr).await;
    client
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();

    let info = client
        .get_tables(CommandGetTables {
            catalog: None,
            db_schema_filter_pattern: None,
            table_name_filter_pattern: Some(table.clone()),
            table_types: vec![],
            include_schema: true,
        })
        .await
        .unwrap();
    let batches = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();

    let rendered = arrow::util::pretty::pretty_format_batches(&batches)
        .expect("format tables metadata")
        .to_string();
    assert!(
        rendered.contains(&table),
        "get_tables should list the created table `{table}`, got:\n{rendered}"
    );
    let schemas = batches[0]
        .column_by_name("table_schema")
        .expect("a table_schema column")
        .as_binary::<i32>();
    let message = IpcMessage(schemas.value(0).to_vec().into());
    let schema = Schema::try_from(message).expect("a valid schema message");
    assert_eq!(schema.field(0).name(), "a");

    run_sql_rows(runtime, &format!("DROP TABLE {table}")).await;
    server.handle.abort();
}

/// The prepare step does not run a write, and a ticket does not run it a second time.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_runs_once() {
    let server = spawn_server(false).await;
    let runtime = &server.harness.server;
    run_sql_rows(runtime, "CREATE TABLE once AS SELECT 0 AS a").await;
    let mut admin = client(server.addr).await;
    admin
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();
    let update = "UPDATE once SET a = a + 1".to_string();

    let mut prepared = admin.prepare(update.clone(), None).await.unwrap();
    prepared.execute_update().await.unwrap();
    assert_eq!(read_number(runtime, "SELECT a FROM once").await, 1);

    for info in [
        prepared.execute().await.unwrap(),
        admin.execute(update, None).await.unwrap(),
    ] {
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let rows = admin.do_get(ticket).await.unwrap();
        rows.try_collect::<Vec<_>>().await.unwrap();
    }
    assert_eq!(read_number(runtime, "SELECT a FROM once").await, 3);
    server.handle.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_update_inserts_rows() {
    let server = spawn_server(false).await;
    let runtime = &server.harness.server;

    let table = format!("upd_{}", uuid::Uuid::new_v4().simple());
    run_sql_rows(runtime, &format!("CREATE TABLE {table} (a BIGINT)")).await;

    let mut client = client(server.addr).await;
    client
        .handshake(common::ADMIN_USERNAME, common::ADMIN_PASSWORD)
        .await
        .unwrap();

    // A prepared write (DML) executed over Flight SQL as the super-user.
    let mut prepared = client
        .prepare(format!("INSERT INTO {table} VALUES (7), (8)"), None)
        .await
        .unwrap();
    // The affected-row count DataFusion reports for an INSERT is not contractually
    // 2 here (it reports per-statement, not per-row); the row count below is the
    // real proof the write happened.
    let _affected = prepared.execute_update().await.unwrap();
    prepared.close().await.unwrap();

    // The rows really landed.
    let count = read_number(runtime, &format!("SELECT count(*) FROM {table}")).await;
    assert_eq!(count, 2, "the prepared INSERT should have added two rows");

    run_sql_rows(runtime, &format!("DROP TABLE {table}")).await;
    server.handle.abort();
}
