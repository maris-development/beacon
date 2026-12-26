//! A stored catalog comes back after a restart. These tests use a live remote over Flight SQL.
//!
//! The tests without a remote are in `beacon-core/tests/stored_catalogs.rs`.

use crate::common;
use crate::flight_sql::{run_local, run_sql_rows, spawn_server, FlightHarness};

use std::path::PathBuf;
use std::time::Duration;

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use beacon_core::embedded::{Database, DbPath, OpenOptions, PluginsOption, RemoteCredential};
use tokio::sync::watch;

const KEY: [u8; 32] = [7; 32];

/// A remote with the table `obs_...` of 3 rows.
struct Remote {
    server: FlightHarness,
    obs: String,
}

impl Remote {
    async fn new(allow_anonymous: bool) -> Self {
        let server = spawn_server(allow_anonymous).await;
        let obs = format!("obs_{}", uuid::Uuid::new_v4().simple());
        let remote = Self { server, obs };
        remote
            .run(&format!("CREATE TABLE {} (id BIGINT)", remote.obs))
            .await;
        remote
            .run(&format!("INSERT INTO {} VALUES (1), (2), (3)", remote.obs))
            .await;
        remote
    }

    async fn run(&self, sql: &str) {
        run_sql_rows(&self.server.harness.server, sql).await;
    }

    fn url(&self) -> String {
        format!("beacon://{}", self.server.addr)
    }

    /// A count of the rows of the remote table, through the catalog `lake`.
    fn count(&self) -> String {
        format!("SELECT count(*) FROM lake.public.{}", self.obs)
    }

    async fn stop(self) {
        self.run(&format!("DROP TABLE {}", self.obs)).await;
        self.server.handle.abort();
    }
}

/// What a [`Proxy`] does with a new connection.
#[derive(Clone, Copy, PartialEq)]
enum Gate {
    Open,
    /// Keep the connection, but send nothing until the gate changes.
    Hold,
    Closed,
}

/// A TCP proxy before a remote, so a test can delay or refuse its connections.
struct Proxy {
    url: String,
    gate: watch::Sender<Gate>,
}

impl Proxy {
    async fn new(remote: &Remote) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("beacon://{}", listener.local_addr().unwrap());
        let (gate, state) = watch::channel(Gate::Open);
        let target = remote.server.addr;
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut state = state.clone();
                tokio::spawn(async move {
                    let Ok(gate) = state.wait_for(|gate| *gate != Gate::Hold).await.map(|g| *g)
                    else {
                        return;
                    };
                    if gate == Gate::Open {
                        let mut upstream = tokio::net::TcpStream::connect(target).await.unwrap();
                        let _ = tokio::io::copy_bidirectional(&mut socket, &mut upstream).await;
                    }
                });
            }
        });
        Self { url, gate }
    }

    fn set(&self, gate: Gate) {
        self.gate.send_replace(gate);
    }
}

/// The folder of a local database that a test opens again and again.
struct LocalFile {
    dir: tempfile::TempDir,
}

impl LocalFile {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
        }
    }

    fn options(&self) -> OpenOptions {
        OpenOptions::default()
            .with_tmp_dir(self.dir.path().to_path_buf())
            .with_plugins(PluginsOption::Disabled)
    }

    async fn open_with(&self, options: OpenOptions) -> Database {
        let path: PathBuf = self.dir.path().join("beacon.db");
        Database::open(DbPath::File(path), options).await.unwrap()
    }

    async fn open(&self) -> Database {
        self.open_with(self.options()).await
    }

    async fn open_with_key(&self, key: [u8; 32]) -> Database {
        self.open_with(self.options().with_secrets_key(key)).await
    }
}

/// The `definition` of each stored catalog.
async fn definitions(db: &Database) -> Vec<String> {
    let mut rows = Vec::new();
    for batch in run_local(db, "SELECT definition FROM __beacon_catalogs").await {
        for text in batch.column(0).as_string::<i32>().iter() {
            rows.push(text.unwrap().to_string());
        }
    }
    rows
}

async fn count(db: &Database, sql: &str) -> i64 {
    run_local(db, sql).await[0]
        .column(0)
        .as_primitive::<Int64Type>()
        .value(0)
}

async fn error_of(db: &Database, sql: &str) -> String {
    match db.sql(sql.to_string()).await {
        Ok(_) => panic!("`{sql}` should fail"),
        Err(error) => format!("{error:#}"),
    }
}

fn attach_with_password(url: &str, password: &str) -> String {
    format!(
        "ATTACH '{url}' AS lake WITH ('username' '{}', 'password' '{password}')",
        common::ADMIN_USERNAME
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stored_catalog_is_back_after_a_restart() {
    let remote = Remote::new(true).await;
    let file = LocalFile::new();
    let attach = format!("ATTACH '{}' AS lake", remote.url());

    let db = file.open().await;
    run_local(&db, &attach).await;
    let expected = format!(r#"{{"url":"{}","options":{{}}}}"#, remote.url());
    assert_eq!(definitions(&db).await, [expected]);
    drop(db);

    let db = file.open().await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    let tables = "SELECT count(*) FROM information_schema.tables \
                  WHERE table_catalog = 'lake' AND table_schema = 'public'";
    assert!(
        count(&db, tables).await > 0,
        "the start reads the list of tables"
    );
    // A script can run the same statement after each start.
    run_local(&db, &attach).await;
    assert_eq!(definitions(&db).await.len(), 1);
    drop(db);

    let db = file.open_with(file.options().with_read_only(true)).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    assert!(error_of(&db, "DETACH lake").await.contains("read-only"));
    drop(db);

    let db = file.open().await;
    run_local(&db, "DETACH lake").await;
    assert!(definitions(&db).await.is_empty());
    drop(db);
    assert!(file.open().await.attached_catalogs().is_empty());
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_inline_password_is_stored_encrypted() {
    let remote = Remote::new(false).await;
    let file = LocalFile::new();
    let attach = attach_with_password(&remote.url(), common::ADMIN_PASSWORD);

    let db = file.open_with_key(KEY).await;
    run_local(&db, &attach).await;
    let stored = definitions(&db).await;
    assert!(stored[0].contains("encrypted"), "{stored:?}");
    assert!(!stored[0].contains(common::ADMIN_PASSWORD), "{stored:?}");
    drop(db);

    let db = file.open_with_key(KEY).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    // A wrong password keeps the catalog and its row.
    error_of(&db, &attach_with_password(&remote.url(), "wrong-password")).await;
    assert_eq!(definitions(&db).await, stored);
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);

    // Another key cannot read the password, and the same ATTACH stores it again.
    let db = file.open_with_key([8; 32]).await;
    let error = error_of(&db, &remote.count()).await;
    assert!(
        error.contains("its credential is not usable; run the same ATTACH again"),
        "{error}"
    );
    run_local(&db, &attach).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);
    let db = file.open_with_key([8; 32]).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_key_the_password_is_stored_as_clear_text() {
    let remote = Remote::new(false).await;
    let file = LocalFile::new();
    let attach = attach_with_password(&remote.url(), common::ADMIN_PASSWORD);
    let db = file.open().await;
    run_local(&db, &attach).await;
    let stored = definitions(&db).await;
    assert!(stored[0].contains(common::ADMIN_PASSWORD), "{stored:?}");
    drop(db);

    let db = file.open().await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);

    // The same ATTACH with a key encrypts it.
    let db = file.open_with_key(KEY).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    run_local(&db, &attach).await;
    let stored = definitions(&db).await;
    assert!(!stored[0].contains(common::ADMIN_PASSWORD), "{stored:?}");
    drop(db);
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_url_can_hold_the_username_and_the_password() {
    let remote = Remote::new(false).await;
    let file = LocalFile::new();
    let db = file.open_with_key(KEY).await;
    let login = format!("{}:{}@", common::ADMIN_USERNAME, common::ADMIN_PASSWORD);
    let url = remote.url().replace("beacon://", &format!("beacon://{login}"));
    run_local(&db, &format!("ATTACH '{url}' AS lake")).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    let stored = definitions(&db).await;
    assert!(!stored[0].contains(common::ADMIN_PASSWORD), "{stored:?}");

    // The credentials are not a part of the target, so this is the same ATTACH.
    run_local(&db, &attach_with_password(&remote.url(), common::ADMIN_PASSWORD)).await;
    drop(db);

    let db = file.open_with_key(KEY).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);
    remote.stop().await;
}

/// A reverse proxy can serve Beacon under a path.
#[tokio::test(flavor = "multi_thread")]
async fn a_url_can_hold_a_path() {
    let remote = Remote::new(true).await;
    let service =
        beacon_server::flight_sql::flight_service(remote.server.harness.server.clone(), true)
            .unwrap();
    let flight = tonic::service::Routes::new(service).into_axum_router();
    let routes = axum::Router::new().nest("/gate/beacon", flight);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let incoming = tonic::transport::server::TcpIncoming::from(listener);
    let gate = tokio::spawn(
        tonic::transport::Server::builder()
            .add_routes(routes.into())
            .serve_with_incoming(incoming),
    );

    let file = LocalFile::new();
    let db = file.open().await;
    let attach = format!("ATTACH 'beacon://{address}/gate/beacon/' AS lake");
    run_local(&db, &attach).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);

    let db = file.open().await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);
    gate.abort();
    remote.stop().await;
}

/// The secret is gone after a restart, so the row holds its credential and not its name.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_secret_attaches_the_catalog_again() {
    let remote = Remote::new(false).await;
    for key in [Some(KEY), None] {
        let file = LocalFile::new();
        let mut options = file.options();
        if let Some(key) = key {
            options = options.with_secrets_key(key);
        }
        let db = file.open_with(options.clone()).await;
        run_local(
            &db,
            &format!(
                "CREATE SECRET login (TYPE BEACON, USERNAME '{}', PASSWORD '{}')",
                common::ADMIN_USERNAME,
                common::ADMIN_PASSWORD
            ),
        )
        .await;
        let attach = format!("ATTACH '{}' AS lake WITH ('secret' 'login')", remote.url());
        run_local(&db, &attach).await;
        let stored = definitions(&db).await;
        let clear = stored[0].contains(common::ADMIN_PASSWORD);
        assert_eq!(clear, key.is_none(), "{stored:?}");
        drop(db);

        let db = file.open_with(options).await;
        assert_eq!(count(&db, &remote.count()).await, 3);
        drop(db);
    }
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_persistent_secret_attaches_the_catalog_again() {
    let remote = Remote::new(false).await;
    let file = LocalFile::new();
    let db = file.open_with_key(KEY).await;
    // The Rust function gets the name of the secret only through the statement.
    run_local(
        &db,
        &attach_with_password(&remote.url(), common::ADMIN_PASSWORD),
    )
    .await;
    run_local(
        &db,
        &format!(
            "CREATE PERSISTENT SECRET login (TYPE BEACON, USERNAME '{}', PASSWORD '{}')",
            common::ADMIN_USERNAME,
            common::ADMIN_PASSWORD
        ),
    )
    .await;
    let attach = format!("ATTACH '{}' AS lake WITH ('secret' 'login')", remote.url());
    run_local(&db, &attach).await;
    let stored = definitions(&db).await;
    assert_eq!(stored.len(), 1);
    assert!(
        stored[0].contains(r#""credential":{"secret":"login"}"#),
        "{stored:?}"
    );
    drop(db);

    let db = file.open_with_key(KEY).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_same_attach_reads_the_tables_again() {
    let remote = Remote::new(true).await;
    let db = LocalFile::new();
    let db = db.open().await;
    let attach = format!("ATTACH '{}' AS lake", remote.url());
    run_local(&db, &attach).await;

    let new_table = format!("new_{}", remote.obs);
    remote
        .run(&format!("CREATE TABLE {new_table} (id BIGINT)"))
        .await;
    run_local(&db, &attach).await;
    assert_eq!(
        count(
            &db,
            &format!("SELECT count(*) FROM lake.public.{new_table}")
        )
        .await,
        0
    );
    assert_eq!(definitions(&db).await.len(), 1);

    let error = error_of(&db, &format!("{attach} WITH ('tls' 'true')")).await;
    assert!(
        error.contains("a catalog named 'lake' is attached already"),
        "{error}"
    );
    remote.run(&format!("DROP TABLE {new_table}")).await;
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn detach_works_without_the_internal_table() {
    let remote = Remote::new(true).await;
    let file = LocalFile::new();
    let db = file.open().await;
    let attach = format!("ATTACH '{}' AS lake", remote.url());
    run_local(&db, &attach).await;
    run_local(&db, "DROP TABLE __beacon_catalogs").await;
    run_local(&db, "DETACH lake").await;
    assert!(db.attached_catalogs().is_empty());
    run_local(&db, &attach).await;
    assert_eq!(definitions(&db).await.len(), 1);
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detach_during_the_same_attach_wins() {
    let remote = Remote::new(true).await;
    let proxy = Proxy::new(&remote).await;
    let file = LocalFile::new();
    let db = file.open().await;
    let attach = format!("ATTACH '{}' AS lake", proxy.url);
    run_local(&db, &attach).await;

    proxy.set(Gate::Hold);
    let second = {
        let runtime = db.runtime().clone();
        let query = beacon_core::query::Query::sql(attach.clone());
        tokio::spawn(async move {
            let all = beacon_core::plan_validator::allow_all();
            runtime.run_query(query, all).await.map(|_| ())
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    run_local(&db, "DETACH lake").await;
    proxy.set(Gate::Open);
    let error = format!("{:#}", second.await.unwrap().unwrap_err());
    assert!(
        error.contains("the catalog 'lake' changed during the ATTACH"),
        "{error}"
    );
    assert!(db.attached_catalogs().is_empty());
    assert!(definitions(&db).await.is_empty());
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_attach_leaves_nothing() {
    let remote = Remote::new(true).await;
    let proxy = Proxy::new(&remote).await;
    proxy.set(Gate::Hold);
    let file = LocalFile::new();
    let db = file.open().await;
    let runtime = db.runtime().clone();
    let query = beacon_core::query::Query::sql(format!("ATTACH '{}' AS lake", proxy.url));
    let attach = tokio::spawn(async move {
        let all = beacon_core::plan_validator::allow_all();
        runtime.run_query(query, all).await.map(|_| ())
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    for running in db.runtime().running_queries() {
        assert!(db.runtime().cancel_query(running.query_id));
    }
    assert!(attach.await.unwrap().is_err());
    proxy.set(Gate::Open);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(db.attached_catalogs().is_empty());
    assert!(definitions(&db).await.is_empty());
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_attaches_a_remote_that_comes_back() {
    let remote = Remote::new(true).await;
    let proxy = Proxy::new(&remote).await;
    let file = LocalFile::new();
    let db = file.open().await;
    run_local(&db, &format!("ATTACH '{}' AS lake", proxy.url)).await;
    drop(db);

    proxy.set(Gate::Closed);
    let db = file.open().await;
    let error = error_of(&db, &remote.count()).await;
    assert!(
        error.contains("the connection to the remote failed"),
        "{error}"
    );
    proxy.set(Gate::Open);
    // The next try is 10 seconds after the failure.
    tokio::time::sleep(Duration::from_millis(10_500)).await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    remote.stop().await;
}

/// The start still connects `lake` when the script runs its `ATTACH`.
#[tokio::test(flavor = "multi_thread")]
async fn the_same_attach_works_during_the_connect_of_the_start() {
    let remote = Remote::new(true).await;
    let proxy = Proxy::new(&remote).await;
    let file = LocalFile::new();
    let attach = format!("ATTACH '{}' AS lake", proxy.url);
    let db = file.open().await;
    run_local(&db, &attach).await;
    drop(db);

    proxy.set(Gate::Hold);
    let db = file.open().await;
    let open_later = {
        let gate = proxy.gate.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(500)).await;
            gate.send_replace(Gate::Open);
        })
    };
    run_local(&db, &attach).await;
    open_later.await.unwrap();
    assert_eq!(count(&db, &remote.count()).await, 3);
    assert_eq!(definitions(&db).await.len(), 1);
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rust_function_stores_the_attach() {
    let remote = Remote::new(true).await;
    let file = LocalFile::new();
    let db = file.open().await;
    db.attach_remote("lake", &remote.url(), RemoteCredential::Anonymous, false)
        .await
        .unwrap();
    drop(db);
    let db = file.open().await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    assert!(db.detach("lake").await.unwrap());
    assert!(!db.detach("lake").await.unwrap());
    drop(db);
    assert!(file.open().await.attached_catalogs().is_empty());
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_detach_during_the_connect_of_the_start_wins() {
    let remote = Remote::new(true).await;
    let proxy = Proxy::new(&remote).await;
    let file = LocalFile::new();
    let db = file.open().await;
    run_local(&db, &format!("ATTACH '{}' AS lake", proxy.url)).await;
    drop(db);

    proxy.set(Gate::Hold);
    let db = file.open().await;
    run_local(&db, "DETACH lake").await;
    proxy.set(Gate::Open);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(db.attached_catalogs().is_empty());
    assert!(definitions(&db).await.is_empty());
    remote.stop().await;
}

/// The internal table gets other columns during the connect, so the row does not store.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_save_detaches_the_catalog() {
    let remote = Remote::new(true).await;
    let proxy = Proxy::new(&remote).await;
    proxy.set(Gate::Hold);
    let file = LocalFile::new();
    let db = file.open().await;
    let runtime = db.runtime().clone();
    let query = beacon_core::query::Query::sql(format!("ATTACH '{}' AS lake", proxy.url));
    let attach = tokio::spawn(async move {
        let all = beacon_core::plan_validator::allow_all();
        runtime.run_query(query, all).await.map(|_| ())
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    run_local(&db, "DROP TABLE __beacon_catalogs").await;
    run_local(&db, "CREATE TABLE __beacon_catalogs (other BIGINT)").await;
    proxy.set(Gate::Open);
    let error = format!("{:#}", attach.await.unwrap().unwrap_err());
    assert!(
        error.contains("failed to store the catalog 'lake'"),
        "{error}"
    );
    assert!(db.attached_catalogs().is_empty());
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_remote_can_have_many_names() {
    let remote = Remote::new(true).await;
    let file = LocalFile::new();
    let db = file.open_with_key(KEY).await;
    // Each name has its own credential.
    run_local(
        &db,
        &attach_with_password(&remote.url(), common::ADMIN_PASSWORD),
    )
    .await;
    run_local(&db, &format!("ATTACH '{}' AS open_lake", remote.url())).await;
    drop(db);

    let db = file.open_with_key(KEY).await;
    assert_eq!(db.attached_catalogs(), ["lake", "open_lake"]);
    let stored = definitions(&db).await;
    assert_eq!(stored.len(), 2);
    let mut encrypted = 0;
    for definition in &stored {
        if definition.contains("encrypted") {
            encrypted += 1;
        }
    }
    assert_eq!(encrypted, 1, "{stored:?}");
    let join = format!(
        "SELECT count(*) FROM lake.public.{obs} a JOIN open_lake.public.{obs} b ON a.id = b.id",
        obs = remote.obs
    );
    assert_eq!(count(&db, &join).await, 3);

    run_local(&db, "DETACH open_lake").await;
    assert_eq!(count(&db, &remote.count()).await, 3);
    drop(db);
    let db = file.open_with_key(KEY).await;
    assert_eq!(db.attached_catalogs(), ["lake"]);
    drop(db);
    remote.stop().await;
}

/// The count of `v` in the listing of the local tables.
const LISTED: &str = "SELECT count(*) FROM information_schema.tables \
                      WHERE table_catalog = 'beacon' AND table_name = 'v'";

#[tokio::test(flavor = "multi_thread")]
async fn a_view_over_an_attached_table_is_back_after_a_restart() {
    let remote = Remote::new(true).await;
    let file = LocalFile::new();
    let db = file.open().await;
    run_local(&db, &format!("ATTACH '{}' AS lake", remote.url())).await;
    let view = format!("CREATE VIEW v AS SELECT id FROM lake.public.{}", remote.obs);
    run_local(&db, &view).await;
    drop(db);

    let db = file.open().await;
    assert_eq!(count(&db, LISTED).await, 1);
    assert_eq!(count(&db, "SELECT count(*) FROM v").await, 3);
    drop(db);
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_view_loads_when_its_remote_is_back() {
    let remote = Remote::new(true).await;
    let proxy = Proxy::new(&remote).await;
    let file = LocalFile::new();
    let db = file.open().await;
    run_local(&db, &format!("ATTACH '{}' AS lake", proxy.url)).await;
    let view = format!("CREATE VIEW v AS SELECT id FROM lake.public.{}", remote.obs);
    run_local(&db, &view).await;
    drop(db);

    proxy.set(Gate::Closed);
    let db = file.open().await;
    let error = error_of(&db, "SELECT count(*) FROM v").await;
    let reason = "the catalog 'lake' is not available: the connection to the remote failed";
    assert!(error.contains(reason), "{error}");
    run_local(&db, "SELECT * FROM information_schema.columns").await;

    proxy.set(Gate::Open);
    // The next try is 10 seconds after the failure.
    tokio::time::sleep(Duration::from_millis(10_500)).await;
    assert_eq!(count(&db, "SELECT count(*) FROM v").await, 3);
    assert_eq!(count(&db, LISTED).await, 1);
    drop(db);
    remote.stop().await;
}
