//! A stored catalog comes back after a restart. These tests use a live remote over Flight SQL.
//!
//! The tests without a remote are in `beacon-core/tests/stored_catalogs.rs`.

use crate::common::{ADMIN_PASSWORD, ADMIN_USERNAME};
use crate::flight_sql::{run_local, run_sql_rows, spawn_server, FlightHarness};

use std::collections::HashMap;

use arrow::array::AsArray;
use arrow::datatypes::Int64Type;
use beacon_core::embedded::{Database, DbPath, OpenOptions, PluginsOption};
use tempfile::TempDir;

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
        remote.run("CREATE TABLE {obs} (id BIGINT)").await;
        remote.run("INSERT INTO {obs} VALUES (1), (2), (3)").await;
        remote
    }

    /// Runs `sql` on the remote, with the name of its table in place of `{obs}`.
    async fn run(&self, sql: &str) {
        run_sql_rows(
            &self.server.harness.server,
            &sql.replace("{obs}", &self.obs),
        )
        .await;
    }

    fn url(&self) -> String {
        format!("beacon://{}", self.server.addr)
    }

    /// The row count of the remote table, through the attached `catalog`.
    async fn count(&self, db: &Database, catalog: &str) -> i64 {
        let sql = format!("SELECT count(*) FROM {catalog}.public.{}", self.obs);
        run_local(db, &sql).await[0]
            .column(0)
            .as_primitive::<Int64Type>()
            .value(0)
    }

    async fn stop(self) {
        self.run("DROP TABLE {obs}").await;
        self.server.handle.abort();
    }
}

fn options(dir: &TempDir) -> OpenOptions {
    OpenOptions::default()
        .with_tmp_dir(dir.path().to_path_buf())
        .with_plugins(PluginsOption::Disabled)
}

async fn open(dir: &TempDir, options: OpenOptions) -> Database {
    let path = DbPath::File(dir.path().join("beacon.db"));
    Database::open(path, options).await.unwrap()
}

/// The definition of the only stored catalog.
async fn definition(db: &Database) -> String {
    let rows = run_local(db, "SELECT definition FROM __beacon_catalogs").await;
    rows[0].column(0).as_string::<i32>().value(0).to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remote_is_back_after_a_restart() {
    let remote = Remote::new(true).await;
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, options(&dir)).await;
    db.attach_remote("lake", &remote.url(), HashMap::new())
        .await
        .unwrap();
    drop(db);

    let db = open(&dir, options(&dir).with_read_only(true)).await;
    assert_eq!(remote.count(&db, "lake").await, 3);
    let error = db.detach("lake").await.unwrap_err().to_string();
    assert!(error.contains("read-only"), "{error}");
    drop(db);

    let db = open(&dir, options(&dir)).await;
    assert!(db.detach("lake").await.unwrap());
    assert!(!db.detach("lake").await.unwrap());
    drop(db);
    let db = open(&dir, options(&dir)).await;
    assert!(db.attached_catalogs().is_empty());
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_password_is_clear_text_until_an_attach_with_a_key() {
    let remote = Remote::new(false).await;
    let dir = tempfile::tempdir().unwrap();
    let attach = format!(
        "ATTACH '{}' AS lake WITH ('username' '{ADMIN_USERNAME}', 'password' '{ADMIN_PASSWORD}')",
        remote.url()
    );
    let db = open(&dir, options(&dir)).await;
    run_local(&db, &attach).await;
    assert!(definition(&db).await.contains(ADMIN_PASSWORD));
    drop(db);

    let with_key = options(&dir).with_secrets_key([7; 32]);
    let db = open(&dir, with_key.clone()).await;
    assert_eq!(remote.count(&db, "lake").await, 3);
    run_local(&db, &attach).await;
    assert!(!definition(&db).await.contains(ADMIN_PASSWORD));
    drop(db);

    let db = open(&dir, with_key).await;
    assert_eq!(remote.count(&db, "lake").await, 3);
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

    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, options(&dir)).await;
    let attach = format!("ATTACH 'beacon://{address}/gate/beacon/' AS lake");
    run_local(&db, &attach).await;
    assert_eq!(remote.count(&db, "lake").await, 3);
    gate.abort();
    remote.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_remote_can_have_many_names() {
    let remote = Remote::new(true).await;
    let dir = tempfile::tempdir().unwrap();
    let db = open(&dir, options(&dir)).await;
    for name in ["lake", "sea"] {
        run_local(&db, &format!("ATTACH '{}' AS {name}", remote.url())).await;
    }
    // The same ATTACH reads the tables again, and only for its own name.
    remote.run("CREATE TABLE new_{obs} (id BIGINT)").await;
    run_local(&db, &format!("ATTACH '{}' AS lake", remote.url())).await;
    let read = format!("SELECT * FROM lake.public.new_{}", remote.obs);
    run_local(&db, &read).await;
    assert!(db.sql(read.replace("lake", "sea")).await.is_err());

    run_local(&db, "DETACH sea").await;
    assert_eq!(remote.count(&db, "lake").await, 3);
    remote.run("DROP TABLE new_{obs}").await;
    remote.stop().await;
}
