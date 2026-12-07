//! Credential values of a statement stay out of the query metrics and the logs.
//!
//! `beacon.system.query_metrics` keeps the query text and its plans in the database
//! file, so a credential in them is readable by anyone with the file. This file
//! installs a global log subscriber, so every test of this file shares it.

mod common;

use std::io::Write;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use datafusion::arrow::util::pretty::pretty_format_batches;
use parking_lot::Mutex;

use common::restartable_runtime;

const KEY_ID: &str = "AKIAREDACTIONPROBE";
const SECRET: &str = "s3cr3t-redaction-probe";
const TOKEN: &str = "t0ken-redaction-probe";

#[derive(Clone, Default)]
struct LogBuffer(Arc<Mutex<Vec<u8>>>);

impl Write for LogBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The global log buffer, installed on the first call.
fn logs() -> &'static LogBuffer {
    static LOGS: OnceLock<LogBuffer> = OnceLock::new();
    LOGS.get_or_init(|| {
        let logs = LogBuffer::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).expect("one global subscriber");
        logs
    })
}

fn log_text() -> String {
    String::from_utf8_lossy(&logs().0.lock()).into_owned()
}

/// Every probe value that occurs in `text`.
fn leaked_values(text: &str) -> Vec<&'static str> {
    [KEY_ID, SECRET, TOKEN]
        .into_iter()
        .filter(|value| text.contains(value))
        .collect()
}

/// The files under `dir` whose bytes hold a probe value.
fn files_with_values(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    for entry in walkdir(dir) {
        let bytes = std::fs::read(&entry).unwrap_or_default();
        for value in [KEY_ID, SECRET, TOKEN] {
            if bytes
                .windows(value.len())
                .any(|window| window == value.as_bytes())
            {
                found.push(format!("{} holds {value}", entry.display()));
            }
        }
    }
    found
}

fn walkdir(dir: &Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return files;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files.extend(walkdir(&path));
        } else {
            files.push(path);
        }
    }
    files
}

#[tokio::test(flavor = "multi_thread")]
async fn secret_values_stay_out_of_the_query_metrics_and_the_database_file() {
    logs();
    let rt = restartable_runtime("secret-redaction-metrics", |builder| {
        builder.with_secrets_encryption([7u8; 32])
    })
    .await;

    rt.sql(&format!(
        "CREATE PERSISTENT SECRET probe (TYPE S3, KEY_ID '{KEY_ID}', SECRET '{SECRET}', SCOPE 's3://probe')"
    ))
    .await;
    rt.sql(&format!(
        "CREATE SECRET remote (TYPE BEACON, TOKEN '{TOKEN}', SCOPE 'http://127.0.0.1:1')"
    ))
    .await;

    let batches = rt
        .sql("SELECT query, parsed_logical_plan, optimized_logical_plan FROM beacon.system.query_metrics")
        .await;
    let metrics = pretty_format_batches(&batches).unwrap().to_string();
    assert!(
        metrics.contains("CREATE PERSISTENT SECRET probe"),
        "the metrics keep the statement: {metrics}"
    );
    assert!(
        metrics.contains("SCOPE 's3://probe'"),
        "the metrics keep the scope: {metrics}"
    );
    assert_eq!(
        leaked_values(&metrics),
        Vec::<&str>::new(),
        "the metrics hold a credential: {metrics}"
    );

    let root = rt
        .db_path()
        .and_then(Path::parent)
        .expect("a restartable runtime has a database file")
        .to_path_buf();
    // A restart closes the database file, so every write is on disk.
    let rt = rt.restart().await;
    assert_eq!(files_with_values(&root), Vec::<String>::new());
    assert_eq!(leaked_values(&log_text()), Vec::<&str>::new());
    drop(rt);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_malformed_secret_statement_keeps_its_value_out_of_the_error_and_the_logs() {
    logs();
    let rt = restartable_runtime("secret-redaction-error", |builder| {
        builder.with_secrets_encryption([7u8; 32])
    })
    .await;

    // The comma before the secret is missing, so the parser stops at the value.
    let error = rt
        .try_sql(&format!(
            "CREATE SECRET probe (TYPE S3, KEY_ID '{KEY_ID}' '{SECRET}', SCOPE 's3://probe')"
        ))
        .await
        .expect_err("the statement does not parse");
    let message = format!("{error:#}");
    assert_eq!(
        leaked_values(&message),
        Vec::<&str>::new(),
        "the error holds a credential: {message}"
    );
    assert_eq!(leaked_values(&log_text()), Vec::<&str>::new());
}
