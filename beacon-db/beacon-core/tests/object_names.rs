//! A new table or view name holds only ASCII letters, digits, `_` and `-`. A new
//! function name holds only ASCII letters, digits and `_`.
//!
//! Beacon puts names into object-store paths and URIs. A space, `#`, `?`, `/` or
//! `.` changes the meaning of that path, so every `CREATE` refuses such a name.

use crate::common;

const BAD_NAMES: [&str; 6] = ["odd name", "x#a", "x?a", "x/a", "x.a", "café"];

fn create_statements(name: &str) -> [String; 5] {
    [
        format!(r#"CREATE TABLE "{name}" (id BIGINT)"#),
        format!(r#"CREATE EXTERNAL TABLE "{name}" STORED AS CSV LOCATION 'obs/'"#),
        format!(r#"CREATE VIEW "{name}" AS SELECT 1 AS id"#),
        format!(r#"CREATE MATERIALIZED VIEW "{name}" AS SELECT 1 AS id"#),
        format!(r#"CREATE FUNCTION "{name}"(x BIGINT) RETURNS BIGINT RETURN x + 1"#),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_create_statement_refuses_an_unsafe_name() {
    let rt = common::runtime("object-names-refused").await;
    common::write_file(&rt.datasets_dir().join("obs/a.csv"), "id\n1\n");

    for name in BAD_NAMES {
        for statement in create_statements(name) {
            let message = rt
                .try_sql(&statement)
                .await
                .err()
                .unwrap_or_else(|| panic!("should refuse the name: {statement}"))
                .to_string();
            // The materialized view name is plain text, so `x.a` reads as schema `x`.
            assert!(
                message.contains("letters, digits") || message.contains("resolve schema: x"),
                "the error should say which characters are allowed: {statement}: {message}"
            );
        }
    }
}

/// A table from an earlier version can hold any name. `IF NOT EXISTS` on that name
/// creates nothing, so it does nothing, as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn if_not_exists_skips_an_existing_table_with_an_old_name() {
    use arrow::array::Int64Array;
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use beacon_core::embedded::{Database, OpenOptions, PluginsOption};
    use futures::TryStreamExt;
    use std::sync::Arc;

    let root = tempfile::TempDir::new().expect("temp root");
    let mut options = OpenOptions::new().with_plugins(PluginsOption::Disabled);
    options.crawlers.enable = false;
    let db = Database::open(root.path().join("beacon.db"), options)
        .await
        .expect("open database");

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
        RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7]))]).unwrap();
    db.register_batches("odd name", schema, vec![batch])
        .expect("register the old table");

    for statement in [
        r#"CREATE TABLE IF NOT EXISTS "odd name" (id BIGINT)"#,
        r#"CREATE EXTERNAL TABLE IF NOT EXISTS "odd name" STORED AS CSV LOCATION 'obs/'"#,
    ] {
        db.sql(statement)
            .await
            .unwrap_or_else(|error| panic!("should do nothing: {statement}: {error}"));
    }

    let rows: Vec<RecordBatch> = db
        .sql(r#"SELECT id FROM "odd name""#)
        .await
        .unwrap()
        .into_record_stream()
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_create_statement_accepts_a_safe_name() {
    let rt = common::runtime("object-names-accepted").await;
    common::write_file(&rt.datasets_dir().join("obs/a.csv"), "id\n1\n");

    for (index, statement) in create_statements("Ok_name").iter().enumerate() {
        let statement = statement.replace("Ok_name", &format!("Ok_name_{index}"));
        rt.try_sql(&statement)
            .await
            .unwrap_or_else(|error| panic!("should accept the name: {statement}: {error}"));
    }
    for (index, statement) in create_statements("argo").iter().take(4).enumerate() {
        let statement = statement.replace("argo", &format!("argo-{index}"));
        rt.try_sql(&statement)
            .await
            .unwrap_or_else(|error| panic!("a table or view takes '-': {statement}: {error}"));
    }
}

/// The number of rows in `name`, or `error`.
async fn read(rt: &common::TestRuntime, name: &str) -> String {
    match rt.try_sql(&format!("SELECT * FROM {name}")).await {
        Ok(batches) => common::total_rows(&batches).to_string(),
        Err(_) => "error".to_string(),
    }
}

/// Reads each kind of object by its bare name, its full name and its name in one quoted part.
async fn read_all(rt: &common::TestRuntime, prefix: &str) -> Vec<String> {
    let mut reads = Vec::new();
    for object in ["t", "e", "v", "m"] {
        let bare = read(rt, object).await;
        let full = read(rt, &format!("beacon.public.{object}")).await;
        let quoted = read(rt, &format!("\"{prefix}{object}\"")).await;
        reads.push(format!("{object}: {bare}, {full}, {quoted}"));
    }
    reads
}

/// The names of each object before and after a restart, with each prefix that its `CREATE` accepts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn names_after_a_restart() {
    for prefix in ["", "public.", "beacon.public."] {
        let rt = common::restartable_runtime("object-names-restart", |b| b).await;
        common::write_file(&rt.datasets_dir().join("obs/a.csv"), "id\n1\n2\n");
        for statement in [
            format!("CREATE TABLE {prefix}t AS SELECT 1 AS id"),
            format!("CREATE EXTERNAL TABLE {prefix}e STORED AS CSV LOCATION 'obs/'"),
            format!("CREATE VIEW {prefix}v AS SELECT 1 AS id"),
            format!("CREATE MATERIALIZED VIEW {prefix}m AS SELECT 1 AS id"),
        ] {
            rt.sql(&statement).await;
        }

        if prefix.is_empty() {
            let expected = ["t: 1, 1, 1", "e: 2, 2, 2", "v: 1, 1, 1", "m: 1, 1, 1"];
            assert_eq!(read_all(&rt, prefix).await, expected);
            let rt = rt.restart().await;
            assert_eq!(read_all(&rt, prefix).await, expected, "after a restart");
            continue;
        }

        let expected = [
            "t: 1, 1, error",
            "e: 2, 2, error",
            "v: 1, 1, error",
            "m: 1, 1, error",
        ];
        assert_eq!(read_all(&rt, prefix).await, expected, "with '{prefix}'");
        // TODO: `e` and `m` load under the written name, so only the quoted name reads them.
        let expected = [
            "t: 1, 1, error",
            "e: error, error, 2",
            "v: 1, 1, error",
            "m: error, error, 1",
        ];
        let rt = rt.restart().await;
        assert_eq!(
            read_all(&rt, prefix).await,
            expected,
            "after a restart, with '{prefix}'"
        );
    }
}
