//! Managed-table DML beyond the basic Lance lifecycle: CTAS and
//! `INSERT INTO ... SELECT` over multi-batch inputs, `ALTER TABLE ADD COLUMN`,
//! and string-predicate `UPDATE`/`DELETE`.
//!
//! The multi-batch and string-predicate cases are regression tests: CTAS/INSERT
//! used to truncate to the first record batch, string predicates used to
//! mismatch on Utf8View, and `ALTER TABLE ... ADD COLUMN <VARCHAR>` used to fail
//! outright.

use crate::common;

use common::{runtime, scalar_i64, scalar_string, write_file, TestRuntime};

/// Writes a CSV with `rows` data rows (`v` = 0..rows) — large enough that the
/// scan yields multiple record batches at the default 8192 batch size.
fn write_big_csv(rt: &TestRuntime, rel: &str, rows: usize) {
    let mut contents = String::from("v\n");
    for i in 0..rows {
        contents.push_str(&format!("{i}\n"));
    }
    write_file(&rt.datasets_dir().join(rel), &contents);
}

#[tokio::test(flavor = "multi_thread")]
async fn ctas_and_insert_select_preserve_every_batch() {
    let rt = runtime("ctas-multibatch").await;
    const ROWS: usize = 20_000;
    write_big_csv(&rt, "big.csv", ROWS);

    rt.sql("CREATE TABLE big AS SELECT * FROM read_csv('big.csv')")
        .await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM big").await),
        ROWS as i64,
        "CTAS must materialize every input batch, not just the first"
    );
    // Values, not just counts: the sum of 0..N is a fingerprint of all rows.
    let expected_sum = (ROWS as i64 - 1) * ROWS as i64 / 2;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT sum(v) FROM big").await),
        expected_sum
    );

    rt.sql("INSERT INTO big SELECT * FROM read_csv('big.csv')")
        .await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM big").await),
        2 * ROWS as i64,
        "INSERT ... SELECT must append every input batch"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn alter_table_add_varchar_column() {
    let rt = runtime("alter-add-varchar").await;

    rt.sql("CREATE TABLE notes (id BIGINT)").await;
    rt.sql("INSERT INTO notes VALUES (1), (2)").await;

    rt.sql("ALTER TABLE notes ADD COLUMN note VARCHAR").await;

    // Existing rows read back NULL for the new column.
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM notes WHERE note IS NULL").await),
        2,
        "existing rows should have NULL in the added column"
    );

    // The new column is writable.
    rt.sql("UPDATE notes SET note = 'first' WHERE id = 1").await;
    assert_eq!(
        scalar_string(&rt.sql("SELECT note FROM notes WHERE id = 1").await),
        "first"
    );
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM notes WHERE note IS NULL").await),
        1,
        "only the updated row should be non-NULL"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn update_and_delete_with_string_predicates() {
    let rt = runtime("string-predicates").await;

    rt.sql("CREATE TABLE s (id BIGINT, name VARCHAR)").await;
    rt.sql("INSERT INTO s VALUES (1, 'a'), (2, 'b'), (3, 'b')")
        .await;

    rt.sql("UPDATE s SET name = 'z' WHERE name = 'b'").await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM s WHERE name = 'z'").await),
        2,
        "both 'b' rows should have matched the string predicate"
    );
    assert_eq!(
        scalar_string(&rt.sql("SELECT name FROM s WHERE id = 1").await),
        "a",
        "the non-matching row must be untouched"
    );

    rt.sql("DELETE FROM s WHERE name = 'z'").await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT count(*) FROM s").await),
        1,
        "DELETE with a string predicate should remove exactly the matches"
    );
    assert_eq!(scalar_i64(&rt.sql("SELECT id FROM s").await), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn update_and_delete_with_string_timestamp_predicates() {
    let rt = runtime("string-timestamp-predicates").await;

    rt.sql("CREATE TABLE t (time TIMESTAMP, v INT)").await;
    rt.sql(
        "INSERT INTO t VALUES ('2024-09-02T11:00:00', 1), ('2024-09-02T12:00:00', 2), \
         ('2024-09-02T13:00:00', 3)",
    )
    .await;

    rt.sql("UPDATE t SET v = 20 WHERE time = '2024-09-02T12:00:00'")
        .await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT sum(v) FROM t").await),
        24,
        "only the row at 12:00 should have changed"
    );

    rt.sql("UPDATE t SET time = '2024-09-03T00:00:00' WHERE v = 3")
        .await;
    assert_eq!(
        scalar_i64(
            &rt.sql("SELECT count(*) FROM t WHERE time = TIMESTAMP '2024-09-03T00:00:00'")
                .await
        ),
        1,
        "a string SET value must become a timestamp"
    );

    rt.sql("DELETE FROM t WHERE time = '2024-09-02T11:00:00'")
        .await;
    rt.sql("DELETE FROM t WHERE time > '2024-09-02T23:00:00'")
        .await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT CAST(v AS BIGINT) FROM t").await),
        20
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn update_and_delete_coerce_date_and_float_literals() {
    let rt = runtime("coerced-literal-predicates").await;

    rt.sql("CREATE TABLE c (day DATE, f DOUBLE)").await;
    rt.sql("INSERT INTO c VALUES ('2024-09-01', 1.0), ('2024-09-02', 2.0), ('2024-09-03', 3.0)")
        .await;

    rt.sql("UPDATE c SET f = 20 WHERE day = '2024-09-02'").await;
    rt.sql("UPDATE c SET day = '2025-01-01' WHERE f = 3").await;
    assert_eq!(
        scalar_i64(
            &rt.sql("SELECT count(*) FROM c WHERE day = DATE '2025-01-01' AND f = 3.0")
                .await
        ),
        1
    );

    rt.sql("DELETE FROM c WHERE day = '2024-09-01'").await;
    rt.sql("DELETE FROM c WHERE f = 3").await;
    assert_eq!(
        scalar_i64(&rt.sql("SELECT CAST(f AS BIGINT) FROM c").await),
        20
    );
}
