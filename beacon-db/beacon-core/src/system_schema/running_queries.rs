//! `beacon.system.running_queries` — one row for each query that runs now.

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, StringArray, TimestampMillisecondArray, UInt64Array},
    datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit},
    record_batch::RecordBatch,
};

use super::table::{Snapshot, SystemTable};
use crate::query_registry::QueryRegistry;

fn running_queries_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("query_id", DataType::Utf8, false),
        Field::new("username", DataType::Utf8, false),
        Field::new("state", DataType::Utf8, false),
        // UTC, without a zone, as `query_metrics.finished_at`.
        Field::new(
            "started_at",
            DataType::Timestamp(TimeUnit::Millisecond, None),
            false,
        ),
        Field::new("elapsed_ms", DataType::UInt64, false),
        Field::new("cpu_time_ms", DataType::UInt64, false),
        Field::new("input_rows", DataType::UInt64, false),
        Field::new("input_bytes", DataType::UInt64, false),
        Field::new("result_num_rows", DataType::UInt64, false),
        Field::new("query", DataType::Utf8, false),
    ]))
}

/// `beacon.system.running_queries` — read from the registry at scan time.
pub(super) fn running_queries_table(queries: Arc<QueryRegistry>) -> SystemTable {
    let schema = running_queries_schema();
    let snapshot_schema = schema.clone();
    let snapshot: Snapshot = Arc::new(move || {
        let rows = queries.list();
        let schema = snapshot_schema.clone();
        Box::pin(async move {
            let ids: StringArray = rows
                .iter()
                .map(|row| Some(row.query_id.to_string()))
                .collect();
            let users: StringArray = rows.iter().map(|row| Some(row.username.as_str())).collect();
            let states: StringArray = rows.iter().map(|row| Some(row.state.as_str())).collect();
            let started: TimestampMillisecondArray = rows
                .iter()
                .map(|row| Some(row.started_at.timestamp_millis()))
                .collect();
            let elapsed: UInt64Array = rows.iter().map(|row| Some(row.elapsed_ms)).collect();
            let cpu: UInt64Array = rows.iter().map(|row| Some(row.cpu_time_ms)).collect();
            let input_rows: UInt64Array = rows.iter().map(|row| Some(row.input_rows)).collect();
            let input_bytes: UInt64Array = rows.iter().map(|row| Some(row.input_bytes)).collect();
            let result_rows: UInt64Array =
                rows.iter().map(|row| Some(row.result_num_rows)).collect();
            let queries: StringArray = rows
                .iter()
                .map(|row| Some(row.query.to_string()))
                .collect();
            Ok(RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(ids) as ArrayRef,
                    Arc::new(users),
                    Arc::new(states),
                    Arc::new(started),
                    Arc::new(elapsed),
                    Arc::new(cpu),
                    Arc::new(input_rows),
                    Arc::new(input_bytes),
                    Arc::new(result_rows),
                    Arc::new(queries),
                ],
            )?)
        })
    });
    SystemTable::new(schema, snapshot)
}
