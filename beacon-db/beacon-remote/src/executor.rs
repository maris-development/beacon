//! [`SQLExecutor`] backed by an Arrow Flight SQL client to a remote Beacon.
//!
//! `datafusion-federation` hands this executor the unparsed SQL for the largest
//! federatable sub-plan (filters, projection, limit, and whole joins/aggregates),
//! which we run on the remote instance and stream back as Arrow batches.

use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use async_trait::async_trait;
use datafusion::common::Statistics;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_expr::utils::conjunction_opt;
use datafusion::physical_plan::filter::batch_filter;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{PhysicalExpr, SendableRecordBatchStream};
use datafusion::sql::unparser::dialect::{DefaultDialect, Dialect};
use datafusion_federation::schema_cast::record_convert::try_cast_to;
use datafusion_federation::sql::SQLExecutor;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};

use super::connection::RemoteConnection;

/// Maps any displayable error into a DataFusion external error.
fn remote_err<E: std::fmt::Display>(error: E) -> DataFusionError {
    DataFusionError::External(format!("remote beacon: {error}").into())
}

/// Apply a pushed-down predicate to one remote batch.
///
/// The predicate is bound to the federated scan's schema. A remote batch can carry other
/// types, so cast it to that schema first.
fn filter_batch(
    batch: RecordBatch,
    schema: &SchemaRef,
    predicate: &Arc<dyn PhysicalExpr>,
) -> DFResult<RecordBatch> {
    let batch = try_cast_to(batch, Arc::clone(schema))
        .map_err(|error| DataFusionError::External(Box::new(error)))?;
    batch_filter(&batch, predicate)
}

/// Apply the `filters` that a federated scan receives in [`SQLExecutor::execute`] to its stream.
///
/// `datafusion-federation` reports every filter from physical filter pushdown as handled, so
/// DataFusion drops the `FilterExec` above the federated scan. Every executor must apply them.
/// `schema` is the federated scan's schema, which the filters are bound to.
pub fn apply_pushed_filters(
    stream: SendableRecordBatchStream,
    schema: SchemaRef,
    filters: &[Arc<dyn PhysicalExpr>],
) -> SendableRecordBatchStream {
    let Some(predicate) = conjunction_opt(filters.iter().cloned()) else {
        return stream;
    };
    let batch_schema = Arc::clone(&schema);
    let filtered = stream.and_then(move |batch| {
        futures::future::ready(filter_batch(batch, &batch_schema, &predicate))
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, filtered))
}

/// Turn a remote `count(*)` batch into a batch with no columns and that many rows.
fn rows_without_columns(counts: &RecordBatch, schema: &SchemaRef) -> DFResult<RecordBatch> {
    let counts = counts
        .columns()
        .first()
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .ok_or_else(|| remote_err("the row count query did not return an Int64 count"))?;
    let rows = counts.iter().flatten().sum::<i64>();
    let rows = usize::try_from(rows).map_err(remote_err)?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        vec![],
        &options,
    )?)
}

/// Run `query` on the remote and stream the batches of every endpoint of the answer.
///
/// The result can be split across endpoints, and each part is in the answer once.
/// Each ticket is fetched through this connection, in endpoint order.
async fn open_remote_stream(
    connection: RemoteConnection,
    query: String,
) -> DFResult<BoxStream<'static, DFResult<RecordBatch>>> {
    let mut client = connection.connect().await.map_err(remote_err)?;
    let info = client.execute(query, None).await.map_err(remote_err)?;
    if info.endpoint.is_empty() {
        return Err(remote_err("remote returned no flight endpoints"));
    }
    let mut parts = Vec::with_capacity(info.endpoint.len());
    for endpoint in info.endpoint {
        let Some(ticket) = endpoint.ticket else {
            return Err(remote_err("remote flight endpoint missing ticket"));
        };
        let record_stream = client.do_get(ticket).await.map_err(remote_err)?;
        parts.push(record_stream.map_err(remote_err).boxed());
    }
    Ok(futures::stream::iter(parts).flatten().boxed())
}

/// Executes federated SQL against a remote Beacon over Flight SQL.
#[derive(Debug)]
pub struct BeaconFlightSqlExecutor {
    connection: RemoteConnection,
    /// Stable identity of the remote compute context: the endpoint URL plus a
    /// fingerprint of the credential. Tables sharing a context federate
    /// together so joins/aggregates push down to the remote. Distinct URLs or
    /// credentials never co-federate, because one query runs as one credential.
    context: String,
}

impl BeaconFlightSqlExecutor {
    pub fn new(connection: RemoteConnection) -> Self {
        let context = match connection.credential_fingerprint() {
            Some(fingerprint) => format!("{}#credential={fingerprint:016x}", connection.url),
            None => connection.url.clone(),
        };
        Self {
            connection,
            context,
        }
    }

    /// Fetch a remote table's schema without transferring data, via a
    /// `LIMIT 0` query whose `FlightInfo` carries the IPC-encoded schema.
    pub async fn fetch_schema(connection: &RemoteConnection, table: &str) -> DFResult<SchemaRef> {
        let mut client = connection.connect().await.map_err(remote_err)?;
        let info = client
            .execute(format!("SELECT * FROM {table} LIMIT 0"), None)
            .await
            .map_err(remote_err)?;
        let schema = info.try_decode_schema().map_err(remote_err)?;
        Ok(Arc::new(schema))
    }
}

#[async_trait]
impl SQLExecutor for BeaconFlightSqlExecutor {
    fn name(&self) -> &str {
        "beacon_flight_sql"
    }

    fn compute_context(&self) -> Option<String> {
        Some(self.context.clone())
    }

    fn dialect(&self) -> Arc<dyn Dialect> {
        // The remote is itself a Beacon/DataFusion instance, so DataFusion's own
        // unparser dialect round-trips cleanly through its SQL parser.
        Arc::new(DefaultDialect {})
    }

    /// `filters` come from physical filter pushdown. See [`apply_pushed_filters`].
    fn execute(
        &self,
        query: &str,
        schema: SchemaRef,
        filters: &[Arc<dyn PhysicalExpr>],
    ) -> DFResult<SendableRecordBatchStream> {
        let connection = self.connection.clone();
        let rows_only = schema.fields().is_empty();
        let query = if rows_only {
            // A remote Beacon returns no rows for a result with no columns, so ask for the row count.
            format!("SELECT count(*) FROM ({query}) AS beacon_rows")
        } else {
            query.to_string()
        };
        let output_schema = Arc::clone(&schema);

        // Defer all async Flight work into the stream's first poll so `execute`
        // never blocks and needs no runtime handle — the same async→sync bridge
        // beacon uses elsewhere for streaming exec nodes.
        let stream = futures::stream::once(open_remote_stream(connection, query))
            .try_flatten()
            .and_then(move |batch| {
                futures::future::ready(if rows_only {
                    rows_without_columns(&batch, &output_schema)
                } else {
                    Ok(batch)
                })
            });

        let stream = Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), stream));
        Ok(apply_pushed_filters(stream, schema, filters))
    }

    async fn table_names(&self) -> DFResult<Vec<String>> {
        // Remote tables are constructed explicitly with a known table reference,
        // so auto-discovery is not used; return empty rather than enumerate.
        Ok(vec![])
    }

    async fn get_table_schema(&self, table_name: &str) -> DFResult<SchemaRef> {
        Self::fetch_schema(&self.connection, table_name).await
    }

    async fn statistics(&self, plan: &LogicalPlan) -> DFResult<Statistics> {
        Ok(Statistics::new_unknown(plan.schema().as_arrow()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn executor(url: &str) -> BeaconFlightSqlExecutor {
        BeaconFlightSqlExecutor::new(RemoteConnection::new(url.to_string()))
    }

    #[test]
    /// The compute context is what `datafusion-federation` groups tables by:
    /// same endpoint → one federated sub-plan (joins/aggregates push down),
    /// different endpoints → never co-federated.
    fn compute_context_is_the_endpoint_url() {
        let a = executor("http://host-a:50051");
        assert_eq!(a.compute_context().as_deref(), Some("http://host-a:50051"));

        // Two tables on the same remote share a context...
        let same = executor("http://host-a:50051");
        assert_eq!(a.compute_context(), same.compute_context());

        // ...and two different remotes never do.
        let b = executor("http://host-b:50051");
        assert_ne!(a.compute_context(), b.compute_context());
    }

    #[test]
    /// One federated query runs as one credential, so a different credential on
    /// the same endpoint is a different compute context.
    fn compute_context_separates_credentials() {
        use crate::connection::RemoteCredential;

        fn with(credential: RemoteCredential) -> Option<String> {
            let connection =
                RemoteConnection::with_credential("http://host-a:50051".to_string(), credential);
            BeaconFlightSqlExecutor::new(connection).compute_context()
        }
        let alice = RemoteCredential::Basic {
            username: "alice".into(),
            password: "pw".into(),
        };
        let bob = RemoteCredential::Bearer("token".into());

        assert_eq!(with(alice.clone()), with(alice.clone()));
        assert_ne!(with(alice.clone()), with(bob));
        assert_ne!(with(alice.clone()), with(RemoteCredential::Anonymous));
        let context = with(alice).unwrap();
        assert!(
            !context.contains("alice") && !context.contains("pw"),
            "{context}"
        );
    }

    #[test]
    /// A scan with no columns must keep its rows. The remote sends a count, and the
    /// executor turns it into a batch with no columns and that many rows.
    fn a_remote_count_becomes_rows_without_columns() {
        use arrow::datatypes::{DataType, Field, Schema};

        let counts = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "count(*)",
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(vec![10]))],
        )
        .unwrap();
        let rows = rows_without_columns(&counts, &Arc::new(Schema::empty())).unwrap();
        assert_eq!((rows.num_rows(), rows.num_columns()), (10, 0));
    }

    #[tokio::test]
    /// Auto-discovery is deliberately not implemented: remote tables are always
    /// declared with an explicit table reference.
    async fn table_names_are_not_enumerated() {
        assert!(
            executor("http://host:50051")
                .table_names()
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    /// A connect failure must surface as a DataFusion error, not a panic — the
    /// endpoint string is user-supplied and may be unparseable.
    fn an_invalid_endpoint_fails_the_stream_rather_than_execute() {
        use arrow::datatypes::Schema;

        let executor = executor("not a url");
        // `execute` defers all async work, so building the stream still succeeds.
        let stream = executor
            .execute("SELECT 1", Arc::new(Schema::empty()), &[])
            .expect("execute defers connection to the first poll");

        let error = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async { futures::StreamExt::next(&mut Box::pin(stream)).await })
            .expect("the stream yields one item")
            .unwrap_err();
        assert!(
            error.to_string().contains("remote beacon"),
            "error should be tagged with its origin: {error}"
        );
    }
}
