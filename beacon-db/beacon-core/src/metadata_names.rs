//! The names and the marker type of beacon's metadata surface.
//!
//! The `system` schema and `information_schema` describe the instance and hold
//! no user data. The planner and the system schema both need these names, so
//! they are in a module of their own below both.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::{
    catalog::{Session, TableProvider},
    common::Result as DFResult,
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_plan::ExecutionPlan,
};

/// The schema name these tables are registered under, in the `beacon` catalog.
pub const SYSTEM_SCHEMA_NAME: &str = "system";

/// The schema DataFusion registers its own catalog views under.
pub const INFORMATION_SCHEMA_NAME: &str = "information_schema";

/// Whether `schema` is one of beacon's metadata schemas — this one or
/// `information_schema`.
///
/// Matched on the schema name alone, as beacon's other schema gates are, so an
/// attached catalog's `information_schema` (or a schema it happens to call
/// `system`) is covered too — erring toward hiding metadata rather than
/// exposing it.
pub fn is_metadata_schema(schema: &str) -> bool {
    schema.eq_ignore_ascii_case(SYSTEM_SCHEMA_NAME)
        || schema.eq_ignore_ascii_case(INFORMATION_SCHEMA_NAME)
}

/// The name `table_statistics('<table>')` is registered under.
pub const TABLE_STATISTICS_FUNCTION: &str = "table_statistics";

/// The provider `table_statistics(...)` returns.
///
/// A newtype, so the authorization walk can find it: a function has no schema
/// in the plan, so the metadata gate on the schema name does not see it.
#[derive(Debug)]
pub(crate) struct TableStatisticsTable(Arc<dyn TableProvider>);

impl TableStatisticsTable {
    /// Wrap the statistics table `provider`.
    pub(crate) fn new(provider: Arc<dyn TableProvider>) -> Self {
        Self(provider)
    }
}

#[async_trait::async_trait]
impl TableProvider for TableStatisticsTable {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    /// `View`: the engine writes the statistics, SQL only reads them.
    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        self.0.supports_filters_pushdown(filters)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.0.scan(state, projection, filters, limit).await
    }
}
