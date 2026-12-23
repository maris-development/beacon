//! Builders for the Flight SQL metadata result sets exposed by Beacon.

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use arrow_flight::sql::{
    metadata::{
        GetCatalogsBuilder, GetDbSchemasBuilder, GetTablesBuilder, SqlInfoData, SqlInfoDataBuilder,
    },
    SqlSupportedCaseSensitivity,
};
use arrow_flight::sql::{CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTables, SqlInfo};

use crate::server::catalog;
use crate::flight_sql::util::to_internal_status;

const DEFAULT_TABLE_TYPE: &str = "TABLE";

/// Produces metadata record batches backed by the Beacon runtime catalog.
#[derive(Clone)]
pub(super) struct FlightSqlMetadata {
    server: Arc<crate::server::Server>,
    sql_info_data: Arc<SqlInfoData>,
}

impl FlightSqlMetadata {
    /// Creates metadata builders bound to the shared server.
    pub(super) fn new(server: Arc<crate::server::Server>) -> anyhow::Result<Self> {
        Ok(Self {
            server,
            sql_info_data: Arc::new(build_sql_info_data()?),
        })
    }

    /// Builds the `GetCatalogs` response batch from DataFusion catalogs visible to Beacon.
    pub(super) async fn build_catalogs_batch(
        &self,
        identity: beacon_auth::AuthIdentity,
    ) -> Result<RecordBatch, tonic::Status> {
        let mut builder = GetCatalogsBuilder::new();

        let mut catalogs: Vec<String> = catalog::list_qualified_tables(&self.server, identity)
            .await
            .map_err(to_internal_status)?
            .into_iter()
            .map(|(catalog, _, _)| catalog)
            .collect();
        catalogs.dedup();
        for catalog_name in catalogs {
            builder.append(catalog_name);
        }

        builder.build().map_err(to_internal_status)
    }

    /// Builds the `GetDbSchemas` response batch from the runtime catalog listing.
    pub(super) async fn build_schemas_batch(
        &self,
        query: CommandGetDbSchemas,
        identity: beacon_auth::AuthIdentity,
    ) -> Result<RecordBatch, tonic::Status> {
        let mut builder = GetDbSchemasBuilder::from(query);

        let mut schemas: Vec<(String, String)> =
            catalog::list_qualified_tables(&self.server, identity)
                .await
                .map_err(to_internal_status)?
                .into_iter()
                .map(|(catalog, schema, _)| (catalog, schema))
                .collect();
        schemas.dedup();
        for (catalog_name, schema_name) in schemas {
            builder.append(catalog_name, schema_name);
        }

        builder.build().map_err(to_internal_status)
    }

    /// Builds the `GetTables` response batch, including Arrow schemas when requested.
    pub(super) async fn build_tables_batch(
        &self,
        query: CommandGetTables,
        identity: beacon_auth::AuthIdentity,
    ) -> Result<RecordBatch, tonic::Status> {
        let include_schema = query.include_schema;
        let mut builder = GetTablesBuilder::from(query);

        let tables = catalog::list_qualified_tables(&self.server, identity.clone())
            .await
            .map_err(to_internal_status)?;
        for (catalog_name, schema_name, table_name) in tables {
            // A schema load can contact a remote server, so load it only when the client asks.
            let table_schema = if include_schema {
                // The three parts go to the catalog as-is, so no quoting is needed —
                // the reference is never re-parsed as SQL.
                let table_ref = datafusion::common::TableReference::full(
                    catalog_name.clone(),
                    schema_name.clone(),
                    table_name.clone(),
                );
                catalog::table_arrow_schema(&self.server, table_ref, identity.clone())
                    .await
                    // A table the caller cannot read still appears in the listing,
                    // with an empty schema rather than failing the whole response.
                    .unwrap_or_else(|_| Arc::new(Schema::empty()))
            } else {
                Arc::new(Schema::empty())
            };

            builder
                .append(
                    catalog_name,
                    schema_name,
                    table_name,
                    DEFAULT_TABLE_TYPE,
                    table_schema.as_ref(),
                )
                .map_err(to_internal_status)?;
        }

        builder.build().map_err(to_internal_status)
    }

    /// Builds the static table-type batch advertised by the Flight SQL server.
    pub(super) fn build_table_types_batch(&self) -> Result<RecordBatch, tonic::Status> {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "table_type",
            DataType::Utf8,
            false,
        )]));
        let values: ArrayRef = Arc::new(StringArray::from(vec![DEFAULT_TABLE_TYPE]));

        RecordBatch::try_new(schema, vec![values]).map_err(to_internal_status)
    }

    /// Builds the SQL info response batch for the requested Flight SQL capability identifiers.
    pub(super) fn build_sql_info_batch(
        &self,
        query: CommandGetSqlInfo,
    ) -> Result<RecordBatch, tonic::Status> {
        query
            .into_builder(self.sql_info_data.as_ref())
            .build()
            .map_err(to_internal_status)
    }
}

/// Describes the Beacon Flight SQL capabilities advertised to clients.
fn build_sql_info_data() -> anyhow::Result<SqlInfoData> {
    let mut builder = SqlInfoDataBuilder::new();
    builder.append(SqlInfo::FlightSqlServerName, "Beacon Flight SQL");
    builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
    builder.append(SqlInfo::FlightSqlServerArrowVersion, "56");
    builder.append(SqlInfo::FlightSqlServerReadOnly, false);
    builder.append(SqlInfo::FlightSqlServerSql, true);
    builder.append(SqlInfo::SqlCatalogTerm, "catalog");
    builder.append(SqlInfo::SqlSchemaTerm, "schema");
    builder.append(SqlInfo::SqlIdentifierQuoteChar, "\"");
    builder.append(
        SqlInfo::SqlQuotedIdentifierCase,
        SqlSupportedCaseSensitivity::SqlCaseSensitivityUnknown.as_str_name(),
    );
    builder.append(SqlInfo::SqlAllTablesAreSelectable, true);
    builder.append(SqlInfo::SqlNullOrdering, 1i32);
    builder.build().map_err(Into::into)
}
