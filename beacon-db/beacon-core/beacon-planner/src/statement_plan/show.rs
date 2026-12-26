//! `SHOW TABLES [FROM <catalog>[.<schema>]]` and `SHOW CATALOGS`.
//!
//! Each statement becomes a scan of a table in `information_schema`, so a plan validator checks it
//! as a read of that metadata schema. `SHOW TABLES` reads the names of one catalog only, so another
//! catalog cannot make it slow or make it fail.

use std::sync::Arc;

use anyhow::Context as _;
use arrow::array::{ArrayRef, StringArray};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use beacon_catalog::stored_catalog::StoredCatalog;
use datafusion::{
    catalog::{
        information_schema::{InformationSchemaProvider, INFORMATION_SCHEMA},
        CatalogProvider, CatalogProviderList, MemTable, MemoryCatalogProvider,
        MemoryCatalogProviderList, SchemaProvider, Session, TableProvider,
    },
    common::TableReference,
    datasource::{provider_as_source, TableType},
    error::{DataFusionError, Result as DFResult},
    logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder},
    physical_plan::ExecutionPlan,
    prelude::{col, lit, SessionContext},
    sql::{
        planner::IdentNormalizer,
        sqlparser::ast::{ShowStatementIn, ShowStatementOptions},
    },
};

use crate::attached_catalogs::{attached_catalogs, default_catalog};

const WRONG_NAME: &str = "SHOW TABLES FROM takes a catalog, or a catalog and a schema";

/// Plan `SHOW TABLES` for the default catalog, or for the catalog or the schema after `FROM`.
///
/// # Errors
///
/// Returns an error for an unknown catalog or schema, for a name with more parts, and for each
/// other option.
pub(super) async fn show_tables(
    session: &SessionContext,
    options: &ShowStatementOptions,
) -> anyhow::Result<LogicalPlan> {
    let ShowStatementOptions {
        show_in,
        starts_with: None,
        limit: None,
        limit_from: None,
        filter_position: None,
    } = options
    else {
        anyhow::bail!("SHOW TABLES takes no filter and no limit");
    };
    let default = default_catalog(session);
    let (catalog, schema) = match show_in {
        Some(show_in) => catalog_and_schema(session, show_in)?,
        None => (default.clone(), None),
    };
    let Some(mut provider) = session.catalog(&catalog) else {
        anyhow::bail!("no catalog named '{catalog}'; SHOW CATALOGS lists the names");
    };
    let connected = match provider.downcast_ref::<StoredCatalog>() {
        Some(stored) => stored.is_connected(),
        None => true,
    };
    let tables: Arc<dyn TableProvider> = if !connected {
        // The plan has no access check yet, so only the scan connects.
        let empty = Arc::new(MemoryCatalogProvider::new());
        Arc::new(ConnectedListing {
            columns: listing(&catalog, empty).await?.schema(),
            catalog: catalog.clone(),
            schema: schema.clone(),
            provider,
        })
    } else {
        if let Some(schema) = &schema {
            provider = only_schema(provider, &catalog, schema)?;
        }
        listing(&catalog, provider).await?
    };
    let plan = scan(&default, "tables", tables)?;
    // DataFusion adds the rows of `information_schema` to each catalog.
    let with_metadata = match &schema {
        Some(schema) => schema == INFORMATION_SCHEMA,
        None => catalog == default,
    };
    if with_metadata {
        return Ok(plan.build()?);
    }
    let own_tables = col("table_schema").not_eq(lit(INFORMATION_SCHEMA));
    Ok(plan.filter(own_tables)?.build()?)
}

/// `information_schema.tables` for the catalog `name` only.
async fn listing(
    name: &str,
    provider: Arc<dyn CatalogProvider>,
) -> anyhow::Result<Arc<dyn TableProvider>> {
    let list = MemoryCatalogProviderList::new();
    list.register_catalog(name.to_string(), provider);
    InformationSchemaProvider::new(Arc::new(list))
        .table("tables")
        .await?
        .context("information_schema has no table 'tables'")
}

/// The listing of a stored catalog without a connection. The scan connects the catalog.
#[derive(Debug)]
struct ConnectedListing {
    columns: SchemaRef,
    catalog: String,
    schema: Option<String>,
    provider: Arc<dyn CatalogProvider>,
}

impl ConnectedListing {
    async fn connect(&self) -> anyhow::Result<Arc<dyn TableProvider>> {
        let mut provider = self.provider.clone();
        if let Some(stored) = self.provider.downcast_ref::<StoredCatalog>() {
            provider = stored.connect().await?;
        }
        if let Some(schema) = &self.schema {
            provider = only_schema(provider, &self.catalog, schema)?;
        }
        listing(&self.catalog, provider).await
    }
}

#[async_trait]
impl TableProvider for ConnectedListing {
    fn schema(&self) -> SchemaRef {
        self.columns.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let tables = match self.connect().await {
            Ok(tables) => tables,
            Err(error) => return Err(DataFusionError::External(error.into())),
        };
        tables.scan(state, projection, filters, limit).await
    }
}

/// Plan `SHOW CATALOGS`: the default catalog first, and then the attached catalogs.
///
/// # Errors
///
/// Returns an error when the statement has an option.
pub(super) fn show_catalogs(
    session: &SessionContext,
    options: &ShowStatementOptions,
) -> anyhow::Result<LogicalPlan> {
    let ShowStatementOptions {
        show_in: None,
        starts_with: None,
        limit: None,
        limit_from: None,
        filter_position: None,
    } = options
    else {
        anyhow::bail!("SHOW CATALOGS takes no options");
    };
    let default = default_catalog(session);
    let mut names = vec![default.clone()];
    names.extend(attached_catalogs(session));
    let names: ArrayRef = Arc::new(StringArray::from(names));
    let batch = RecordBatch::try_from_iter([("catalog_name", names)])?;
    let catalogs = MemTable::try_new(batch.schema(), vec![vec![batch]])?;
    Ok(scan(&default, "catalogs", Arc::new(catalogs))?.build()?)
}

/// The catalog name and the optional schema name after `FROM` or `IN`.
fn catalog_and_schema(
    session: &SessionContext,
    show_in: &ShowStatementIn,
) -> anyhow::Result<(String, Option<String>)> {
    let ShowStatementIn {
        parent_type: None,
        parent_name: Some(name),
        ..
    } = show_in
    else {
        anyhow::bail!(WRONG_NAME);
    };
    let normalize = session
        .copied_config()
        .options()
        .sql_parser
        .enable_ident_normalization;
    let normalizer = IdentNormalizer::new(normalize);
    let mut parts = Vec::new();
    for part in &name.0 {
        let ident = part.as_ident().context(WRONG_NAME)?;
        parts.push(normalizer.normalize(ident.clone()));
    }
    match parts.as_slice() {
        [catalog] => Ok((catalog.clone(), None)),
        [catalog, schema] => Ok((catalog.clone(), Some(schema.clone()))),
        _ => anyhow::bail!(WRONG_NAME),
    }
}

/// A catalog that holds only the schema `schema` of `provider`.
fn only_schema(
    provider: Arc<dyn CatalogProvider>,
    catalog: &str,
    schema: &str,
) -> anyhow::Result<Arc<dyn CatalogProvider>> {
    let only = MemoryCatalogProvider::new();
    // No catalog holds this schema. DataFusion adds its rows to the listing.
    if schema == INFORMATION_SCHEMA {
        return Ok(Arc::new(only));
    }
    let Some(tables) = provider.schema(schema) else {
        anyhow::bail!("no schema named '{schema}' in catalog '{catalog}'");
    };
    only.register_schema(schema, tables)?;
    Ok(Arc::new(only))
}

/// A scan of `provider` under a name in `information_schema`, which only a super-user can read.
fn scan(
    default_catalog: &str,
    table: &str,
    provider: Arc<dyn TableProvider>,
) -> anyhow::Result<LogicalPlanBuilder> {
    let name = TableReference::full(default_catalog, INFORMATION_SCHEMA, table);
    Ok(LogicalPlanBuilder::scan(name, provider_as_source(provider), None)?)
}
