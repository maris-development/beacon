//! The catalog type `beacon`: another Beacon as a catalog, and its federated tables.
//!
//! [`RemoteCatalogType`] opens a [`RemoteCatalogProvider`] for each `ATTACH` of a remote Beacon.
//!
//! A `RemoteTableDefinition` points at a table on another Beacon instance and is
//! served through `datafusion-federation`: the federation optimizer pushes the
//! largest federatable sub-plan (filters, projection, limit, joins, aggregates)
//! to the remote over Arrow Flight SQL via [`BeaconFlightSqlExecutor`].

mod catalog;
mod catalog_type;
mod connection;
mod definition;
mod executor;
mod federation_rule;
mod geometry_sql;
mod subquery_alias_sql;

pub use catalog::RemoteCatalogProvider;
pub use catalog_type::RemoteCatalogType;
pub use connection::{RemoteConnection, RemoteCredential};
pub use definition::{BeaconRemoteSqlTable, RemoteTableDefinition, unresolved_schema};
pub use executor::{BeaconFlightSqlExecutor, apply_pushed_filters};
pub use federation_rule::{
    BeaconFederationRule, LocalFunctions, federation_optimizer_rules,
    federation_optimizer_rules_with,
};
pub use geometry_sql::{geometry_literals_in_expr, geometry_literals_to_calls};
pub use subquery_alias_sql::project_aliased_subqueries;

use std::any::Any;

use datafusion::catalog::TableProvider;
use datafusion_federation::FederatedTableProviderAdaptor;
use datafusion_federation::sql::SQLTableSource;

/// Recover a [`RemoteTableDefinition`] from a registered provider, if it is a
/// federated remote-Beacon table.
///
/// The catalog registers the bare [`FederatedTableProviderAdaptor`] (so the
/// federation optimizer recognizes it); this digs through its public `source`
/// and our [`BeaconRemoteSqlTable`] to recover the definition for persistence.
pub fn remote_table_definition(provider: &dyn TableProvider) -> Option<RemoteTableDefinition> {
    let adaptor = provider.downcast_ref::<FederatedTableProviderAdaptor>()?;
    let source = (adaptor.source.as_ref() as &dyn Any).downcast_ref::<SQLTableSource>()?;
    let table = source.table.as_any().downcast_ref::<BeaconRemoteSqlTable>()?;
    Some(table.definition().clone())
}
