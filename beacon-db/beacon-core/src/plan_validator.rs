//! The access check that the engine calls for each statement.
//!
//! The engine knows no users and no roles. It plans a statement, gives the facts of the plan to a
//! [`PlanValidator`], and runs the plan only after the validator permits it. The caller of the
//! engine supplies the validator, so the caller owns the access rules.
//!
//! [`AllowAll`] is the validator of an embedded database: the process that opens the database has
//! full access.

use std::sync::Arc;

use crate::query_cpu::CpuBudget;
pub use crate::statement_plan::{FileLocation, PlanFacts, PlanRead, TableFacts};

/// The limits that one query runs under.
///
/// The default is no limit.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueryLimits {
    /// The CPU time that planning and execution can use together.
    pub cpu_budget: CpuBudget,
    /// The number of rows that the query can output. `None` means no limit.
    pub output_row_limit: Option<u64>,
}

/// Decides what one caller can do.
///
/// One validator stands for one caller. A server builds a validator for each request.
///
/// `Send + Sync` is necessary because a query moves to the executor threads. `async_trait` makes
/// an `async fn` usable through `dyn PlanValidator`, which plain Rust traits do not yet permit.
#[async_trait::async_trait]
pub trait PlanValidator: Send + Sync {
    /// The name of the caller, for the query metrics.
    fn caller(&self) -> &str;

    /// The limits of a query of this caller. The engine reads them before it plans the query.
    fn limits(&self) -> QueryLimits;

    /// Permits or refuses a planned statement.
    ///
    /// # Arguments
    ///
    /// * `facts` - The plan, the tables and the files that the statement reaches
    ///
    /// # Errors
    ///
    /// Returns an error when the caller cannot run the statement. The engine gives the message to
    /// the caller and does not run the plan.
    async fn validate(&self, facts: &PlanFacts<'_>) -> anyhow::Result<()>;

    /// Permits or refuses a read of the schema of `table`, and its place in a catalog list.
    ///
    /// # Errors
    ///
    /// Returns an error when the caller cannot read the table.
    fn check_table(&self, table: &TableFacts) -> anyhow::Result<()>;

    /// Whether the caller can read the file at `path`, relative to the datasets root.
    fn can_read_path(&self, path: &str) -> bool;

    /// Whether the caller can give a `read_*` function a path with a URL scheme, such as `s3://`.
    ///
    /// The engine reads it before it plans a query. With a datasets store, a path with no scheme,
    /// or with `datasets://`, is always permitted. With no datasets store, a path with no scheme
    /// is a local path and is permitted, but `datasets://` is a scheme like others and is refused.
    /// The default refuses schemes.
    fn allows_url_schemes(&self) -> bool {
        false
    }
}

/// The validator that permits everything, with no limits.
///
/// # Examples
///
/// ```
/// use beacon_core::plan_validator::{AllowAll, PlanValidator, QueryLimits};
///
/// let validator = AllowAll;
/// assert_eq!(validator.limits(), QueryLimits::default());
/// assert!(validator.can_read_path("argo/profile.nc"));
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AllowAll;

/// The caller name that [`AllowAll`] gives to the query metrics.
pub const ALLOW_ALL_CALLER: &str = "system";

#[async_trait::async_trait]
impl PlanValidator for AllowAll {
    fn caller(&self) -> &str {
        ALLOW_ALL_CALLER
    }

    fn limits(&self) -> QueryLimits {
        QueryLimits::default()
    }

    async fn validate(&self, _facts: &PlanFacts<'_>) -> anyhow::Result<()> {
        Ok(())
    }

    fn check_table(&self, _table: &TableFacts) -> anyhow::Result<()> {
        Ok(())
    }

    fn can_read_path(&self, _path: &str) -> bool {
        true
    }

    fn allows_url_schemes(&self) -> bool {
        true
    }
}

/// [`AllowAll`] as the shared trait object that the query methods take.
///
/// `Arc` is a reference-counted pointer. `AllowAll` has no data, so this call does not allocate.
pub fn allow_all() -> Arc<dyn PlanValidator> {
    Arc::new(AllowAll)
}

/// A validator that gives the decisions of `inner`, except [`PlanValidator::allows_url_schemes`].
///
/// A caller that plans a query as one identity and reads by URL scheme as another uses it, for
/// example a listing that runs as the system for the request of a user.
pub struct WithUrlSchemes {
    /// The validator that makes all other decisions.
    pub inner: Arc<dyn PlanValidator>,
    /// The value of [`PlanValidator::allows_url_schemes`].
    pub allowed: bool,
}

#[async_trait::async_trait]
impl PlanValidator for WithUrlSchemes {
    fn caller(&self) -> &str {
        self.inner.caller()
    }

    fn limits(&self) -> QueryLimits {
        self.inner.limits()
    }

    async fn validate(&self, facts: &PlanFacts<'_>) -> anyhow::Result<()> {
        self.inner.validate(facts).await
    }

    fn check_table(&self, table: &TableFacts) -> anyhow::Result<()> {
        self.inner.check_table(table)
    }

    fn can_read_path(&self, path: &str) -> bool {
        self.inner.can_read_path(path)
    }

    fn allows_url_schemes(&self) -> bool {
        self.allowed
    }
}

/// A test validator that permits only a statement that a caller without privileges can run.
#[cfg(test)]
struct Unprivileged;

#[cfg(test)]
#[async_trait::async_trait]
impl PlanValidator for Unprivileged {
    fn caller(&self) -> &str {
        ""
    }

    fn limits(&self) -> QueryLimits {
        QueryLimits::default()
    }

    async fn validate(&self, facts: &PlanFacts<'_>) -> anyhow::Result<()> {
        facts.verify_unprivileged()
    }

    fn check_table(&self, _table: &TableFacts) -> anyhow::Result<()> {
        Ok(())
    }

    fn can_read_path(&self, _path: &str) -> bool {
        true
    }

    fn allows_url_schemes(&self) -> bool {
        false
    }
}

/// [`Unprivileged`] as the shared trait object that the query methods take.
#[cfg(test)]
pub(crate) fn unprivileged() -> Arc<dyn PlanValidator> {
    Arc::new(Unprivileged)
}

#[cfg(test)]
mod tests {
    use datafusion::{common::TableReference, prelude::SessionContext};

    use super::*;

    #[tokio::test]
    async fn allow_all_permits_a_privileged_statement() {
        let ctx = SessionContext::new();
        let plan = ctx
            .state()
            .create_logical_plan("CREATE TABLE t (a INT)")
            .await
            .unwrap();
        let facts = PlanFacts::new(&plan, &ctx);

        let verdict = AllowAll.validate(&facts).await;

        assert!(verdict.is_ok());
    }

    #[test]
    fn allow_all_permits_each_table_and_has_no_limits() {
        let ctx = SessionContext::new();
        let internal = TableFacts::new(TableReference::bare("__beacon_users"), &ctx);

        assert!(AllowAll.check_table(&internal).is_ok());
        assert!(AllowAll.can_read_path("any/path.nc"));
        assert_eq!(AllowAll.limits(), QueryLimits::default());
        assert_eq!(AllowAll.caller(), ALLOW_ALL_CALLER);
    }

    #[tokio::test]
    async fn with_url_schemes_changes_only_the_scheme_decision() {
        let ctx = SessionContext::new();
        let plan = ctx
            .state()
            .create_logical_plan("CREATE TABLE t (a INT)")
            .await
            .unwrap();
        let facts = PlanFacts::new(&plan, &ctx);
        let validator = WithUrlSchemes {
            inner: allow_all(),
            allowed: false,
        };

        assert!(!validator.allows_url_schemes());
        assert!(validator.validate(&facts).await.is_ok());
        assert!(validator.can_read_path("any/path.nc"));
        assert_eq!(validator.caller(), ALLOW_ALL_CALLER);

        let refused = WithUrlSchemes {
            inner: unprivileged(),
            allowed: true,
        };
        assert!(refused.allows_url_schemes());
        assert!(refused.validate(&facts).await.is_err());
    }
}
