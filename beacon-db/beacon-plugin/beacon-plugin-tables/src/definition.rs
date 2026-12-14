//! The persisted `CREATE EXTERNAL TABLE ... STORED AS <plugin type>` definition.

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use beacon_datafusion_ext::create_external::single_location;
use beacon_datafusion_ext::table_ext::TableDefinition;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::TableProvider;
use datafusion::common::{DFSchema, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{CreateExternalTable, DdlStatement, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion_proto::bytes::{logical_plan_from_bytes, logical_plan_to_bytes};

use crate::install::InstalledTableTypes;
use crate::table::create_plugin_table;

/// The persisted configuration of a plugin table.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PluginTableDefinition {
    /// The logical table name.
    pub name: String,
    /// The `STORED AS` name of the plugin table type.
    pub table_type: String,
    /// `LOCATION`, as the user gave it.
    pub location: String,
    /// The table `OPTIONS`, as DataFusion passes them.
    pub options: HashMap<String, String>,
    /// The user column list. It is empty when the plugin finds the columns.
    pub columns: SchemaRef,
    /// `PARTITIONED BY`.
    pub partition_cols: Vec<String>,
    /// Original `CREATE EXTERNAL TABLE` SQL, if available.
    pub definition: Option<String>,
    /// `WITH ORDER`, `UNBOUNDED`, the constraints and the column defaults.
    ///
    /// The value is the command as base64 `datafusion-proto` bytes. Only these four
    /// parts are read from it. It is `None` when the command has none of them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extras: Option<String>,
}

/// Whether `cmd` has a sort order, `UNBOUNDED`, constraints or column defaults.
fn has_extras(cmd: &CreateExternalTable) -> bool {
    !cmd.order_exprs.is_empty()
        || cmd.unbounded
        || !cmd.constraints.is_empty()
        || !cmd.column_defaults.is_empty()
}

/// `cmd` as base64 `datafusion-proto` bytes.
fn encode_command(cmd: &CreateExternalTable) -> Result<String> {
    let plan = LogicalPlan::Ddl(DdlStatement::CreateExternalTable(Box::new(cmd.clone())));
    Ok(BASE64.encode(logical_plan_to_bytes(&plan)?))
}

/// The command of [`encode_command`] text.
fn decode_command(text: &str, ctx: &TaskContext) -> anyhow::Result<CreateExternalTable> {
    let bytes = BASE64.decode(text)?;
    let LogicalPlan::Ddl(DdlStatement::CreateExternalTable(cmd)) =
        logical_plan_from_bytes(&bytes, ctx)?
    else {
        anyhow::bail!("the stored extras are not a CREATE EXTERNAL TABLE");
    };
    Ok(*cmd)
}

impl PluginTableDefinition {
    /// The definition of `cmd`, for the type `table_type`.
    ///
    /// # Errors
    ///
    /// Returns an error when `cmd` has more than one location, or when its extras
    /// cannot be encoded.
    pub fn from_command(cmd: &CreateExternalTable, table_type: &str) -> Result<Self> {
        let extras = match has_extras(cmd) {
            true => Some(encode_command(cmd)?),
            false => None,
        };
        Ok(Self {
            name: cmd.name.to_string(),
            table_type: table_type.to_string(),
            location: single_location(cmd)?.to_string(),
            options: cmd.options.clone(),
            columns: Arc::clone(cmd.schema.inner()),
            partition_cols: cmd.table_partition_cols.clone(),
            definition: cmd.definition.clone(),
            extras,
        })
    }

    /// The command that creates the table again. `ctx` decodes the expressions in the extras.
    pub fn to_command(&self, ctx: &TaskContext) -> anyhow::Result<CreateExternalTable> {
        let schema = DFSchema::try_from(self.columns.as_ref().clone())?;
        let mut cmd = CreateExternalTable::builder(
            self.name.as_str(),
            self.location.clone(),
            self.table_type.clone(),
            Arc::new(schema),
        )
        .with_partition_cols(self.partition_cols.clone())
        .with_options(self.options.clone())
        .with_definition(self.definition.clone())
        .build();
        if let Some(extras) = &self.extras {
            let stored = decode_command(extras, ctx)?;
            cmd.order_exprs = stored.order_exprs;
            cmd.unbounded = stored.unbounded;
            cmd.constraints = stored.constraints;
            cmd.column_defaults = stored.column_defaults;
        }
        Ok(cmd)
    }
}

#[async_trait::async_trait]
#[typetag::serde(name = "plugin_table")]
impl TableDefinition for PluginTableDefinition {
    async fn build_provider(
        &self,
        context: Arc<SessionContext>,
    ) -> anyhow::Result<Arc<dyn TableProvider>> {
        let state = context.state();
        let installed = state
            .config()
            .get_extension::<InstalledTableTypes>()
            .ok_or_else(|| anyhow::anyhow!("plugin table types are not set up in this session"))?;
        let cmd = self.to_command(&context.task_ctx())?;
        create_plugin_table(&state, &installed, &cmd)
            .await?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "table type '{}' is not loaded: install the plugin that has it",
                    self.table_type
                )
            })
    }

    fn table_name(&self) -> &str {
        &self.name
    }
}
