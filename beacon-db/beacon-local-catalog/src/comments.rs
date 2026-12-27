//! The comments of one table (`COMMENT ON TABLE | COLUMN`), as a value.
//!
//! [`TableComments::apply`] merges the comments into the Arrow schema under the
//! [`COMMENT_METADATA_KEY`]: the table comment goes into the schema metadata, each column
//! comment into the metadata of its field. The statement planner stores the comments.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::{Field, Fields, Schema};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// The schema and field metadata key that carries a comment.
pub const COMMENT_METADATA_KEY: &str = "comment";

/// The comments of one table: an optional table comment and one comment per
/// column, keyed by the exact column name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[schema(example = json!({
    "table": "Argo float profiles by location, depth and time.",
    "columns": { "depth": "Measurement depth in meters" }
}))]
#[serde(deny_unknown_fields)]
pub struct TableComments {
    /// The comment on the table itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// The comment on each column, keyed by column name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub columns: BTreeMap<String, String>,
}

impl TableComments {
    /// Whether the table has no comments at all.
    pub fn is_empty(&self) -> bool {
        self.table.is_none() && self.columns.is_empty()
    }

    /// Set (`Some`) or remove (`None`) the table comment.
    pub fn set_table(&mut self, comment: Option<String>) {
        self.table = comment.filter(|text| !text.is_empty());
    }

    /// Set (`Some`) or remove (`None`) the comment on `column`.
    pub fn set_column(&mut self, column: &str, comment: Option<String>) {
        match comment.filter(|text| !text.is_empty()) {
            Some(text) => {
                self.columns.insert(column.to_string(), text);
            }
            None => {
                self.columns.remove(column);
            }
        }
    }

    /// Move the comment of column `from` to column `to`.
    pub fn rename_column(&mut self, from: &str, to: &str) {
        if let Some(text) = self.columns.remove(from) {
            self.columns.insert(to.to_string(), text);
        }
    }

    /// Check that every commented column exists in `schema`.
    pub fn validate(&self, schema: &Schema) -> anyhow::Result<()> {
        for column in self.columns.keys() {
            ensure_column(schema, column)?;
        }
        Ok(())
    }

    /// A copy of `schema` with the comments in its metadata.
    ///
    /// A comment replaces any `comment` metadata the field already has. A
    /// comment on a column that is not in `schema` is ignored.
    pub fn apply(&self, schema: &Schema) -> Schema {
        if self.is_empty() {
            return schema.clone();
        }
        let fields: Fields = schema
            .fields()
            .iter()
            .map(|field| match self.columns.get(field.name()) {
                Some(text) => {
                    let mut metadata = field.metadata().clone();
                    metadata.insert(COMMENT_METADATA_KEY.to_string(), text.clone());
                    Arc::new(Field::clone(field).with_metadata(metadata))
                }
                None => field.clone(),
            })
            .collect();
        let mut metadata = schema.metadata().clone();
        if let Some(text) = &self.table {
            metadata.insert(COMMENT_METADATA_KEY.to_string(), text.clone());
        }
        Schema::new_with_metadata(fields, metadata)
    }
}

/// Check that `column` exists in `schema`.
pub fn ensure_column(schema: &Schema, column: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        schema.column_with_name(column).is_some(),
        "column '{column}' does not exist in the table schema"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;
    use std::collections::HashMap;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("depth", DataType::Float64, true),
            Field::new("temp", DataType::Float64, true),
        ])
    }

    fn comments(table: Option<&str>, columns: &[(&str, &str)]) -> TableComments {
        TableComments {
            table: table.map(String::from),
            columns: columns
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        }
    }

    #[test]
    fn apply_puts_comments_into_schema_and_field_metadata() {
        let applied = comments(Some("profiles"), &[("depth", "meters")]).apply(&schema());

        assert_eq!(
            applied
                .metadata()
                .get(COMMENT_METADATA_KEY)
                .map(String::as_str),
            Some("profiles")
        );
        let depth = applied.field_with_name("depth").unwrap();
        assert_eq!(
            depth
                .metadata()
                .get(COMMENT_METADATA_KEY)
                .map(String::as_str),
            Some("meters")
        );
        assert!(applied
            .field_with_name("temp")
            .unwrap()
            .metadata()
            .is_empty());
    }

    #[test]
    fn apply_replaces_native_comment_and_keeps_other_metadata() {
        let native = Schema::new(vec![Field::new("depth", DataType::Float64, true)
            .with_metadata(HashMap::from([
                ("comment".to_string(), "native".to_string()),
                ("units".to_string(), "m".to_string()),
            ]))]);

        let applied = comments(None, &[("depth", "beacon")]).apply(&native);

        let metadata = applied.field_with_name("depth").unwrap().metadata();
        assert_eq!(metadata.get("comment").map(String::as_str), Some("beacon"));
        assert_eq!(metadata.get("units").map(String::as_str), Some("m"));
    }

    #[test]
    fn apply_ignores_a_comment_on_a_missing_column() {
        let applied = comments(None, &[("ghost", "stale")]).apply(&schema());

        assert_eq!(applied, schema());
    }

    #[test]
    fn an_empty_comment_removes_it() {
        let mut c = comments(Some("t"), &[("depth", "meters")]);

        c.set_table(Some(String::new()));
        c.set_column("depth", Some(String::new()));

        assert!(c.is_empty());
    }

    #[test]
    fn rename_moves_the_comment() {
        let mut c = comments(None, &[("depth", "meters")]);

        c.rename_column("depth", "pressure");
        c.rename_column("absent", "other");

        assert_eq!(c, comments(None, &[("pressure", "meters")]));
    }

    #[test]
    fn validate_rejects_an_unknown_column() {
        let error = comments(None, &[("ghost", "x")])
            .validate(&schema())
            .unwrap_err();

        assert!(error.to_string().contains("ghost"), "{error}");
    }
}
