//! Shortens the long column lists in plan text, plan JSON and column errors.
//!
//! A table with thousands of columns makes each plan line and each column error
//! thousands of names long. The functions here keep the first items of a column
//! list and replace the others with a count. A list that is not a known column
//! list, such as the metrics of a node or the values of an `IN`, stays complete.

use datafusion::common::{Column, DataFusionError, SchemaError};

/// The largest number of items that a column list in a plan shows.
pub(crate) const MAX_LIST_ITEMS: usize = 20;

/// The largest number of near column names that a column error shows.
pub(crate) const MAX_NEAR_NAMES: usize = 5;

/// The texts before a `[` that opens a column list in a plan line.
///
/// `projection=` is on a scan node, and `expr=` on a physical projection node.
const COLUMN_LIST_KEYS: [&str; 2] = ["projection=", "expr="];

/// The start of a logical projection line. The line is one column list.
const COLUMN_LIST_LINE: &str = "Projection: ";

/// The keys of the column lists in a plan in pgjson form.
const COLUMN_LIST_JSON_KEYS: [&str; 2] = ["Output", "Expressions"];

/// One open list during the scan of a line.
struct Frame {
    /// The character that closes the list. The line itself has none.
    close: Option<char>,
    /// The items before the current item.
    items: Vec<String>,
    /// The current item.
    current: String,
    /// `true` for a column list. Each other list shows all its items.
    is_column_list: bool,
}

impl Frame {
    fn new(close: Option<char>, is_column_list: bool) -> Self {
        Self {
            close,
            items: Vec::new(),
            current: String::new(),
            is_column_list,
        }
    }

    /// The text of the list. A column list has its items after [`MAX_LIST_ITEMS`]
    /// replaced by a count.
    fn render(mut self) -> String {
        self.items.push(self.current);
        let total = self.items.len();
        if !self.is_column_list || total <= MAX_LIST_ITEMS {
            return self.items.join(",");
        }
        self.items.truncate(MAX_LIST_ITEMS);
        format!("{}, … ({} more)", self.items.join(","), total - MAX_LIST_ITEMS)
    }
}

/// `true` when a `[` after `text` opens a column list.
fn opens_column_list(text: &str) -> bool {
    for key in COLUMN_LIST_KEYS {
        if text.ends_with(key) {
            return true;
        }
    }
    false
}

/// The plan text with each column list of more than [`MAX_LIST_ITEMS`] items cut.
///
/// A column list is the `[]` list after `projection=` or `expr=`, or a line that
/// starts with `Projection: `. Its items have commas between them. A comma in a
/// nested list or in a quoted text is not a separator. A cut list ends with
/// `… (N more)`. All other lists stay complete.
pub(crate) fn shorten_plan_text(text: &str) -> String {
    text.split('\n')
        .map(shorten_line)
        .collect::<Vec<_>>()
        .join("\n")
}

fn shorten_line(line: &str) -> String {
    if line.matches(',').count() < MAX_LIST_ITEMS {
        return line.to_string();
    }
    let line_is_column_list = line.trim_start().starts_with(COLUMN_LIST_LINE);
    let mut stack = vec![Frame::new(None, line_is_column_list)];
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        let top = stack.last_mut().expect("the line frame stays on the stack");
        match c {
            '[' | '(' | '{' => {
                let is_column_list = c == '[' && opens_column_list(&top.current);
                top.current.push(c);
                let close = match c {
                    '[' => ']',
                    '(' => ')',
                    _ => '}',
                };
                stack.push(Frame::new(Some(close), is_column_list));
            }
            '\'' | '"' => {
                top.current.push(c);
                for quoted in chars.by_ref() {
                    top.current.push(quoted);
                    if quoted == c {
                        break;
                    }
                }
            }
            ',' => {
                let item = std::mem::take(&mut top.current);
                top.items.push(item);
            }
            _ if top.close == Some(c) => {
                let list = stack.pop().expect("a frame with a close is on the stack").render();
                let parent = stack.last_mut().expect("the line frame stays on the stack");
                parent.current.push_str(&list);
                parent.current.push(c);
            }
            _ => top.current.push(c),
        }
    }
    // A list that the line does not close ends where the line ends.
    while stack.len() > 1 {
        let list = stack.pop().expect("the length is more than one").render();
        stack
            .last_mut()
            .expect("the line frame stays on the stack")
            .current
            .push_str(&list);
    }
    stack.pop().expect("the line frame stays on the stack").render()
}

/// Cuts the long column lists in a plan in JSON form, such as pgjson.
///
/// An `Output` or `Expressions` array of more than [`MAX_LIST_ITEMS`] values keeps
/// its first values, and a last text `… (N more)` gives the count of the others.
/// All other arrays stay complete. Each text goes through [`shorten_plan_text`].
pub(crate) fn shorten_plan_json(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::String(text) => *text = shorten_plan_text(text),
        serde_json::Value::Array(items) => items.iter_mut().for_each(shorten_plan_json),
        serde_json::Value::Object(fields) => {
            for (key, field) in fields.iter_mut() {
                if COLUMN_LIST_JSON_KEYS.contains(&key.as_str()) {
                    cut_json_column_list(field);
                }
                shorten_plan_json(field);
            }
        }
        _ => {}
    }
}

/// Cuts `value` to [`MAX_LIST_ITEMS`] values when it is a longer array.
fn cut_json_column_list(value: &mut serde_json::Value) {
    let serde_json::Value::Array(items) = value else {
        return;
    };
    if items.len() <= MAX_LIST_ITEMS {
        return;
    }
    let removed = items.len() - MAX_LIST_ITEMS;
    items.truncate(MAX_LIST_ITEMS);
    items.push(serde_json::Value::String(format!("… ({removed} more)")));
}

/// [`shorten_plan_text`] for a text that can also be a plan in JSON form.
pub(crate) fn shorten_plan(text: &str) -> String {
    if text.trim_start().starts_with(['[', '{']) {
        if let Ok(mut json) = serde_json::from_str::<serde_json::Value>(text) {
            shorten_plan_json(&mut json);
            if let Ok(pretty) = serde_json::to_string_pretty(&json) {
                return pretty;
            }
        }
    }
    shorten_plan_text(text)
}

/// The stream with each plan text in its batches cut by [`shorten_plan`].
///
/// This is for the result of `EXPLAIN` and `EXPLAIN ANALYZE`, which gives each plan
/// as a text column.
pub(crate) fn shorten_plan_stream(
    stream: datafusion::execution::SendableRecordBatchStream,
) -> datafusion::execution::SendableRecordBatchStream {
    use futures::StreamExt;

    let schema = stream.schema();
    Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
        schema,
        stream.map(shorten_plan_batch),
    ))
}

/// The batch with each text of its `Utf8` columns cut by [`shorten_plan`].
fn shorten_plan_batch(
    batch: datafusion::error::Result<arrow::record_batch::RecordBatch>,
) -> datafusion::error::Result<arrow::record_batch::RecordBatch> {
    use arrow::array::{Array, ArrayRef, AsArray, StringBuilder};
    use arrow::datatypes::DataType;

    let batch = batch?;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for column in batch.columns() {
        if column.data_type() != &DataType::Utf8 {
            columns.push(column.clone());
            continue;
        }
        let mut short = StringBuilder::new();
        for text in column.as_string::<i32>() {
            match text {
                Some(text) => short.append_value(shorten_plan(text)),
                None => short.append_null(),
            }
        }
        columns.push(std::sync::Arc::new(short.finish()));
    }
    Ok(arrow::record_batch::RecordBatch::try_new(batch.schema(), columns)?)
}

/// The error with each long list of valid columns replaced by the nearest names.
///
/// DataFusion names every column of the input in an unknown-column error. With more
/// than [`MAX_LIST_ITEMS`] columns, the error from here gives the unknown name, at
/// most [`MAX_NEAR_NAMES`] near names and the column count. A shorter error is not
/// changed.
fn shorten_column_errors(error: DataFusionError) -> DataFusionError {
    match error {
        DataFusionError::SchemaError(schema_error, backtrace) => match *schema_error {
            SchemaError::FieldNotFound {
                field,
                valid_fields,
            } if valid_fields.len() > MAX_LIST_ITEMS => {
                DataFusionError::Plan(unknown_column_text(&field, &valid_fields))
            }
            other => DataFusionError::SchemaError(Box::new(other), backtrace),
        },
        DataFusionError::Context(text, inner) => {
            DataFusionError::Context(text, Box::new(shorten_column_errors(*inner)))
        }
        DataFusionError::Diagnostic(diagnostic, inner) => {
            DataFusionError::Diagnostic(diagnostic, Box::new(shorten_column_errors(*inner)))
        }
        DataFusionError::Collection(errors) => {
            DataFusionError::Collection(errors.into_iter().map(shorten_column_errors).collect())
        }
        other => other,
    }
}

/// [`shorten_column_errors`] for an error of a query.
///
/// Only an error that is a DataFusion error itself changes. An error with a context
/// around the DataFusion error stays as it is.
pub(crate) fn shorten_query_error(error: anyhow::Error) -> anyhow::Error {
    // With a context, the first error of the chain is the context.
    let is_long = match error.chain().next() {
        Some(outer) => match outer.downcast_ref::<DataFusionError>() {
            Some(error) => has_long_column_error(error),
            None => false,
        },
        None => false,
    };
    if !is_long {
        return error;
    }
    match error.downcast::<DataFusionError>() {
        Ok(error) => shorten_column_errors(error).into(),
        Err(error) => error,
    }
}

/// `true` when [`shorten_column_errors`] changes `error`.
fn has_long_column_error(error: &DataFusionError) -> bool {
    match error {
        DataFusionError::SchemaError(schema_error, _) => matches!(
            schema_error.as_ref(),
            SchemaError::FieldNotFound { valid_fields, .. } if valid_fields.len() > MAX_LIST_ITEMS
        ),
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            has_long_column_error(inner)
        }
        DataFusionError::Collection(errors) => errors.iter().any(has_long_column_error),
        _ => false,
    }
}

/// The text of an unknown-column error for an input with many columns.
fn unknown_column_text(field: &Column, valid_fields: &[Column]) -> String {
    use datafusion::common::utils::datafusion_strsim::levenshtein_with_buffer;

    let wanted = field.name().to_lowercase();
    let wanted_chars = wanted.chars().count();
    // One buffer for all names, so a wide input does not allocate per name.
    let mut buffer: Vec<usize> = Vec::new();
    // `(distance, index)`, so a sort gives the nearest name first.
    let mut near: Vec<(usize, usize)> = Vec::new();
    for (index, valid) in valid_fields.iter().enumerate() {
        let name = valid.name().to_lowercase();
        let distance = levenshtein_with_buffer(&wanted, &name, &mut buffer);
        let longest = wanted_chars.max(name.chars().count());
        // A name that needs more than half of its characters changed is not near.
        if distance * 2 <= longest || (!wanted.is_empty() && name.contains(&wanted)) {
            near.push((distance, index));
        }
    }
    near.sort_unstable();
    near.truncate(MAX_NEAR_NAMES);

    let mut names: Vec<String> = Vec::new();
    let mut other_case: Option<&Column> = None;
    for (_, index) in &near {
        let column = &valid_fields[*index];
        names.push(column.quoted_flat_name());
        let differs_by_case =
            column.name() != field.name() && column.name().to_lowercase() == wanted;
        if differs_by_case && other_case.is_none() {
            other_case = Some(column);
        }
    }

    let mut text = format!("No field named {}.", field.quoted_flat_name());
    if !names.is_empty() {
        text.push_str(&format!(" Nearest names: {}.", names.join(", ")));
    }
    if let Some(column) = other_case {
        text.push_str(&format!(
            " Column names are case sensitive. Use double quotes for the {} column.",
            column.quoted_flat_name()
        ));
    }
    text.push_str(&format!(
        " The input has {} columns. Use DESCRIBE to see all names.",
        valid_fields.len()
    ));
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(count: usize) -> Vec<String> {
        let mut names = Vec::with_capacity(count);
        for i in 0..count {
            names.push(format!("t.c{i}"));
        }
        names
    }

    #[test]
    fn a_short_line_is_unchanged() {
        let line = "TableScan: t projection=[a, b, c], filters=[a > Int64(1)]";
        assert_eq!(shorten_plan_text(line), line);
    }

    #[test]
    fn a_long_list_in_brackets_is_cut() {
        let line = format!("  TableScan: t projection=[{}], fetch=5", names(10_000).join(", "));

        let short = shorten_plan_text(&line);

        let kept = names(MAX_LIST_ITEMS).join(", ");
        assert_eq!(
            short,
            format!("  TableScan: t projection=[{kept}, … (9980 more)], fetch=5")
        );
    }

    #[test]
    fn a_long_list_without_brackets_is_cut() {
        let line = format!("Projection: {}", names(25).join(", "));

        let short = shorten_plan_text(&line);

        assert!(short.starts_with("Projection: t.c0, t.c1,"), "{short}");
        assert!(short.ends_with("t.c19, … (5 more)"), "{short}");
    }

    #[test]
    fn a_comma_in_a_call_or_a_quoted_text_is_not_a_separator() {
        let mut items: Vec<String> = Vec::new();
        for i in 0..25 {
            items.push(format!("coalesce(t.c{i}, Utf8('a,b')) AS \"x,{i}\""));
        }
        let line = format!("Projection: {}", items.join(", "));

        let short = shorten_plan_text(&line);

        let kept = items[..MAX_LIST_ITEMS].join(", ");
        assert_eq!(short, format!("Projection: {kept}, … (5 more)"));
    }

    #[test]
    fn a_list_that_is_not_a_column_list_keeps_all_its_items() {
        let mut metrics: Vec<String> = Vec::new();
        let mut values: Vec<String> = Vec::new();
        for i in 0..30 {
            metrics.push(format!("metric_{i}={i}"));
            values.push(format!("Int64({i})"));
        }
        let line = format!(
            "DataSourceExec: projection=[{}], predicate=a IN ([{}]), metrics=[{}]",
            names(30).join(", "),
            values.join(", "),
            metrics.join(", ")
        );

        let short = shorten_plan_text(&line);

        assert!(short.contains("t.c19, … (10 more)], predicate="), "{short}");
        assert!(short.contains("Int64(28), Int64(29)]), metrics=["), "{short}");
        assert!(short.ends_with("metric_28=28, metric_29=29]"), "{short}");
    }

    #[test]
    fn a_long_line_that_is_not_a_projection_is_unchanged() {
        let line = format!("Sort: {}", names(30).join(", "));

        assert_eq!(shorten_plan_text(&line), line);
    }

    #[test]
    fn each_line_is_cut_on_its_own() {
        let long = format!("Projection: {}", names(30).join(", "));
        let text = format!("{long}\n  Filter: t.c0 > Int64(1)\n{long}");

        let short = shorten_plan_text(&text);

        let lines: Vec<&str> = short.split('\n').collect();
        assert_eq!(lines.len(), 3);
        assert!(lines[0].ends_with("… (10 more)"), "{short}");
        assert_eq!(lines[1], "  Filter: t.c0 > Int64(1)");
        assert!(lines[2].ends_with("… (10 more)"), "{short}");
    }

    #[test]
    fn a_list_that_the_line_does_not_close_is_cut() {
        let line = format!("ProjectionExec: expr=[{}", names(30).join(", "));

        let short = shorten_plan_text(&line);

        assert!(short.ends_with("t.c19, … (10 more)"), "{short}");
    }

    #[test]
    fn a_json_column_list_is_cut_and_each_other_array_is_not() {
        let child = serde_json::json!({ "Node Type": "TableScan", "Output": names(3) });
        let children = vec![child; 30];
        let mut plan = serde_json::json!([{ "Plan": {
            "Node Type": "Union",
            "Output": names(10_000),
            "Expressions": names(30),
            "Details": format!("ProjectionExec: expr=[{}]", names(30).join(", ")),
            "Files": names(30),
            "Plans": children,
        }}]);

        shorten_plan_json(&mut plan);

        let root = &plan[0]["Plan"];
        let output = root["Output"].as_array().unwrap();
        assert_eq!(output.len(), MAX_LIST_ITEMS + 1);
        assert_eq!(output[MAX_LIST_ITEMS], "… (9980 more)");
        assert_eq!(root["Expressions"].as_array().unwrap().len(), MAX_LIST_ITEMS + 1);
        assert!(root["Details"].as_str().unwrap().ends_with("… (10 more)]"));
        assert_eq!(root["Files"].as_array().unwrap().len(), 30);
        assert_eq!(root["Plans"].as_array().unwrap().len(), 30);
    }

    #[test]
    fn a_plan_in_json_text_stays_json() {
        let text = serde_json::to_string_pretty(&serde_json::json!({ "Output": names(50) })).unwrap();

        let short: serde_json::Value = serde_json::from_str(&shorten_plan(&text)).unwrap();

        assert_eq!(short["Output"].as_array().unwrap().len(), MAX_LIST_ITEMS + 1);
    }

    fn field_not_found(field: &str, columns: usize) -> DataFusionError {
        let mut valid_fields: Vec<Column> = Vec::with_capacity(columns + 3);
        for i in 0..columns {
            valid_fields.push(Column::new(Some("t"), format!("c{i}")));
        }
        valid_fields.push(Column::new(Some("t"), "temperature"));
        valid_fields.push(Column::new(Some("t"), "temperature_qc"));
        valid_fields.push(Column::new(Some("t"), "Depth"));
        DataFusionError::SchemaError(
            Box::new(SchemaError::FieldNotFound {
                field: Box::new(Column::new_unqualified(field)),
                valid_fields,
            }),
            Box::new(None),
        )
    }

    #[test]
    fn an_error_on_a_narrow_input_is_unchanged() {
        let error = field_not_found("temprature", 5);
        let text = error.to_string();

        assert!(!has_long_column_error(&error));
        assert_eq!(shorten_column_errors(error).to_string(), text);
    }

    #[test]
    fn an_error_on_a_wide_input_gives_the_nearest_names_and_the_count() {
        let error = field_not_found("temprature", 10_000);
        assert!(has_long_column_error(&error));

        let text = shorten_column_errors(error).to_string();

        assert!(text.len() < 400, "{text}");
        assert!(
            text.contains("No field named temprature. Nearest names: t.temperature, t.temperature_qc."),
            "{text}"
        );
        assert!(text.contains("The input has 10003 columns."), "{text}");
        assert!(!text.contains("c9999"), "{text}");
    }

    #[test]
    fn a_name_that_differs_by_case_gets_the_quote_hint() {
        let text = shorten_column_errors(field_not_found("depth", 10_000)).to_string();

        assert!(text.contains("Nearest names: t.\"Depth\""), "{text}");
        assert!(text.contains("Use double quotes for the t.\"Depth\" column."), "{text}");
    }

    #[test]
    fn a_name_with_no_near_name_gives_only_the_count() {
        let text = shorten_column_errors(field_not_found("zzzzzzzzzzzz", 10_000)).to_string();

        assert!(!text.contains("Nearest names"), "{text}");
        assert!(text.contains("The input has 10003 columns."), "{text}");
    }

    #[test]
    fn an_error_inside_a_context_is_shortened() {
        let error = DataFusionError::Context(
            "planning".to_string(),
            Box::new(field_not_found("temprature", 10_000)),
        );
        assert!(has_long_column_error(&error));

        let text = shorten_column_errors(error).to_string();

        assert!(text.len() < 400, "{text}");
        assert!(text.contains("planning"), "{text}");
    }
}
