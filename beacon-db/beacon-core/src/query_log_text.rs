//! The text of a query as the log shows it.

use crate::query::{InnerQuery, Query};

/// The longest query text that the log shows, in characters.
pub(crate) const MAX_LOG_TEXT_CHARS: usize = 4000;

/// The text of `query` for the `query started` log event.
///
/// A SQL query gives its SQL text as written. A JSON query gives its compact JSON body.
/// A text of more than [`MAX_LOG_TEXT_CHARS`] characters is cut, and a suffix gives the
/// number of characters that are not shown.
pub(crate) fn loggable_text(query: &Query) -> String {
    let text = match &query.inner {
        InnerQuery::Sql(sql) => sql.clone(),
        InnerQuery::Json(body) => serde_json::to_string(body)
            .unwrap_or_else(|_| "<not shown: the query has no JSON form>".to_string()),
    };
    cut(text)
}

/// Cuts `text` to [`MAX_LOG_TEXT_CHARS`] characters, on a character boundary.
pub(crate) fn cut(mut text: String) -> String {
    let Some((end, _)) = text.char_indices().nth(MAX_LOG_TEXT_CHARS) else {
        return text;
    };
    let removed = text[end..].chars().count();
    text.truncate(end);
    text.push_str(&format!("… ({removed} more characters)"));
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(sql: &str) -> String {
        loggable_text(&Query::sql(sql.to_string()))
    }

    #[test]
    fn a_sql_text_is_unchanged() {
        let sql = "SELECT a, 'it''s' AS b -- note\nFROM t /* c */ WHERE depth < 100";
        assert_eq!(log(sql), sql);
    }

    #[test]
    fn a_text_of_the_maximum_length_is_not_cut() {
        let sql = "x".repeat(MAX_LOG_TEXT_CHARS);
        assert_eq!(log(&sql), sql);
    }

    #[test]
    fn a_long_text_is_cut_on_a_character_boundary() {
        let sql = format!("SELECT '{}'", "é".repeat(5000));
        let text = log(&sql);
        let total = sql.chars().count();
        let suffix = format!("… ({} more characters)", total - MAX_LOG_TEXT_CHARS);
        assert!(text.ends_with(&suffix), "the suffix gives the count");
        assert_eq!(
            text.chars().count(),
            MAX_LOG_TEXT_CHARS + suffix.chars().count()
        );
    }

    #[test]
    fn a_json_query_logs_its_compact_body() {
        let query: Query = serde_json::from_value(serde_json::json!({
            "select": [{ "column": "temperature" }],
            "output": { "format": "csv" }
        }))
        .unwrap();
        let text = loggable_text(&query);
        assert!(text.starts_with('{') && text.contains("\"temperature\""), "{text}");
        assert!(!text.contains("csv"), "the output is a span field already: {text}");
        assert!(!text.contains('\n'), "{text}");
    }
}
