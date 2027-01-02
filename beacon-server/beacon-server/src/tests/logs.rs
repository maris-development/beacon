//! Tests of the log lines that the server keeps in memory.

use std::sync::Arc;

use serde_json::json;
use tracing::Level;
use tracing_subscriber::layer::SubscriberExt;

use super::{LogBuffer, LogFilter, LogLine, MAX_BYTES, MAX_LINES, MAX_VALUE_CHARS, REQUEST_TARGET};

fn all() -> LogFilter {
    LogFilter {
        level: Level::TRACE,
        search: String::new(),
        requests: true,
        limit: usize::MAX,
    }
}

/// A buffer that gets each event of this thread while the guard lives.
fn recording() -> (Arc<LogBuffer>, tracing::subscriber::DefaultGuard) {
    let buffer = Arc::new(LogBuffer::default());
    let subscriber = tracing_subscriber::registry().with(buffer.layer());
    (buffer, tracing::subscriber::set_default(subscriber))
}

fn messages(lines: &[Arc<LogLine>]) -> Vec<&str> {
    let mut messages = Vec::new();
    for line in lines {
        messages.push(line.message.as_str());
    }
    messages
}

#[test]
fn a_line_has_its_fields_and_spans() {
    let (buffer, _guard) = recording();
    let span = tracing::info_span!("query", query_id = "q-1", rows = tracing::field::Empty);
    span.record("rows", 7);
    span.in_scope(|| tracing::warn!(duration_ms = 12, error = %"no table", "query failed"));

    let lines = buffer.read(&all());
    assert_eq!(lines.len(), 1);
    let line = &lines[0];
    assert_eq!((line.id, line.level), (1, Level::WARN));
    assert_eq!(line.message, "query failed");
    assert!(line.target.ends_with("logs::tests"), "{}", line.target);
    assert_eq!(
        json!(line.fields),
        json!({"duration_ms": 12, "error": "no table"})
    );
    assert_eq!(line.spans[0].name, "query");
    assert_eq!(
        json!(line.spans[0].fields),
        json!({"query_id": "q-1", "rows": 7})
    );
}

#[test]
fn a_filter_selects_by_level_text_and_limit() {
    let (buffer, _guard) = recording();
    tracing::debug!("one");
    tracing::info!("two");
    tracing::info!(target: REQUEST_TARGET, path = "/api/Tables", "three");
    tracing::error!(target: REQUEST_TARGET, "four");

    assert_eq!(
        messages(&buffer.read(&all())),
        ["four", "three", "two", "one"]
    );
    let level = LogFilter {
        level: Level::INFO,
        ..all()
    };
    assert_eq!(messages(&buffer.read(&level)), ["four", "three", "two"]);
    let search = LogFilter {
        search: " api/tables ".to_string(),
        ..all()
    };
    assert_eq!(messages(&buffer.read(&search)), ["three"]);
    // A request that failed stays.
    let quiet = LogFilter {
        requests: false,
        ..all()
    };
    assert_eq!(messages(&buffer.read(&quiet)), ["four", "two", "one"]);
    let limit = LogFilter { limit: 1, ..all() };
    assert_eq!(messages(&buffer.read(&limit)), ["four"]);
}

#[test]
fn the_requests_for_the_log_are_not_kept() {
    let (buffer, _guard) = recording();
    for path in ["/admin/api/admin/logs", "/api/tables"] {
        let span = tracing::info_span!("http_request", matched_path = path);
        tracing::info!(parent: &span, "{path}");
    }
    assert_eq!(messages(&buffer.read(&all())), ["/api/tables"]);
}

#[test]
fn the_buffer_keeps_the_newest_lines() {
    let (buffer, _guard) = recording();
    for number in 0..MAX_LINES + 5 {
        tracing::info!("{number}");
    }
    let lines = buffer.read(&all());
    assert_eq!(lines.len(), MAX_LINES);
    assert_eq!(lines[0].message, (MAX_LINES + 4).to_string());
    assert_eq!(lines[MAX_LINES - 1].message, "5");
}

#[test]
fn the_buffer_has_a_memory_limit() {
    let (buffer, _guard) = recording();
    let text = "é".repeat(MAX_VALUE_CHARS + 1);
    for _ in 0..MAX_BYTES / MAX_VALUE_CHARS {
        tracing::info!("{text}");
    }
    let lines = buffer.read(&all());
    assert_eq!(lines[0].message.chars().count(), MAX_VALUE_CHARS + 1);
    assert!(lines[0].message.ends_with('…'));
    let mut bytes = 0;
    for line in &lines {
        bytes += line.size();
    }
    assert!(bytes <= MAX_BYTES && bytes > MAX_BYTES / 2, "{bytes}");
}
