//! The newest log lines of the server, kept in memory for `GET /api/admin/logs`.
//!
//! [`LogLayer`] gets the same events as stdout and the log file. The lines are here
//! also when the server writes no file, such as in a container. A restart clears them.

use std::collections::VecDeque;
use std::fmt::Debug;
use std::sync::Arc;

use parking_lot::Mutex;
use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

/// The most lines that the buffer holds.
pub const MAX_LINES: usize = 10_000;
/// The most text that the buffer holds, in bytes.
const MAX_BYTES: usize = 16 * 1024 * 1024;
/// The longest value of one field, in characters.
const MAX_VALUE_CHARS: usize = 4000;
/// The target of the two lines that the router writes for each HTTP request.
pub const REQUEST_TARGET: &str = "beacon_server::axum::router";
/// The route that reads this buffer. Its own requests are not kept, or a page that
/// refreshes would fill the buffer.
const LOGS_ROUTE: &str = "/api/admin/logs";

/// A span around a log line.
#[derive(Debug, Clone)]
pub struct LogSpan {
    pub name: &'static str,
    pub fields: Map<String, Value>,
}

/// One log line.
#[derive(Debug)]
pub struct LogLine {
    /// Counts from 1 since the start of the server.
    pub id: u64,
    pub time: chrono::DateTime<chrono::Utc>,
    pub level: Level,
    /// The module that wrote the line.
    pub target: String,
    pub message: String,
    pub fields: Map<String, Value>,
    /// The outer span comes first.
    pub spans: Vec<LogSpan>,
}

impl LogLine {
    /// The text size of the line, for the memory limit.
    fn size(&self) -> usize {
        let mut size = self.target.len() + self.message.len() + fields_size(&self.fields);
        for span in &self.spans {
            size += span.name.len() + fields_size(&span.fields);
        }
        size
    }

    /// Whether the line contains `text`, which is in lowercase.
    fn contains(&self, text: &str) -> bool {
        if self.message.to_lowercase().contains(text) || self.target.to_lowercase().contains(text) {
            return true;
        }
        if fields_contain(&self.fields, text) {
            return true;
        }
        for span in &self.spans {
            if fields_contain(&span.fields, text) {
                return true;
            }
        }
        false
    }
}

fn fields_size(fields: &Map<String, Value>) -> usize {
    let mut size = 0;
    for (name, value) in fields {
        size += name.len() + value.as_str().map_or(8, str::len);
    }
    size
}

fn fields_contain(fields: &Map<String, Value>, text: &str) -> bool {
    for value in fields.values() {
        let found = match value {
            Value::String(value) => value.to_lowercase().contains(text),
            other => other.to_string().contains(text),
        };
        if found {
            return true;
        }
    }
    false
}

/// Which lines a reader wants.
#[derive(Debug, Clone)]
pub struct LogFilter {
    /// The least important level.
    pub level: Level,
    /// A text in the message, the target or a field. Case does not matter.
    pub search: String,
    /// False leaves out the lines of HTTP requests that did not fail.
    pub requests: bool,
    pub limit: usize,
}

#[derive(Debug, Default)]
struct Lines {
    lines: VecDeque<Arc<LogLine>>,
    bytes: usize,
    last_id: u64,
}

/// The newest log lines.
#[derive(Debug, Default)]
pub struct LogBuffer {
    inner: Mutex<Lines>,
}

impl LogBuffer {
    /// The layer that fills this buffer.
    pub fn layer(self: &Arc<Self>) -> LogLayer {
        LogLayer {
            buffer: self.clone(),
        }
    }

    /// The lines that match `filter`, newest first.
    pub fn read(&self, filter: &LogFilter) -> Vec<Arc<LogLine>> {
        // The search runs on a copy of the list, so it never stops a writer.
        let lines = self.inner.lock().lines.clone();
        let search = filter.search.trim().to_lowercase();
        let mut found = Vec::new();
        for line in lines.iter().rev() {
            if found.len() == filter.limit {
                break;
            }
            // `tracing` orders ERROR below TRACE.
            if line.level > filter.level {
                continue;
            }
            if !filter.requests && line.target == REQUEST_TARGET && line.level >= Level::INFO {
                continue;
            }
            if search.is_empty() || line.contains(&search) {
                found.push(line.clone());
            }
        }
        found
    }

    fn push(&self, mut line: LogLine) {
        let size = line.size();
        let mut inner = self.inner.lock();
        inner.last_id += 1;
        line.id = inner.last_id;
        inner.bytes += size;
        inner.lines.push_back(Arc::new(line));
        while inner.lines.len() > MAX_LINES || inner.bytes > MAX_BYTES {
            let Some(oldest) = inner.lines.pop_front() else {
                break;
            };
            inner.bytes -= oldest.size();
        }
    }
}

/// Copies each log event to a [`LogBuffer`].
#[derive(Debug)]
pub struct LogLayer {
    buffer: Arc<LogBuffer>,
}

/// The fields of a span, which stay with the span.
#[derive(Debug, Default)]
struct SpanFields(Map<String, Value>);

impl<S> Layer<S> for LogLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attributes: &Attributes<'_>, id: &Id, context: Context<'_, S>) {
        let mut fields = FieldReader::default();
        attributes.record(&mut fields);
        if let Some(span) = context.span(id) {
            span.extensions_mut().insert(SpanFields(fields.0));
        }
    }

    fn on_record(&self, id: &Id, values: &Record<'_>, context: Context<'_, S>) {
        let mut fields = FieldReader::default();
        values.record(&mut fields);
        if let Some(span) = context.span(id) {
            if let Some(known) = span.extensions_mut().get_mut::<SpanFields>() {
                known.0.extend(fields.0);
            }
        }
    }

    fn on_event(&self, event: &Event<'_>, context: Context<'_, S>) {
        let mut spans = Vec::new();
        if let Some(scope) = context.event_scope(event) {
            for span in scope.from_root() {
                let fields = match span.extensions().get::<SpanFields>() {
                    Some(fields) => fields.0.clone(),
                    None => Map::new(),
                };
                if reads_the_log(&fields) {
                    return;
                }
                spans.push(LogSpan {
                    name: span.name(),
                    fields,
                });
            }
        }
        let mut reader = FieldReader::default();
        event.record(&mut reader);
        let mut fields = reader.0;
        let message = take_text(&mut fields, "message").unwrap_or_default();
        // A line of the `log` crate has its module in a field.
        let target = match take_text(&mut fields, "log.target") {
            Some(target) => target,
            None => event.metadata().target().to_string(),
        };
        for name in ["log.module_path", "log.file", "log.line"] {
            fields.remove(name);
        }
        self.buffer.push(LogLine {
            id: 0,
            time: chrono::Utc::now(),
            level: *event.metadata().level(),
            target,
            message,
            fields,
            spans,
        });
    }
}

/// Whether these are the fields of a request for [`LOGS_ROUTE`].
fn reads_the_log(fields: &Map<String, Value>) -> bool {
    match fields.get("matched_path") {
        Some(Value::String(path)) => path.ends_with(LOGS_ROUTE),
        _ => false,
    }
}

fn take_text(fields: &mut Map<String, Value>, name: &str) -> Option<String> {
    match fields.remove(name)? {
        Value::String(text) => Some(text),
        other => Some(other.to_string()),
    }
}

/// Reads the fields of an event or a span as JSON values.
#[derive(Debug, Default)]
struct FieldReader(Map<String, Value>);

impl FieldReader {
    fn add(&mut self, field: &Field, value: Value) {
        self.0.insert(field.name().to_string(), value);
    }

    fn add_text(&mut self, field: &Field, mut text: String) {
        if let Some((end, _)) = text.char_indices().nth(MAX_VALUE_CHARS) {
            text.truncate(end);
            text.push('…');
        }
        self.add(field, Value::String(text));
    }
}

impl Visit for FieldReader {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        self.add_text(field, format!("{value:?}"));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.add_text(field, value.to_string());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.add(field, Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.add(field, Value::from(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.add(field, Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.add(field, Value::from(value));
    }
}

#[cfg(test)]
#[path = "../tests/logs.rs"]
mod tests;
