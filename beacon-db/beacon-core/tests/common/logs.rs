//! A process-wide capture of the warnings that the tests log.

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

/// The log text that the subscriber writes.
#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

static BUFFER: OnceLock<Buffer> = OnceLock::new();

/// Installs the global capture of warnings and errors, one time for each test binary.
///
/// A global subscriber also sees the events of the worker threads of a multi-thread runtime.
pub fn capture() {
    BUFFER.get_or_init(|| {
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .finish();
        tracing::subscriber::set_global_default(subscriber)
            .expect("no other global subscriber in this test binary");
        buffer
    });
}

/// The text of each event since [`capture`].
pub fn captured() -> String {
    let buffer = BUFFER.get().expect("call capture first");
    String::from_utf8_lossy(&buffer.0.lock().unwrap()).into_owned()
}

/// Whether the load of `table` logged the warning for a location with its own store.
pub fn warned_own_store(table: &str) -> bool {
    let field = format!("table={table} ");
    captured().lines().any(|line| {
        line.contains("WARN")
            && line.contains("table location names its own store")
            && line.contains(&field)
    })
}
