//! Host and build information reported by `GET /api/info`.
//!
//! This is application telemetry, not engine state: the runtime has no opinion
//! about the machine it runs on, so the server owns it.

use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use sysinfo::{CpuRefreshKind, MemoryRefreshKind, RefreshKind, System};

/// Beacon system information returned by `GET /api/info`.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct SystemInfo {
    /// The running beacon build version.
    pub beacon_version: String,
    /// Host resource snapshot (CPUs, memory) gathered via `sysinfo`.
    /// Present only when `BEACON_ENABLE_SYS_INFO` is set; otherwise `null`.
    #[schema(value_type = Option<Object>)]
    pub system_info: Option<serde_json::Value>,
}

impl SystemInfo {
    /// The build version, and the host when there is a monitor for it.
    pub fn new(host: Option<&HostMonitor>) -> Self {
        Self {
            beacon_version: env!("CARGO_PKG_VERSION").to_string(),
            system_info: host.and_then(HostMonitor::snapshot),
        }
    }
}

/// Measures the host for the life of the server.
///
/// The CPU usage is the load between two measurements, so the monitor keeps the last one.
pub struct HostMonitor {
    state: Mutex<HostState>,
}

struct HostState {
    system: System,
    cpu_measured_at: Instant,
}

impl HostMonitor {
    /// Starts the monitor with a first measurement.
    pub fn new() -> Self {
        let kinds = RefreshKind::nothing()
            .with_cpu(CpuRefreshKind::everything())
            .with_memory(MemoryRefreshKind::everything());
        Self {
            state: Mutex::new(HostState {
                system: System::new_with_specifics(kinds),
                cpu_measured_at: Instant::now(),
            }),
        }
    }

    /// Measures the host and returns it as JSON, or `None` when that fails.
    pub fn snapshot(&self) -> Option<serde_json::Value> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.refresh();
        match serde_json::to_value(&state.system) {
            Ok(host) => Some(host),
            Err(error) => {
                tracing::warn!(%error, "failed to report the host information");
                None
            }
        }
    }
}

impl Default for HostMonitor {
    fn default() -> Self {
        Self::new()
    }
}

impl HostState {
    fn refresh(&mut self) {
        self.system.refresh_memory();
        // A shorter interval gives a wrong CPU usage, so the last value stays.
        if self.cpu_measured_at.elapsed() >= sysinfo::MINIMUM_CPU_UPDATE_INTERVAL {
            self.system.refresh_cpu_all();
            self.cpu_measured_at = Instant::now();
        }
    }
}

#[cfg(test)]
#[path = "../tests/sys.rs"]
mod tests;
