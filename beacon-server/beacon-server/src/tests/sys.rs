//! Tests of the host measurements for `GET /api/info`.

use std::time::Duration;

use serde_json::Value;

use super::HostMonitor;

fn cpu_usage(host: &Value) -> f64 {
    host["global_cpu_usage"]
        .as_f64()
        .expect("the host has a CPU usage")
}

/// A busy machine can have a full load for a moment, so the test measures more than once.
#[test]
fn the_cpu_usage_is_the_load_between_two_requests() {
    let monitor = HostMonitor::new();
    for _ in 0..40 {
        std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL + Duration::from_millis(50));
        let host = monitor.snapshot().expect("the host is measured");
        assert!(!host["cpus"].as_array().expect("a list of CPUs").is_empty());
        if (0.0..100.0).contains(&cpu_usage(&host)) {
            return;
        }
    }
    panic!("the CPU usage is 100% in each measurement");
}

#[test]
fn requests_close_together_get_the_same_cpu_usage() {
    let monitor = HostMonitor::new();
    std::thread::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL + Duration::from_millis(50));
    let mut state = monitor.state.lock().expect("the lock is free");
    state.refresh();
    let measured = state.system.global_cpu_usage();
    let time = state.cpu_measured_at;
    state.refresh();
    // A slow machine can pass the interval between the two calls.
    if state.cpu_measured_at == time {
        assert_eq!(state.system.global_cpu_usage(), measured);
    } else {
        assert!(state.cpu_measured_at - time >= sysinfo::MINIMUM_CPU_UPDATE_INTERVAL);
    }
}

#[test]
fn the_host_has_its_memory() {
    let host = HostMonitor::new().snapshot().expect("the host is measured");
    assert!(host["total_memory"].as_u64().expect("a memory size") > 0);
}
