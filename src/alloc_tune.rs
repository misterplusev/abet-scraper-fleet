//! glibc allocator tuning + container memory readout for the 16 GB Space #3 daemon.
//!
//! The fleet allocates and frees ~1 M+ `CanonicalOffer` structs (20 heap Strings each) every few seconds
//! across 115 actors. glibc keeps freed pages per arena, so RSS tracks the high-water mark, not live data.
//!   - `M_ARENA_MAX` (default 2, `ABET_MALLOC_ARENA_MAX`) caps per-thread arenas.
//!   - `malloc_trim(0)` every `ABET_MALLOC_TRIM_SEC` (default 30) returns freed pages to the kernel.
//! Neither changes any data: they only change how freed memory is held.

use std::sync::atomic::{AtomicU64, Ordering};

pub static TRIMS: AtomicU64 = AtomicU64::new(0);
pub static LAST_TRIM_MS: AtomicU64 = AtomicU64::new(0);
pub static ARENA_MAX: AtomicU64 = AtomicU64::new(0);

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod glibc {
    extern "C" {
        pub fn mallopt(param: i32, value: i32) -> i32;
        pub fn malloc_trim(pad: usize) -> i32;
    }
    pub const M_ARENA_MAX: i32 = -8;
}

/// Applies `M_ARENA_MAX`; returns the value set (0 when unsupported or disabled).
pub fn configure_from_env() -> u64 {
    let arenas: i32 = std::env::var("ABET_MALLOC_ARENA_MAX")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(2);
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        if arenas > 0 && unsafe { glibc::mallopt(glibc::M_ARENA_MAX, arenas) } == 1 {
            ARENA_MAX.store(arenas as u64, Ordering::Relaxed);
            return arenas as u64;
        }
    }
    let _ = arenas;
    0
}

/// Returns freed heap pages to the OS. Blocking (walks arenas): call from `spawn_blocking`.
pub fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        let t0 = std::time::Instant::now();
        unsafe {
            glibc::malloc_trim(0);
        }
        TRIMS.fetch_add(1, Ordering::Relaxed);
        LAST_TRIM_MS.store(t0.elapsed().as_millis() as u64, Ordering::Relaxed);
    }
}

pub fn trim_interval_secs() -> u64 {
    std::env::var("ABET_MALLOC_TRIM_SEC")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(30)
}

fn read_u64(path: &str) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Container CPU: cumulative seconds used / throttled (cgroup v2) and the load average.
pub fn container_cpu_json() -> serde_json::Value {
    let stat = std::fs::read_to_string("/sys/fs/cgroup/cpu.stat").unwrap_or_default();
    let secs = |key: &str| {
        stat.lines()
            .find_map(|l| l.strip_prefix(key).and_then(|r| r.trim().parse::<f64>().ok()))
            .map(|us| (us / 100_000.0).round() / 10.0)
    };
    let load = std::fs::read_to_string("/proc/loadavg").ok();
    serde_json::json!({
        "usage_sec": secs("usage_usec "),
        "throttled_sec": secs("throttled_usec "),
        "load_1m": load.as_deref().and_then(|l| l.split(' ').next()).and_then(|v| v.parse::<f64>().ok()),
        "cpus": std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
    })
}

/// Whole-container memory (cgroup v2, then v1). The Rust RSS alone misses the Python launcher.
pub fn container_memory_json() -> serde_json::Value {
    let mib = |b: Option<u64>| b.map(|v| ((v as f64 / 1_048_576.0) * 10.0).round() / 10.0);
    let (cur, max, peak) = if std::path::Path::new("/sys/fs/cgroup/memory.current").exists() {
        (
            read_u64("/sys/fs/cgroup/memory.current"),
            read_u64("/sys/fs/cgroup/memory.max"),
            read_u64("/sys/fs/cgroup/memory.peak"),
        )
    } else {
        (
            read_u64("/sys/fs/cgroup/memory/memory.usage_in_bytes"),
            read_u64("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
            read_u64("/sys/fs/cgroup/memory/memory.max_usage_in_bytes"),
        )
    };
    serde_json::json!({
        "cgroup_current_mib": mib(cur),
        "cgroup_max_mib": mib(max.filter(|v| *v < (1u64 << 60))),
        "cgroup_peak_mib": mib(peak),
        "malloc_arena_max": ARENA_MAX.load(Ordering::Relaxed),
        "malloc_trims": TRIMS.load(Ordering::Relaxed),
        "last_trim_ms": LAST_TRIM_MS.load(Ordering::Relaxed),
    })
}
