//! Readers and parsers for cgroup v2 interface files.
//!
//! All readers are tolerant: a missing or unreadable file leaves the
//! corresponding field at its default (`0` / `None`) instead of failing, since
//! a controller may not be enabled on a given cgroup and a scope can vanish
//! mid-read. Only a missing cgroup directory is an error.

use std::path::Path;

use anyhow::{bail, Result};

/// `memory.events` counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MemoryEvents {
    pub low: u64,
    pub high: u64,
    pub max: u64,
    pub oom: u64,
    pub oom_kill: u64,
    pub oom_group_kill: u64,
}

/// Selected `cpu.stat` fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CpuStat {
    pub usage_usec: u64,
    pub user_usec: u64,
    pub system_usec: u64,
    pub nr_periods: u64,
    pub nr_throttled: u64,
    pub throttled_usec: u64,
}

/// A snapshot of one cgroup's resource state.
///
/// Limits use `None` for `max` (unlimited) and for "file not present".
#[derive(Debug, Clone, PartialEq, Default)]
pub struct CgroupStats {
    /// `memory.current`, bytes.
    pub memory_current: u64,
    /// `memory.high`, bytes; `None` = max / absent.
    pub memory_high: Option<u64>,
    /// `memory.max`, bytes; `None` = max / absent.
    pub memory_max: Option<u64>,
    pub memory_events: MemoryEvents,
    pub cpu: CpuStat,
    /// `pids.current`.
    pub pids_current: u64,
    /// `pids.max`; `None` = max / absent.
    pub pids_max: Option<u64>,
    /// `memory.pressure` `some avg10`.
    pub memory_pressure_some_avg10: Option<f64>,
    /// `cpu.pressure` `some avg10`.
    pub cpu_pressure_some_avg10: Option<f64>,
    /// `cgroup.events` `populated`.
    pub populated: Option<bool>,
    /// `cgroup.events` `frozen`.
    pub frozen: Option<bool>,
    /// `memory.stat` `file` (page cache, including tmpfs/shmem), bytes.
    pub memory_file: Option<u64>,
    /// `memory.stat` `shmem` (tmpfs, shared memory), bytes.
    pub memory_shmem: Option<u64>,
    /// `memory.peak`, bytes (kernel 5.19+).
    pub memory_peak: Option<u64>,
}

impl CgroupStats {
    /// `memory.current` minus reclaimable page cache (`file - shmem` from
    /// `memory.stat`). Page cache left behind by finished jobs is charged to
    /// the slice and only reclaimed near `memory.high`, so raw
    /// `memory.current` overstates how much memory is really in use.
    /// Without `memory.stat` this is plain `memory.current`.
    pub fn memory_in_use(&self) -> u64 {
        let cache = self.memory_file.unwrap_or(0).saturating_sub(self.memory_shmem.unwrap_or(0));
        self.memory_current.saturating_sub(cache)
    }
}

/// Read every stat this crate knows about from cgroup directory `dir`.
pub fn read_stats(dir: &Path) -> Result<CgroupStats> {
    if !dir.is_dir() {
        bail!("cgroup {} does not exist", dir.display());
    }
    let read = |name: &str| std::fs::read_to_string(dir.join(name)).ok();
    let mut s = CgroupStats::default();
    // `cgroup.events` first: if it says the cgroup is empty, the counters
    // read below already include everything that happened before it
    // emptied (an OOM kill is counted before the victim gets SIGKILL). Read
    // the other way round, a kill-and-exit between the two reads would look
    // like "empty, never OOM-killed".
    if let Some(v) = read("cgroup.events") {
        let (populated, frozen) = parse_cgroup_events(&v);
        s.populated = populated;
        s.frozen = frozen;
    }
    if let Some(v) = read("memory.current") {
        s.memory_current = v.trim().parse().unwrap_or(0);
    }
    s.memory_high = read("memory.high").and_then(|v| parse_limit(&v));
    s.memory_max = read("memory.max").and_then(|v| parse_limit(&v));
    if let Some(v) = read("memory.events") {
        s.memory_events = parse_memory_events(&v);
    }
    if let Some(v) = read("cpu.stat") {
        s.cpu = parse_cpu_stat(&v);
    }
    if let Some(v) = read("pids.current") {
        s.pids_current = v.trim().parse().unwrap_or(0);
    }
    s.pids_max = read("pids.max").and_then(|v| parse_limit(&v));
    s.memory_pressure_some_avg10 = read("memory.pressure").and_then(|v| parse_pressure_some_avg10(&v));
    s.cpu_pressure_some_avg10 = read("cpu.pressure").and_then(|v| parse_pressure_some_avg10(&v));
    if let Some(v) = read("memory.stat") {
        for (k, n) in parse_flat_keyed(&v) {
            match k {
                "file" => s.memory_file = Some(n),
                "shmem" => s.memory_shmem = Some(n),
                _ => {}
            }
        }
    }
    s.memory_peak = read("memory.peak").and_then(|v| v.trim().parse().ok());
    Ok(s)
}

/// Parse a limit file value: `"max"` → `None`, a number → `Some(n)`,
/// garbage → `None`.
pub fn parse_limit(s: &str) -> Option<u64> {
    let s = s.trim();
    if s == "max" {
        None
    } else {
        s.parse().ok()
    }
}

/// Parse a flat-keyed file (`key value` per line). Unparseable lines are
/// skipped.
pub fn parse_flat_keyed(s: &str) -> Vec<(&str, u64)> {
    s.lines()
        .filter_map(|l| {
            let mut it = l.split_whitespace();
            let k = it.next()?;
            let v = it.next()?.parse().ok()?;
            Some((k, v))
        })
        .collect()
}

/// Parse `memory.events` (or `memory.events.local`).
pub fn parse_memory_events(s: &str) -> MemoryEvents {
    let mut e = MemoryEvents::default();
    for (k, v) in parse_flat_keyed(s) {
        match k {
            "low" => e.low = v,
            "high" => e.high = v,
            "max" => e.max = v,
            "oom" => e.oom = v,
            "oom_kill" => e.oom_kill = v,
            "oom_group_kill" => e.oom_group_kill = v,
            _ => {}
        }
    }
    e
}

/// Parse `cpu.stat`.
pub fn parse_cpu_stat(s: &str) -> CpuStat {
    let mut c = CpuStat::default();
    for (k, v) in parse_flat_keyed(s) {
        match k {
            "usage_usec" => c.usage_usec = v,
            "user_usec" => c.user_usec = v,
            "system_usec" => c.system_usec = v,
            "nr_periods" => c.nr_periods = v,
            "nr_throttled" => c.nr_throttled = v,
            "throttled_usec" => c.throttled_usec = v,
            _ => {}
        }
    }
    c
}

/// `some avg10=` from a PSI file (`memory.pressure`, `cpu.pressure`, ...).
pub fn parse_pressure_some_avg10(s: &str) -> Option<f64> {
    let line = s.lines().find(|l| l.starts_with("some "))?;
    line.split_whitespace()
        .find_map(|f| f.strip_prefix("avg10="))
        .and_then(|v| v.parse().ok())
}

/// `(populated, frozen)` from `cgroup.events`.
pub fn parse_cgroup_events(s: &str) -> (Option<bool>, Option<bool>) {
    let mut populated = None;
    let mut frozen = None;
    for (k, v) in parse_flat_keyed(s) {
        match k {
            "populated" => populated = Some(v != 0),
            "frozen" => frozen = Some(v != 0),
            _ => {}
        }
    }
    (populated, frozen)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits() {
        assert_eq!(parse_limit("max\n"), None);
        assert_eq!(parse_limit("17179869184\n"), Some(17179869184));
        assert_eq!(parse_limit("junk"), None);
    }

    #[test]
    fn flat_keyed() {
        assert_eq!(
            parse_flat_keyed("a 1\nbad\nb x\n c  22 \n\n"),
            vec![("a", 1), ("c", 22)]
        );
        assert!(parse_flat_keyed("").is_empty());
    }

    #[test]
    fn memory_events() {
        let e = parse_memory_events("low 0\nhigh 12\nmax 3\noom 1\noom_kill 2\noom_group_kill 0\n");
        assert_eq!(
            e,
            MemoryEvents { low: 0, high: 12, max: 3, oom: 1, oom_kill: 2, oom_group_kill: 0 }
        );
        assert_eq!(parse_memory_events(""), MemoryEvents::default());
    }

    #[test]
    fn cpu_stat() {
        let c = parse_cpu_stat(
            "usage_usec 1000\nuser_usec 600\nsystem_usec 400\ncore_sched.force_idle_usec 0\nnr_periods 50\nnr_throttled 7\nthrottled_usec 9000\nnr_bursts 0\nburst_usec 0\n",
        );
        assert_eq!(c.usage_usec, 1000);
        assert_eq!(c.nr_throttled, 7);
        assert_eq!(c.throttled_usec, 9000);
    }

    #[test]
    fn pressure() {
        let s = "some avg10=12.34 avg60=1.00 avg300=0.00 total=123\nfull avg10=5.00 avg60=0.00 avg300=0.00 total=1\n";
        assert_eq!(parse_pressure_some_avg10(s), Some(12.34));
        assert_eq!(parse_pressure_some_avg10("full avg10=1.0\n"), None);
    }

    #[test]
    fn cgroup_events() {
        assert_eq!(parse_cgroup_events("populated 1\nfrozen 0\n"), (Some(true), Some(false)));
        assert_eq!(parse_cgroup_events("populated 0\n"), (Some(false), None));
    }

    #[test]
    fn read_stats_from_fake_dir() {
        let dir = std::env::temp_dir().join(format!("ration-stats-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("memory.current"), "4096\n").unwrap();
        std::fs::write(dir.join("memory.high"), "max\n").unwrap();
        std::fs::write(dir.join("memory.max"), "8192\n").unwrap();
        std::fs::write(dir.join("memory.events"), "oom_kill 1\n").unwrap();
        std::fs::write(dir.join("cgroup.events"), "populated 1\nfrozen 1\n").unwrap();
        std::fs::write(dir.join("cpu.pressure"), "some avg10=3.50 avg60=0 avg300=0 total=0\n").unwrap();
        std::fs::write(dir.join("memory.stat"), "anon 1024\nfile 3072\nshmem 1024\n").unwrap();
        std::fs::write(dir.join("memory.peak"), "8000\n").unwrap();
        let s = read_stats(&dir).unwrap();
        assert_eq!((s.memory_file, s.memory_shmem, s.memory_peak), (Some(3072), Some(1024), Some(8000)));
        // 4096 current − (3072 file − 1024 shmem) reclaimable cache.
        assert_eq!(s.memory_in_use(), 2048);
        assert_eq!(s.memory_current, 4096);
        assert_eq!(s.memory_high, None);
        assert_eq!(s.memory_max, Some(8192));
        assert_eq!(s.memory_events.oom_kill, 1);
        assert_eq!(s.populated, Some(true));
        assert_eq!(s.frozen, Some(true));
        assert_eq!(s.cpu_pressure_some_avg10, Some(3.5));
        assert_eq!(s.memory_pressure_some_avg10, None);
        assert_eq!(s.pids_current, 0);
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(read_stats(&dir).is_err());
    }
}
