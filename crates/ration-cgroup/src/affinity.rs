//! CPU lists and affinity (DESIGN.md §A2).
//!
//! `cpuset` is not delegated to the user manager, so CPU confinement is done
//! with `sched_setaffinity` on the adopted shell; children inherit it.

use anyhow::{bail, Context, Result};

/// Highest CPU index accepted in a CPU list (exclusive bound).
pub const MAX_CPUS: usize = 8192;

/// Parse a kernel-style CPU list (`"0-15"`, `"0,2,4-7"`, `"3"`) into a sorted,
/// de-duplicated list of CPU indices. Whitespace around items is ignored.
/// Empty lists, reversed ranges and indices ≥ [`MAX_CPUS`] are errors.
pub fn parse_cpu_list(s: &str) -> Result<Vec<usize>> {
    let mut out = Vec::new();
    for item in s.trim().split(',') {
        let item = item.trim();
        if item.is_empty() {
            bail!("empty item in CPU list {s:?}");
        }
        let (lo, hi) = match item.split_once('-') {
            Some((a, b)) => (a.trim(), b.trim()),
            None => (item, item),
        };
        let lo: usize = lo.parse().with_context(|| format!("bad CPU {lo:?} in {s:?}"))?;
        let hi: usize = hi.parse().with_context(|| format!("bad CPU {hi:?} in {s:?}"))?;
        if lo > hi {
            bail!("reversed range {item:?} in CPU list");
        }
        if hi >= MAX_CPUS {
            bail!("CPU {hi} out of range");
        }
        out.extend(lo..=hi);
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

/// Format CPU indices back into a compact list (`[0,1,2,5]` → `"0-2,5"`).
/// Input need not be sorted; duplicates are ignored.
pub fn format_cpu_list(cpus: &[usize]) -> String {
    let mut v = cpus.to_vec();
    v.sort_unstable();
    v.dedup();
    let mut parts = Vec::new();
    let mut i = 0;
    while i < v.len() {
        let start = v[i];
        let mut end = start;
        while i + 1 < v.len() && v[i + 1] == end + 1 {
            i += 1;
            end = v[i];
        }
        parts.push(if start == end { start.to_string() } else { format!("{start}-{end}") });
        i += 1;
    }
    parts.join(",")
}

/// Online CPUs from `/sys/devices/system/cpu/online`.
pub fn online_cpus() -> Result<Vec<usize>> {
    let s = std::fs::read_to_string("/sys/devices/system/cpu/online")
        .context("reading /sys/devices/system/cpu/online")?;
    parse_cpu_list(&s)
}

/// Default `cpus` setting: the first half (rounded up, at least one) of the
/// online CPUs, formatted as a list. Falls back to `"0"` if unreadable.
pub fn default_cpu_list() -> String {
    match online_cpus() {
        Ok(cpus) if !cpus.is_empty() => format_cpu_list(&first_half(&cpus)),
        _ => "0".to_string(),
    }
}

fn first_half(cpus: &[usize]) -> Vec<usize> {
    let n = cpus.len().div_ceil(2).max(1);
    cpus[..n.min(cpus.len())].to_vec()
}

/// Set the CPU affinity of process `pid` (all of its future children inherit
/// it). Only affects the given thread id; for a single-threaded shell that is
/// the whole process.
pub fn set_affinity(pid: u32, cpus: &[usize]) -> Result<()> {
    if cpus.is_empty() {
        bail!("empty CPU set");
    }
    let raw = i32::try_from(pid).context("pid out of range")?;
    let pid = rustix::process::Pid::from_raw(raw).context("invalid pid 0")?;
    let mut set = rustix::thread::CpuSet::new();
    for &c in cpus {
        if c >= rustix::thread::CpuSet::MAX_CPU {
            bail!("CPU {c} exceeds CpuSet capacity");
        }
        set.set(c);
    }
    rustix::thread::sched_setaffinity(Some(pid), &set)
        .with_context(|| format!("sched_setaffinity({raw})"))
}

/// [`set_affinity`] from a CPU list string such as `"0-15"` (as carried in
/// `Response::Admitted.cpus` and `Config::cpus`).
pub fn set_affinity_from_list(pid: u32, cpu_list: &str) -> Result<()> {
    set_affinity(pid, &parse_cpu_list(cpu_list)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_lists() {
        assert_eq!(parse_cpu_list("0-3").unwrap(), vec![0, 1, 2, 3]);
        assert_eq!(parse_cpu_list("0,2,4-5\n").unwrap(), vec![0, 2, 4, 5]);
        assert_eq!(parse_cpu_list(" 3 ").unwrap(), vec![3]);
        assert_eq!(parse_cpu_list("1,1,0-1").unwrap(), vec![0, 1]);
        for bad in ["", "a", "3-1", "0,,1", "0-", "-1", "99999"] {
            assert!(parse_cpu_list(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn format_lists() {
        assert_eq!(format_cpu_list(&[0, 1, 2, 5]), "0-2,5");
        assert_eq!(format_cpu_list(&[5, 0, 1, 1]), "0-1,5");
        assert_eq!(format_cpu_list(&[]), "");
        for s in ["0-15", "0,2,4-7", "3"] {
            assert_eq!(format_cpu_list(&parse_cpu_list(s).unwrap()), s);
        }
    }

    #[test]
    fn halves() {
        assert_eq!(first_half(&(0..32).collect::<Vec<_>>()), (0..16).collect::<Vec<_>>());
        assert_eq!(first_half(&[0]), vec![0]);
        assert_eq!(first_half(&[0, 1, 2]), vec![0, 1]);
        assert!(!default_cpu_list().is_empty());
    }

    #[test]
    fn set_own_affinity_to_all_online() {
        // Re-applying our own current affinity is harmless.
        let cur = rustix::thread::sched_getaffinity(None).unwrap();
        let cpus: Vec<usize> = (0..rustix::thread::CpuSet::MAX_CPU).filter(|&i| cur.is_set(i)).collect();
        set_affinity(std::process::id(), &cpus).unwrap();
        assert!(set_affinity(std::process::id(), &[]).is_err());
        set_affinity_from_list(std::process::id(), &format_cpu_list(&cpus)).unwrap();
        assert!(set_affinity_from_list(std::process::id(), "bogus").is_err());
    }
}
