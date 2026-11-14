//! The admission decision (DESIGN.md §5 "Admission").
//!
//! A pure function of config + slice stats + running job-lane count, so it
//! can be unit-tested against fake [`ration_cgroup::CgroupStats`]. A
//! `job`-lane request is admitted when all hold:
//! - running job-lane count < `max_jobs`;
//! - slice memory in use < `admit_mem_fraction` × `MemoryHigh`, where "in
//!   use" is `memory.current` minus reclaimable page cache
//!   ([`CgroupStats::memory_in_use`]): cache left by finished builds stays
//!   charged to the slice until reclaim near `memory.high`, and counting it
//!   would serialize the queue long after the memory was freed;
//! - slice `memory.pressure some avg10` < `admit_mem_psi`;
//! - slice `cpu.pressure some avg10` < `admit_cpu_psi`.
//!
//! Starvation guard: with zero job-lane jobs running, the head is admitted
//! regardless of memory/PSI. `fast` and `service` lanes are always admitted.
//! Re-check on job finish and on a 500 ms timer while the queue is non-empty.
//!
//! Missing data never blocks: if the slice stats can't be read (the slice
//! does not exist yet, a controller is off) or the slice has no
//! `MemoryHigh`, that check is skipped.

use ration_cgroup::CgroupStats;
use ration_proto::Lane;

use crate::config::Config;

/// The thresholds the decision uses (a subset of [`Config`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Thresholds {
    pub max_jobs: u32,
    pub admit_mem_fraction: f64,
    pub admit_mem_psi: f64,
    pub admit_cpu_psi: f64,
}

impl From<&Config> for Thresholds {
    fn from(c: &Config) -> Self {
        Thresholds {
            max_jobs: c.max_jobs,
            admit_mem_fraction: c.admit_mem_fraction,
            admit_mem_psi: c.admit_mem_psi,
            admit_cpu_psi: c.admit_cpu_psi,
        }
    }
}

/// Why a request has to wait.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum WaitReason {
    /// `running >= max_jobs`.
    Slots { running: u32, max: u32 },
    /// Slice memory in use above `admit_mem_fraction × MemoryHigh`.
    Memory { current: u64, limit: u64 },
    /// Slice memory PSI too high.
    MemoryPressure(f64),
    /// Slice CPU PSI too high.
    CpuPressure(f64),
    /// "Pause all" is in effect.
    Paused,
}

/// The outcome of [`decide`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Decision {
    /// Admit; `starvation_guard` is true when only the guard let it through.
    Admit { starvation_guard: bool },
    Wait(WaitReason),
}

impl Decision {
    pub fn is_admit(&self) -> bool {
        matches!(self, Decision::Admit { .. })
    }
}

/// Decide whether a request in `lane` may start now.
///
/// `running_jobs` counts admitted (running or paused) `job`-lane jobs;
/// `slice` is the shared slice's current stats, if readable; `paused_all`
/// holds the `job` lane while the whole slice is frozen.
pub fn decide(
    t: &Thresholds,
    lane: Lane,
    running_jobs: u32,
    slice: Option<&CgroupStats>,
    paused_all: bool,
) -> Decision {
    if !lane.is_queued() {
        return Decision::Admit { starvation_guard: false };
    }
    if paused_all {
        return Decision::Wait(WaitReason::Paused);
    }
    if running_jobs >= t.max_jobs.max(1) {
        // The guard never applies here: max_jobs >= 1 so running > 0.
        return Decision::Wait(WaitReason::Slots { running: running_jobs, max: t.max_jobs });
    }
    let pressure = slice.and_then(|s| resource_wait(t, s));
    match pressure {
        None => Decision::Admit { starvation_guard: false },
        Some(_) if running_jobs == 0 => Decision::Admit { starvation_guard: true },
        Some(reason) => Decision::Wait(reason),
    }
}

/// The first memory/PSI condition that fails, if any.
fn resource_wait(t: &Thresholds, s: &CgroupStats) -> Option<WaitReason> {
    if let Some(high) = s.memory_high {
        let limit = (high as f64 * t.admit_mem_fraction) as u64;
        let in_use = s.memory_in_use();
        if in_use >= limit {
            return Some(WaitReason::Memory { current: in_use, limit });
        }
    }
    if let Some(p) = s.memory_pressure_some_avg10 {
        if p >= t.admit_mem_psi {
            return Some(WaitReason::MemoryPressure(p));
        }
    }
    if let Some(p) = s.cpu_pressure_some_avg10 {
        if p >= t.admit_cpu_psi {
            return Some(WaitReason::CpuPressure(p));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const G: u64 = 1 << 30;

    fn t() -> Thresholds {
        Thresholds { max_jobs: 4, admit_mem_fraction: 0.8, admit_mem_psi: 10.0, admit_cpu_psi: 50.0 }
    }

    fn stats(mem: u64, high: Option<u64>, mem_psi: f64, cpu_psi: f64) -> CgroupStats {
        CgroupStats {
            memory_current: mem,
            memory_high: high,
            memory_max: Some(20 * G),
            memory_pressure_some_avg10: Some(mem_psi),
            cpu_pressure_some_avg10: Some(cpu_psi),
            ..Default::default()
        }
    }

    fn admit() -> Decision {
        Decision::Admit { starvation_guard: false }
    }

    #[test]
    fn healthy_slice_admits_until_slots_full() {
        let s = stats(2 * G, Some(16 * G), 0.0, 5.0);
        for running in 0..4 {
            assert_eq!(decide(&t(), Lane::Job, running, Some(&s), false), admit(), "{running}");
        }
        assert_eq!(
            decide(&t(), Lane::Job, 4, Some(&s), false),
            Decision::Wait(WaitReason::Slots { running: 4, max: 4 })
        );
        assert!(!decide(&t(), Lane::Job, 9, Some(&s), false).is_admit());
    }

    #[test]
    fn memory_threshold() {
        // 0.8 × 16G = 12.8G.
        let below = stats(12 * G, Some(16 * G), 0.0, 0.0);
        let at = stats(16 * G * 8 / 10, Some(16 * G), 0.0, 0.0);
        let above = stats(14 * G, Some(16 * G), 0.0, 0.0);
        assert_eq!(decide(&t(), Lane::Job, 1, Some(&below), false), admit());
        assert!(matches!(decide(&t(), Lane::Job, 1, Some(&at), false), Decision::Wait(WaitReason::Memory { .. })));
        assert!(matches!(
            decide(&t(), Lane::Job, 1, Some(&above), false),
            Decision::Wait(WaitReason::Memory { .. })
        ));
        // Reclaimable page cache doesn't count: 15G charged, 12G of it
        // file cache (1G of which is tmpfs) → 4G in use.
        let cached = CgroupStats {
            memory_file: Some(12 * G),
            memory_shmem: Some(G),
            ..stats(15 * G, Some(16 * G), 0.0, 0.0)
        };
        assert_eq!(decide(&t(), Lane::Job, 1, Some(&cached), false), admit());
        let anon_heavy = CgroupStats { memory_file: Some(G), ..stats(15 * G, Some(16 * G), 0.0, 0.0) };
        assert!(matches!(
            decide(&t(), Lane::Job, 1, Some(&anon_heavy), false),
            Decision::Wait(WaitReason::Memory { current, .. }) if current == 14 * G
        ));
        // No MemoryHigh → memory check skipped.
        let unlimited = stats(100 * G, None, 0.0, 0.0);
        assert_eq!(decide(&t(), Lane::Job, 1, Some(&unlimited), false), admit());
    }

    #[test]
    fn pressure_thresholds() {
        let mem_psi = stats(G, Some(16 * G), 10.0, 0.0);
        assert_eq!(
            decide(&t(), Lane::Job, 2, Some(&mem_psi), false),
            Decision::Wait(WaitReason::MemoryPressure(10.0))
        );
        let cpu_psi = stats(G, Some(16 * G), 9.99, 75.0);
        assert_eq!(
            decide(&t(), Lane::Job, 2, Some(&cpu_psi), false),
            Decision::Wait(WaitReason::CpuPressure(75.0))
        );
        let ok = stats(G, Some(16 * G), 9.99, 49.9);
        assert_eq!(decide(&t(), Lane::Job, 2, Some(&ok), false), admit());
    }

    #[test]
    fn starvation_guard_ignores_pressure_when_nothing_runs() {
        let awful = stats(19 * G, Some(16 * G), 90.0, 99.0);
        assert_eq!(
            decide(&t(), Lane::Job, 0, Some(&awful), false),
            Decision::Admit { starvation_guard: true }
        );
        assert!(!decide(&t(), Lane::Job, 1, Some(&awful), false).is_admit());
    }

    #[test]
    fn missing_stats_never_block() {
        assert_eq!(decide(&t(), Lane::Job, 3, None, false), admit());
        let empty = CgroupStats::default();
        assert_eq!(decide(&t(), Lane::Job, 3, Some(&empty), false), admit());
    }

    #[test]
    fn fast_and_service_always_admitted() {
        let awful = stats(19 * G, Some(16 * G), 90.0, 99.0);
        for lane in [Lane::Fast, Lane::Service] {
            assert_eq!(decide(&t(), lane, 100, Some(&awful), true), admit());
        }
    }

    #[test]
    fn pause_all_holds_job_lane() {
        assert_eq!(decide(&t(), Lane::Job, 0, None, true), Decision::Wait(WaitReason::Paused));
    }

    #[test]
    fn thresholds_from_config() {
        let c = Config::default();
        let th = Thresholds::from(&c);
        assert_eq!(th.max_jobs, 4);
        assert_eq!(th.admit_mem_fraction, 0.8);
    }
}
