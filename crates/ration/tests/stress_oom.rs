mod common;

// Stress tests: forced OOM. Memory demand that cannot be satisfied even
// with ration's default swap allowance (1 GiB RAM + 2 GiB swap here), so
// the kernel has to OOM-kill something inside the shared slice.
//
// What every test checks, besides its own pattern:
// - swap never goes past `MemorySwapMax` (`memory.swap.peak`), and the
//   slice's resident memory (`memory.current` minus swap cache and the
//   zswap pool) never goes past `MemoryMax`. The strict check on the raw
//   `memory.peak` lives in its own test,
//   `slice_ram_never_exceeds_memory_max_with_swap_allowance`: with zswap on,
//   swap-cache pages that zswap writeback brings in are force-charged and
//   push `memory.current` far past `MemoryMax` (seen: 2.5 GiB for a 1 GiB
//   cap). That is reported as a bug; the other tests would otherwise all fail
//   on it and hide their own checks.
// - the job(s) that were killed are told "OOM-killed" by the post-tool-use
//   hook, and jobs that finished normally are not;
// - nothing runs into Claude's timeout;
// - the queue never wedges: a small final job always runs afterwards;
// - no `job-*.scope` and no test process is left behind.
//
// Every hog sleeps 3 s before it allocates, so it is visible in the TUI
// before it dies. Run with:
//
// ```sh
// cargo test -p ration --test stress_oom -- --ignored --test-threads=1
// ```

use common::*;

use std::fs;
use std::thread;
use std::time::{Duration, Instant};

const MIB: u64 = 1 << 20;
/// Overshoot of `memory.peak` past `memory.max` that the kernel itself
/// allows (forced charges for exiting OOM victims).
const PEAK_SLACK: u64 = MIB;
/// Claude's Bash timeout for these tests: generous, but far below the
/// 2-minute default so a hang shows up as a failure, not a stuck run.
const TIMEOUT: Duration = Duration::from_secs(90);

/// Admission that never waits on memory or pressure, so jobs whose combined
/// demand is too large really do run at the same time.
fn open_admission(max_jobs: u32) -> String {
    format!("max_jobs = {max_jobs}\nadmit_mem_fraction = 1.0\nadmit_mem_psi = 100.0\nadmit_cpu_psi = 100.0\n")
}

/// Sleep `delay` s (visible in the TUI), then allocate `mb` MiB in one go and
/// hold it for `secs` s. `tag` makes the process findable in /proc.
fn hog(tag: &str, mb: u64, delay: u64, secs: u64) -> String {
    format!(
        "python3 -c \"import time, sys; T='{tag}'; print('start', flush=True); time.sleep({delay}); \
         b = bytearray(b'x') * ({mb} << 20); print('held {mb}', flush=True); time.sleep({secs})\""
    )
}

/// Sleep `delay` s, then leak `step` MiB every `interval` s up to `max` MiB,
/// printing `reached N` after each step; then hold for `secs` s.
fn leak(tag: &str, step: u64, interval: f64, max: u64, delay: u64, secs: u64) -> String {
    format!(
        "python3 -c \"import time; T='{tag}'; time.sleep({delay}); c = []; n = 0\n\
         while n < {max}:\n    c.append(bytearray(b'x') * ({step} << 20)); n += {step}; \
         print('reached', n, flush=True); time.sleep({interval})\n\
         print('held {max}', flush=True); time.sleep({secs})\""
    )
}

/// Hold `mb` MiB for `secs` s, rewriting one byte per page every 0.2 s so
/// the pages stay hot (the kernel prefers to swap out a hog's cold pages).
fn hold_hot(tag: &str, mb: u64, secs: u64) -> String {
    format!(
        "python3 -c \"import time; T='{tag}'; b = bytearray(b'x') * ({mb} << 20); \
         print('held {mb}', flush=True); e = time.time() + {secs}\n\
         while time.time() < e:\n    b[::4096] = b'y' * len(range(0, len(b), 4096)); time.sleep(0.2)\n\
         print('done', flush=True)\""
    )
}

fn oom_told(c: &Call) -> bool {
    c.context.as_deref().is_some_and(|s| s.contains("OOM-killed"))
}

/// The highest `reached N` a leak printed.
fn reached(c: &Call) -> u64 {
    c.stdout
        .lines()
        .filter_map(|l| l.strip_prefix("reached ")?.trim().parse().ok())
        .max()
        .unwrap_or(0)
}

fn parse_size(s: &str) -> u64 {
    let s = s.trim();
    let (num, mul) = match s.chars().last() {
        Some('K') => (&s[..s.len() - 1], 1u64 << 10),
        Some('M') => (&s[..s.len() - 1], 1 << 20),
        Some('G') => (&s[..s.len() - 1], 1 << 30),
        _ => (s, 1),
    };
    num.parse::<u64>().expect("size") * mul
}

/// Slice `memory.peak` and `memory.swap.peak` (bytes).
fn slice_peaks(rig: &Rig) -> (u64, u64) {
    (
        read_u64(&rig.cgroup.join("memory.peak")).unwrap_or(0),
        read_u64(&rig.cgroup.join("memory.swap.peak")).unwrap_or(0),
    )
}

/// A fast (50 ms) sampler of the slice's memory, so a peak between the
/// harness's 200 ms samples is not missed, with a breakdown at the peak.
pub struct MemSampler {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    handle: Option<thread::JoinHandle<MemPeak>>,
}

#[derive(Debug, Default, Clone)]
pub struct MemPeak {
    /// Highest `memory.current`.
    pub current: u64,
    /// Highest `memory.current - swapcached - zswap`: memory the jobs hold
    /// themselves (not swap cache or the compressed swap pool).
    pub resident: u64,
    /// Highest `swapcached` (from `memory.stat`).
    pub swapcached: u64,
    /// Highest `memory.zswap.current`.
    pub zswap: u64,
    /// Highest `memory.swap.current`.
    pub swap: u64,
    /// `memory.stat` lines of interest at the `memory.current` peak.
    pub stat_at_peak: String,
}

fn stat_value(stat: &str, key: &str) -> u64 {
    stat.lines()
        .find_map(|l| l.strip_prefix(key)?.strip_prefix(' ')?.trim().parse().ok())
        .unwrap_or(0)
}

impl MemSampler {
    pub fn start(rig: &Rig) -> MemSampler {
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let st = stop.clone();
        let cg = rig.cgroup.clone();
        let handle = thread::spawn(move || {
            let mut p = MemPeak::default();
            while !st.load(std::sync::atomic::Ordering::SeqCst) {
                let cur = read_u64(&cg.join("memory.current")).unwrap_or(0);
                let sw = read_u64(&cg.join("memory.swap.current")).unwrap_or(0);
                let stat = fs::read_to_string(cg.join("memory.stat")).unwrap_or_default();
                let cached = stat_value(&stat, "swapcached");
                let z = stat_value(&stat, "zswap");
                if cur > p.current {
                    p.current = cur;
                    p.stat_at_peak = ["anon", "file", "kernel", "swapcached", "zswap", "zswapped"]
                        .iter()
                        .map(|k| format!("{k}={}M", stat_value(&stat, k) / MIB))
                        .collect::<Vec<_>>()
                        .join(" ");
                }
                p.resident = p.resident.max(cur.saturating_sub(cached + z));
                p.swapcached = p.swapcached.max(cached);
                p.zswap = p.zswap.max(z);
                p.swap = p.swap.max(sw);
                thread::sleep(Duration::from_millis(50));
            }
            p
        });
        MemSampler { stop, handle: Some(handle) }
    }

    pub fn finish(mut self) -> MemPeak {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        self.handle.take().map(|h| h.join().unwrap()).unwrap_or_default()
    }
}

impl Drop for MemSampler {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Swap never went past `MemorySwapMax` and the jobs' own resident memory
/// never past `MemoryMax`. Logs the raw `memory.peak` (see the file header
/// for why it is not asserted here). Returns (memory.peak, memory.swap.peak).
fn assert_within_caps(rig: &Rig, limits: &Limits, sampled: MemPeak) -> (u64, u64) {
    let (mem, swap) = slice_peaks(rig);
    let max = parse_size(limits.memory_max);
    let swap_max = parse_size(limits.swap_max);
    eprintln!(
        "[{}] slice memory.peak {} MiB (MemoryMax {} MiB), memory.swap.peak {} MiB; sampled {sampled:?}; \
         slice memory.events: {}",
        rig.test,
        mem / MIB,
        max / MIB,
        swap / MIB,
        fs::read_to_string(rig.cgroup.join("memory.events")).unwrap_or_default().replace('\n', " ")
    );
    if mem > max + PEAK_SLACK {
        eprintln!(
            "[{}] NOTE: memory.peak went {} MiB past MemoryMax (swap cache / zswap forced charges)",
            rig.test,
            (mem - max) / MIB
        );
    }
    assert!(mem > 0, "could not read {}/memory.peak", rig.cgroup.display());
    assert!(swap <= swap_max + PEAK_SLACK, "slice memory.swap.peak {swap} exceeded MemorySwapMax {swap_max}");
    assert!(sampled.swap <= swap_max, "sampled memory.swap.current exceeded MemorySwapMax: {sampled:?}");
    assert!(
        sampled.resident <= max + PEAK_SLACK,
        "the slice's resident memory (memory.current - swapcached - zswap) exceeded MemoryMax {max}: {sampled:?}"
    );
    (mem, swap)
}

/// Prints how long a test ran once its rig was up (excludes waiting for
/// the machine-wide rig lock).
struct Timer(String, Instant);

impl Timer {
    fn new(rig: &Rig) -> Timer {
        Timer(rig.test.clone(), Instant::now())
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        eprintln!("[{}] TIMING: {:.1} s with the rig up", self.0, self.1.elapsed().as_secs_f64());
    }
}

fn job_scopes(rig: &Rig) -> Vec<String> {
    fs::read_dir(&rig.cgroup)
        .map(|d| {
            d.flatten()
                .filter_map(|e| e.file_name().into_string().ok())
                .filter(|n| n.starts_with("job-"))
                .collect()
        })
        .unwrap_or_default()
}

/// No job scopes and no tagged processes left; the daemon has nothing
/// running or queued.
fn assert_clean(rig: &Rig, tag: &str) {
    let ok = wait_until(Duration::from_secs(15), || {
        job_scopes(rig).is_empty()
            && pids_matching(tag).is_empty()
            && rig.snapshot()["status"]["running_jobs"] == 0
            && rig.snapshot()["status"]["queued_jobs"] == 0
    });
    assert!(
        ok,
        "leftovers after the test: scopes {:?}, processes {:?}, status {}",
        job_scopes(rig),
        pids_matching(tag),
        rig.snapshot()["status"]
    );
}

/// The queue is not wedged: a small job still gets in and runs promptly.
fn assert_final_job_runs(rig: &Rig) {
    let a = rig.agent("final");
    let c = a.bash("sleep 3; echo final-ok", TIMEOUT);
    a.end();
    assert_eq!(c.exit, 0, "the final job failed: {c:?}");
    assert_eq!(c.stdout.trim(), "final-ok", "{c:?}");
    assert!(c.elapsed < Duration::from_secs(25), "the final job took {:?} (queue wedged?): {c:?}", c.elapsed);
    assert!(c.context.is_none(), "a job that hit no limit must get no ration message: {c:?}");
}

/// Common checks for a call that should have been OOM-killed.
fn assert_oom_killed(c: &Call, what: &str) {
    assert!(c.rewritten, "{what}: not rewritten: {c:?}");
    assert!(!c.timed_out, "{what}: must die by itself, not by Claude's timeout: {c:?}");
    assert_ne!(c.exit, 0, "{what}: should have failed: {c:?}");
    assert!(oom_told(c), "{what}: Claude must be told it was OOM-killed, context {:?}\nfull call: {c:?}", c.context);
}

/// Neighbours of an OOM: every one finishes or dies on its own (no
/// timeout), each is told the truth (OOM message iff it was killed), and at
/// least `min_ok` finish. Why not all: when the kernel kills a hog, the hog's
/// gigabytes (mostly swap) take a moment to be freed; the OOM reaper marks
/// the hog as done meanwhile, so a neighbour that allocates in that window
/// can trigger a second OOM and be picked itself (seen: a 150 MiB neighbour
/// killed 0.3 s before the 4 GiB hog's scope was gone, both with oom_kill 1).
fn assert_neighbours(calls: &[&Call], min_ok: usize, what: &str) {
    for c in calls {
        assert!(!c.timed_out, "{what}: timed out: {c:?}");
        if c.exit == 0 {
            assert!(!oom_told(c), "{what}: finished fine but Claude was told it was OOM-killed: {c:?}");
        } else {
            eprintln!("NOTE {what}: collateral OOM kill of a neighbour (exit {}): {:?}", c.exit, c.context);
            assert!(oom_told(c), "{what}: a neighbour died (exit {}) but Claude was not told it was OOM-killed: {c:?}", c.exit);
        }
    }
    let ok = calls.iter().filter(|c| c.exit == 0).count();
    assert!(ok >= min_ok, "{what}: only {ok} of {} neighbour jobs survived (want >= {min_ok}): {calls:?}", calls.len());
}

/// Common checks for a call that should have finished normally.
fn assert_survived(c: &Call, what: &str) {
    assert!(!c.timed_out, "{what}: timed out: {c:?}");
    assert_eq!(c.exit, 0, "{what}: should have survived: {c:?}");
    assert!(!oom_told(c), "{what}: finished fine but Claude was told it was OOM-killed: {c:?}");
}

fn history_oom_kills(rig: &Rig) -> usize {
    rig.history()
        .iter()
        .filter(|j| j["limits"]["oom_kill"].as_u64().unwrap_or(0) > 0)
        .count()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// One job asks for 4 GiB, more than RAM + swap (3 GiB), while two agents run
/// small, hot jobs next to it. The kernel kills the biggest task (the hog,
/// by far), so the neighbours finish. Swap is used before the kill.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn huge_job_beyond_ram_and_swap_is_killed_neighbours_survive() {
    let name = "huge_job_beyond_ram_and_swap_is_killed_neighbours_survive";
    let tag = "stressoom-huge";
    let rig = Rig::new(name, &open_admission(4), &ONE_GIB_2G_SWAP);
    let _timer = Timer::new(&rig);
    let ms = MemSampler::start(&rig);
    let (hogc, neighbours) = thread::scope(|s| {
        let rig = &rig;
        let ns: Vec<_> = ["builder", "tester"]
            .into_iter()
            .map(|n| {
                s.spawn(move || {
                    let a = rig.agent(n);
                    let v = vec![
                        a.bash(&hold_hot(&format!("{tag}-{n}"), 150, 8), TIMEOUT),
                        a.bash(&hold_hot(&format!("{tag}-{n}"), 150, 4), TIMEOUT),
                    ];
                    a.end();
                    v
                })
            })
            .collect();
        thread::sleep(Duration::from_millis(500));
        let h = s.spawn(move || {
            let a = rig.agent("hog");
            let c = a.bash(&hog(&format!("{tag}-hog"), 4096, 3, 5), TIMEOUT);
            a.end();
            c
        });
        (h.join().unwrap(), ns.into_iter().flat_map(|h| h.join().unwrap()).collect::<Vec<_>>())
    });
    eprintln!("hog: {hogc:?}");
    assert_oom_killed(&hogc, "the 4 GiB hog");
    assert!(!hogc.stdout.contains("held"), "the hog got 4 GiB in a 3 GiB slice: {hogc:?}");
    assert!(hogc.elapsed >= Duration::from_secs(3), "the hog should live at least its 3 s warm-up");
    assert!(hogc.elapsed < Duration::from_secs(60), "the hog took {:?} to die", hogc.elapsed);
    assert_neighbours(&neighbours.iter().collect::<Vec<_>>(), 3, "150 MiB neighbours");
    let (_, swap) = assert_within_caps(&rig, &ONE_GIB_2G_SWAP, ms.finish());
    assert!(swap > 512 * MIB, "with a 2 GiB swap allowance the hog should have pushed pages to swap first: {swap}");
    assert!(history_oom_kills(&rig) >= 1, "history should record the OOM kill");
    assert_final_job_runs(&rig);
    assert_clean(&rig, tag);
}

/// Five jobs of 800 MiB start together (4 GiB demand, 3 GiB available).
/// At least one must die, three fit and should survive, and every job is
/// told honestly whether it was OOM-killed.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn combined_demand_beyond_ram_and_swap_kills_some_not_all() {
    let name = "combined_demand_beyond_ram_and_swap_kills_some_not_all";
    let tag = "stressoom-combined";
    let rig = Rig::new(name, &open_admission(6), &ONE_GIB_2G_SWAP);
    let _timer = Timer::new(&rig);
    let ms = MemSampler::start(&rig);
    let agents = ["alpha", "bravo", "charlie", "delta", "echo"];
    let calls: Vec<(String, Call)> = thread::scope(|s| {
        let rig = &rig;
        let hs: Vec<_> = agents
            .into_iter()
            .map(|n| {
                s.spawn(move || {
                    let a = rig.agent(n);
                    // Ramp up over ~2 s so all five are in before memory is tight.
                    let c = a.bash(&leak(&format!("{tag}-{n}"), 200, 0.4, 800, 3, 6), TIMEOUT);
                    a.end();
                    (n.to_string(), c)
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let obs = rig.observed();
    for (n, c) in &calls {
        eprintln!("{n}: exit {} reached {} told_oom {} elapsed {:?}", c.exit, reached(c), oom_told(c), c.elapsed);
    }
    assert!(obs.peak_running_jobs >= 4, "jobs should have run side by side: {obs:?}");
    let killed: Vec<_> = calls.iter().filter(|(_, c)| c.exit != 0).collect();
    let fine: Vec<_> = calls.iter().filter(|(_, c)| c.exit == 0).collect();
    assert!(!killed.is_empty(), "4 GiB of demand in 3 GiB: someone must be killed: {calls:?}");
    assert!(
        fine.len() >= 2,
        "three 800 MiB jobs fit in 1 GiB + 2 GiB swap; the kernel kills one task per OOM, so at least \
         two should survive (got {}): {calls:?}",
        fine.len()
    );
    for (n, c) in &killed {
        assert_oom_killed(c, n);
    }
    for (n, c) in &fine {
        assert_survived(c, n);
        assert!(c.stdout.contains("held 800"), "{n}: {c:?}");
    }
    assert_eq!(history_oom_kills(&rig), killed.len(), "history should record exactly the killed jobs");
    assert_within_caps(&rig, &ONE_GIB_2G_SWAP, ms.finish());
    assert_final_job_runs(&rig);
    assert_clean(&rig, tag);
}

/// A sudden 4 GiB spike and a slow leak (256 MiB every 0.4 s) both end in an
/// OOM kill. The leak lives longer, and gets well past RAM (into swap) before
/// it dies, but never past RAM + swap. A quiet neighbour watches both.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn sudden_spike_and_slow_leak_are_both_killed() {
    let name = "sudden_spike_and_slow_leak_are_both_killed";
    let tag = "stressoom-spikeleak";
    let rig = Rig::new(name, &open_admission(3), &ONE_GIB_2G_SWAP);
    let _timer = Timer::new(&rig);
    let ms = MemSampler::start(&rig);
    let (spike, slow, watcher) = thread::scope(|s| {
        let rig = &rig;
        let w = s.spawn(move || {
            let a = rig.agent("watcher");
            let v: Vec<Call> = (0..4).map(|_| a.bash(&hold_hot(&format!("{tag}-w"), 100, 4), TIMEOUT)).collect();
            a.end();
            v
        });
        let a = rig.agent("spike");
        let spike = a.bash(&hog(&format!("{tag}-spike"), 4096, 3, 5), TIMEOUT);
        a.end();
        let b = rig.agent("leak");
        let slow = b.bash(&leak(&format!("{tag}-leak"), 256, 0.4, 4096, 3, 5), TIMEOUT);
        b.end();
        (spike, slow, w.join().unwrap())
    });
    eprintln!("spike: {spike:?}\nleak: reached {} MiB in {:?}", reached(&slow), slow.elapsed);
    assert_oom_killed(&spike, "the spike");
    assert!(!spike.stdout.contains("held"), "the spike got 4 GiB in a 3 GiB slice: {spike:?}");
    assert!(!slow.stdout.contains("held"), "the leak got 4 GiB in a 3 GiB slice: {slow:?}");
    assert_oom_killed(&slow, "the slow leak");
    let got = reached(&slow);
    assert!(got > 1024, "with 2 GiB of swap the leak should get past 1 GiB of RAM before dying (reached {got} MiB)");
    assert!(got <= 3072, "the leak reached {got} MiB, more than RAM + swap");
    assert!(slow.elapsed > spike.elapsed, "a slow leak should take longer to die than a spike: {:?} vs {:?}", slow.elapsed, spike.elapsed);
    assert_neighbours(&watcher.iter().collect::<Vec<_>>(), 3, "the 100 MiB watcher");
    assert!(history_oom_kills(&rig) >= 2, "history should record both kills");
    assert_within_caps(&rig, &ONE_GIB_2G_SWAP, ms.finish());
    assert_final_job_runs(&rig);
    assert_clean(&rig, tag);
}

/// One job forks eight children that each allocate 512 MiB (4 GiB in all).
/// The kernel kills a child; systemd's OOMPolicy=stop then stops the whole
/// job scope, so no child is left running. A neighbour in its own job keeps
/// going.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn forking_job_children_are_all_stopped_on_oom() {
    let name = "forking_job_children_are_all_stopped_on_oom";
    let tag = "stressoom-fork";
    let rig = Rig::new(name, &open_admission(3), &ONE_GIB_2G_SWAP);
    let _timer = Timer::new(&rig);
    let ms = MemSampler::start(&rig);
    let forker = format!(
        "python3 -c \"import os, sys, time; T='{tag}-parent'\n\
         kids = []\n\
         for i in range(8):\n    pid = os.fork()\n    if pid == 0:\n        \
         time.sleep(3); b = bytearray(b'x') * (512 << 20); print('child held', i, flush=True); time.sleep(8); os._exit(0)\n    \
         kids.append(pid)\n\
         bad = 0\n\
         for p in kids:\n    _, st = os.waitpid(p, 0); bad += st != 0\n\
         print('children failed:', bad, flush=True); sys.exit(1 if bad else 0)\""
    );
    let (fork, neighbour) = thread::scope(|s| {
        let rig = &rig;
        let n = s.spawn(move || {
            let a = rig.agent("neighbour");
            let c = a.bash(&hold_hot(&format!("{tag}-neighbour"), 200, 10), TIMEOUT);
            a.end();
            c
        });
        thread::sleep(Duration::from_millis(500));
        let a = rig.agent("forker");
        let started = Instant::now();
        let f = a.bash(&forker, TIMEOUT);
        eprintln!("forker finished after {:?}", started.elapsed());
        a.end();
        (f, n.join().unwrap())
    });
    eprintln!("forker: {fork:?}");
    assert!(!fork.timed_out, "{fork:?}");
    assert_ne!(fork.exit, 0, "the forking job must fail: {fork:?}");
    assert!(oom_told(&fork), "Claude must be told the forking job was OOM-killed: {fork:?}");
    assert!(
        !fork.stdout.contains("children failed: 0"),
        "every child survived 4 GiB of demand in 3 GiB? {fork:?}"
    );
    assert_survived(&neighbour, "the 200 MiB neighbour");
    assert!(
        wait_until(Duration::from_secs(10), || pids_matching(&format!("{tag}-parent")).is_empty()),
        "children of the OOM-killed job are still running: {:?}",
        pids_matching(&format!("{tag}-parent"))
    );
    assert_within_caps(&rig, &ONE_GIB_2G_SWAP, ms.finish());
    assert_final_job_runs(&rig);
    assert_clean(&rig, tag);
}

/// An OOM storm: two agents each run two 4 GiB hogs back to back while a
/// steady agent runs small jobs. Every hog is killed and reported, the
/// daemon keeps going, slots are freed, and the steady jobs all finish.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn oom_storm_back_to_back_daemon_keeps_going() {
    let name = "oom_storm_back_to_back_daemon_keeps_going";
    let tag = "stressoom-storm";
    let rig = Rig::new(name, &open_admission(3), &ONE_GIB_2G_SWAP);
    let _timer = Timer::new(&rig);
    let ms = MemSampler::start(&rig);
    let (storms, steady) = thread::scope(|s| {
        let rig = &rig;
        let st = s.spawn(move || {
            let a = rig.agent("steady");
            let v: Vec<Call> = (0..4).map(|_| a.bash(&hold_hot(&format!("{tag}-steady"), 100, 3), TIMEOUT)).collect();
            a.end();
            v
        });
        let hs: Vec<_> = ["storm1", "storm2"]
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
                s.spawn(move || {
                    thread::sleep(Duration::from_millis(1500 * i as u64));
                    let a = rig.agent(n);
                    let v: Vec<Call> = (0..2).map(|_| a.bash(&hog(&format!("{tag}-hog"), 4096, 3, 3), TIMEOUT)).collect();
                    a.end();
                    v
                })
            })
            .collect();
        (hs.into_iter().flat_map(|h| h.join().unwrap()).collect::<Vec<_>>(), st.join().unwrap())
    });
    for c in &storms {
        eprintln!("storm hog: exit {} told_oom {} elapsed {:?}", c.exit, oom_told(c), c.elapsed);
    }
    for (i, c) in storms.iter().enumerate() {
        assert_oom_killed(c, &format!("storm hog #{i}"));
    }
    assert_neighbours(&steady.iter().collect::<Vec<_>>(), 3, "steady 100 MiB jobs");
    assert_eq!(storms.len(), 4);
    assert!(history_oom_kills(&rig) >= 4, "history should record all four kills: {}", history_oom_kills(&rig));
    let st = rig.status();
    assert!(st["daemon"]["snapshot"].is_object(), "the daemon must still be up after the storm: {st}");
    assert_within_caps(&rig, &ONE_GIB_2G_SWAP, ms.finish());
    assert_final_job_runs(&rig);
    assert_clean(&rig, tag);
}

/// OOM kills while the queue is long: five agents, two slots, default
/// memory/pressure admission. Two of the queued jobs are hogs. The hogs die
/// and are reported, every other job (queued or not) finishes, the slot cap
/// holds, and queued jobs say when they were admitted.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn oom_during_heavy_queueing_does_not_wedge_the_queue() {
    let name = "oom_during_heavy_queueing_does_not_wedge_the_queue";
    let tag = "stressoom-queue";
    let rig = Rig::new(name, "max_jobs = 2\n", &ONE_GIB_2G_SWAP);
    let _timer = Timer::new(&rig);
    let ms = MemSampler::start(&rig);
    let calls: Vec<(String, Call)> = thread::scope(|s| {
        let rig = &rig;
        let hs: Vec<_> = ["hogger1", "worker1", "hogger2", "worker2", "worker3"]
            .into_iter()
            .enumerate()
            .map(|(i, n)| {
                s.spawn(move || {
                    thread::sleep(Duration::from_millis(200 * i as u64));
                    let a = rig.agent(n);
                    let small = hold_hot(&format!("{tag}-small"), 150, 3);
                    let cmds: Vec<String> = if n.starts_with("hogger") {
                        vec![small.clone(), hog(&format!("{tag}-hog"), 4096, 3, 3)]
                    } else {
                        vec![small.clone(), small]
                    };
                    let v: Vec<(String, Call)> = cmds.iter().map(|c| (n.to_string(), a.bash(c, TIMEOUT))).collect();
                    a.end();
                    v
                })
            })
            .collect();
        hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let obs = rig.observed();
    for (n, c) in &calls {
        eprintln!("{n}: exit {} queued {} told_oom {} elapsed {:?}", c.exit, c.queued(), oom_told(c), c.elapsed);
    }
    let (hogs, others): (Vec<_>, Vec<_>) = calls.iter().partition(|(_, c)| c.original.contains("-hog'"));
    assert_eq!(hogs.len(), 2);
    for (n, c) in &hogs {
        assert_oom_killed(c, &format!("{n}'s hog"));
    }
    assert_neighbours(&others.iter().map(|(_, c)| c).collect::<Vec<_>>(), 6, "150 MiB queued jobs");
    for (_, c) in calls.iter().filter(|(_, c)| c.queued()) {
        assert!(c.stderr.contains("ration: admitted after"), "a queued job says when it starts: {c:?}");
    }
    assert!(calls.iter().filter(|(_, c)| c.queued()).count() >= 3, "five agents on two slots should queue a lot");
    assert!(obs.peak_running_jobs <= 2, "max_jobs = 2 was exceeded: {obs:?}");
    assert!(obs.peak_queued >= 2, "the sampler should have seen a real queue: {obs:?}");
    let died = calls.iter().filter(|(_, c)| c.exit != 0).count();
    assert_eq!(history_oom_kills(&rig), died, "history should record exactly the jobs that died (the hogs plus any collateral)");
    assert_within_caps(&rig, &ONE_GIB_2G_SWAP, ms.finish());
    assert_final_job_runs(&rig);
    assert_clean(&rig, tag);
}

/// The same slow leak with no swap (ONE_GIB) and with the default 2 GiB swap
/// allowance: without swap it dies at about 1 GiB and sooner; with swap it
/// gets past 1 GiB first. Both are reported as OOM kills.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn no_swap_kills_the_same_leak_sooner() {
    let name = "no_swap_kills_the_same_leak_sooner";
    let tag = "stressoom-cmp";
    let run = |limits: &Limits, label: &str| -> (Call, (u64, u64)) {
        let rig = Rig::new(name, &open_admission(2), limits);
        let _timer = Timer::new(&rig);
        let ms = MemSampler::start(&rig);
        let c = thread::scope(|s| {
            let rig = &rig;
            let n = s.spawn(move || {
                let a = rig.agent(&format!("{label}-bystander"));
                let c = a.bash(&hold_hot(&format!("{tag}-bystander"), 100, 6), TIMEOUT);
                a.end();
                c
            });
            let a = rig.agent(&format!("{label}-leak"));
            let c = a.bash(&leak(&format!("{tag}-leak"), 128, 0.25, 4096, 3, 5), TIMEOUT);
            a.end();
            assert_survived(&n.join().unwrap(), &format!("{label}: the bystander"));
            c
        });
        let peaks = assert_within_caps(&rig, limits, ms.finish());
        assert_oom_killed(&c, &format!("{label}: the leak"));
        assert_final_job_runs(&rig);
        assert_clean(&rig, tag);
        (c, peaks)
    };
    let (noswap, (_, noswap_swap)) = run(&ONE_GIB, "noswap");
    let (swap, (_, swap_swap)) = run(&ONE_GIB_2G_SWAP, "swap");
    let (r0, r1) = (reached(&noswap), reached(&swap));
    eprintln!(
        "no swap: reached {r0} MiB in {:?} (swap peak {noswap_swap}); with swap: reached {r1} MiB in {:?} (swap peak {} MiB)",
        noswap.elapsed,
        swap.elapsed,
        swap_swap / MIB
    );
    assert_eq!(noswap_swap, 0, "no swap allowed, none used");
    assert!(r0 <= 1024, "without swap the leak can't hold more than 1 GiB (reached {r0} MiB)");
    assert!(r1 > 1024 + 256, "with 2 GiB of swap the leak should get well past 1 GiB (reached {r1} MiB)");
    assert!(r1 <= 3072, "reached {r1} MiB > RAM + swap");
    assert!(
        noswap.elapsed < swap.elapsed,
        "no swap should kill sooner: {:?} vs {:?}",
        noswap.elapsed,
        swap.elapsed
    );
}


/// The strict version of the memory cap check: with the default swap
/// allowance, the slice's `memory.peak` must stay at `MemoryMax` while five
/// 800 MiB jobs push it into swap and past RAM + swap (the pattern that
/// reproduced the overshoot in every measured run: +1.1 to +1.5 GiB). With
/// zswap enabled and allowed in the slice, zswap writeback brings pages back
/// into the swap cache with forced charges, so the slice held far more RAM
/// than `MemoryMax` (seen: 2.5 GiB for a 1 GiB cap). ration's slice now sets
/// `MemoryZSwapMax=0` (as does the harness's rig slice), which keeps it at
/// 1 GiB.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn slice_ram_never_exceeds_memory_max_with_swap_allowance() {
    let name = "slice_ram_never_exceeds_memory_max_with_swap_allowance";
    let tag = "stressoom-strict";
    let rig = Rig::new(name, &open_admission(6), &ONE_GIB_2G_SWAP);
    let _timer = Timer::new(&rig);
    let ms = MemSampler::start(&rig);
    let calls: Vec<Call> = thread::scope(|s| {
        let rig = &rig;
        let hs: Vec<_> = ["pusher1", "pusher2", "pusher3", "pusher4", "pusher5"]
            .into_iter()
            .map(|n| {
                s.spawn(move || {
                    let a = rig.agent(n);
                    let c = a.bash(&leak(&format!("{tag}-{n}"), 200, 0.4, 800, 3, 6), TIMEOUT);
                    a.end();
                    c
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let sampled = ms.finish();
    let zswap_on = fs::read_to_string("/sys/module/zswap/parameters/enabled").is_ok_and(|v| v.trim() == "Y");
    let (mem, swap) = slice_peaks(&rig);
    let max = parse_size(ONE_GIB_2G_SWAP.memory_max);
    eprintln!("memory.peak {mem}, memory.swap.peak {swap}, zswap enabled: {zswap_on}, sampled {sampled:?}");
    for c in &calls {
        assert!(!c.timed_out, "{c:?}");
        assert_eq!(c.exit == 0, !oom_told(c), "honest OOM reporting: {c:?}");
    }
    assert!(calls.iter().any(|c| c.exit != 0), "4 GiB of demand in 3 GiB: someone must die");
    assert!(
        mem <= max + PEAK_SLACK,
        "the slice used {} MiB of RAM, {} MiB past MemoryMax ({} MiB). At the peak: {}. zswap enabled: {zswap_on}. \
         With zswap, writeback brings swapped pages back into the swap cache with forced charges; ration's \
         slice (with its 2G swap default) should also set MemoryZSwapWriteback=no or MemoryZSwapMax=0.",
        mem / MIB,
        mem.saturating_sub(max) / MIB,
        max / MIB,
        sampled.stat_at_peak
    );
    assert_final_job_runs(&rig);
    assert_clean(&rig, tag);
}
