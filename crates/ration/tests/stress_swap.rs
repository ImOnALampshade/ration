//! Stress tests: swap absorbing overflow.
//!
//! ration's default slice allowance includes swap (`MemorySwapMax=2G`), so a
//! burst of jobs that oversubscribes the slice's RAM is slowed down (pages go
//! to swap) instead of OOM-killed. These tests push real, incompressible
//! (random) memory through a 1 GiB RAM + 2 GiB swap slice
//! ([`ONE_GIB_2G_SWAP`]) and check that:
//!
//! - oversubscription that fits in RAM + swap completes with zero OOM kills;
//! - data that was swapped out comes back intact (checksummed);
//! - "hot" memory that keeps being rewritten while oversubscribed (thrash)
//!   still finishes within a measured bound; the slowdown factor versus an
//!   unloaded run is printed;
//! - the swap cap is respected (`memory.swap.peak` of the slice never goes
//!   over `memory.swap.max`), and past RAM + swap the OOM killer, not a
//!   wedge, resolves it;
//! - once the load is gone, the slice's swap usage drains back near zero and
//!   no job scope or process is left behind;
//! - what Claude is told about a job that was slowed by swapping.
//!
//! The workloads are a small Python script (`ration_swapbench.py`) written to
//! each rig's work directory. Every job lives at least 3 s so it can be
//! watched in ration's TUI (`RATION_FT_WATCH=1`).
//!
//! ```sh
//! cargo test -p ration --test stress_swap -- --ignored --test-threads=1
//! ```

mod common;
use common::*;

use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

const MIB: u64 = 1 << 20;

/// 1 GiB of RAM plus 512 MiB of swap: a smaller allowance, to hit the swap
/// cap cheaply.
const ONE_GIB_HALF_G_SWAP: Limits = Limits { memory_high: "1G", memory_max: "1G", swap_max: "512M" };

/// Config for the oversubscription tests: admission gating relaxed so every
/// job of a burst starts at once (the point is to oversubscribe the slice and
/// let swap absorb it, not to test the admission gate).
const BURST_CONFIG: &str = "max_jobs = 4\ncpus = \"0-3\"\nadmit_mem_fraction = 1.0\nadmit_mem_psi = 100.0\nadmit_cpu_psi = 100.0\n";

/// The workload script. Every mode prints one `RESULT {json}` line on stdout.
///
/// - `cold MB SECS`: allocate MB of random data, then sit idle for SECS.
/// - `hot MB SECS`: allocate MB of random data, then rewrite one byte in
///   every page, pass after pass, for SECS (the working set stays hot).
/// - `work MB PASSES MINSECS`: allocate MB, do exactly PASSES rewrite passes
///   (fixed work, timed), then idle until MINSECS have passed since start.
/// - `keeper MB PREFIX N TIMEOUT`: allocate MB of random data, checksum it,
///   create `PREFIX.ready`, wait (idle) until N files `PREFIX.done.*` exist,
///   re-checksum and exit 1 on a mismatch.
/// - `pusher MB SECS PREFIX NAME`: wait for `PREFIX.ready`, run `hot MB SECS`,
///   then create `PREFIX.done.NAME`.
///
/// `max_swap_mib` is the highest `VmSwap` of the process seen while it ran.
const SCRIPT: &str = r#"
import hashlib, json, os, sys, time

PAGE = 4096
T0 = time.monotonic()
max_swap = 0

def vmswap():
    global max_swap
    try:
        with open('/proc/self/status') as f:
            for line in f:
                if line.startswith('VmSwap:'):
                    kb = int(line.split()[1])
                    max_swap = max(max_swap, kb >> 10)
                    return kb >> 10
    except OSError:
        pass
    return 0

def alloc_random(mb):
    n = mb << 20
    b = bytearray(n)
    chunk = 1 << 20
    for i in range(0, n, chunk):
        b[i:i + chunk] = os.urandom(chunk)
    return b

def one_pass(b, k):
    # Rewrite the first byte of every page: dirties every page, data stays
    # random (incompressible) apart from one byte per page.
    pages = len(b) // PAGE
    b[0::PAGE] = bytes([k & 255]) * pages

def idle_until(deadline, poll=0.2):
    while time.monotonic() < deadline:
        vmswap()
        time.sleep(poll)

def result(**kw):
    vmswap()
    kw['max_swap_mib'] = max_swap
    kw['total_s'] = round(time.monotonic() - T0, 3)
    print('RESULT ' + json.dumps(kw), flush=True)

def hot(mb, secs):
    t = time.monotonic()
    b = alloc_random(mb)
    alloc_s = time.monotonic() - t
    start = time.monotonic()
    deadline = start + secs
    passes = 0
    first = None
    slowest = 0.0
    while time.monotonic() < deadline:
        p = time.monotonic()
        one_pass(b, passes)
        d = time.monotonic() - p
        if first is None:
            first = d
        slowest = max(slowest, d)
        passes += 1
        if passes % 8 == 0:
            vmswap()
    run_s = time.monotonic() - start
    return dict(mode='hot', mb=mb, alloc_s=round(alloc_s, 3), passes=passes, run_s=round(run_s, 3),
                passes_per_s=round(passes / run_s, 3), first_pass_s=round(first or 0, 4),
                slowest_pass_s=round(slowest, 4))

mode = sys.argv[1]
if mode == 'cold':
    mb, secs = int(sys.argv[2]), float(sys.argv[3])
    b = alloc_random(mb)
    print('allocated', mb, flush=True)
    idle_until(T0 + secs)
    result(mode='cold', mb=mb)
elif mode == 'hot':
    r = hot(int(sys.argv[2]), float(sys.argv[3]))
    result(**r)
elif mode == 'work':
    mb, passes, minsecs = int(sys.argv[2]), int(sys.argv[3]), float(sys.argv[4])
    b = alloc_random(mb)
    t = time.monotonic()
    for k in range(passes):
        one_pass(b, k)
        vmswap()
    work_s = time.monotonic() - t
    idle_until(T0 + minsecs)
    result(mode='work', mb=mb, passes=passes, work_s=round(work_s, 4))
elif mode == 'keeper':
    mb, prefix, n, timeout = int(sys.argv[2]), sys.argv[3], int(sys.argv[4]), float(sys.argv[5])
    b = alloc_random(mb)
    before = hashlib.sha256(b).hexdigest()
    open(prefix + '.ready', 'w').close()
    deadline = time.monotonic() + timeout
    def done():
        d = os.path.dirname(prefix) or '.'
        base = os.path.basename(prefix) + '.done.'
        return sum(1 for f in os.listdir(d) if f.startswith(base))
    while done() < n and time.monotonic() < deadline:
        vmswap()
        time.sleep(0.1)
    swapped_before_check = vmswap()
    pushers_done = done()
    t = time.monotonic()
    after = hashlib.sha256(b).hexdigest()
    verify_s = time.monotonic() - t
    result(mode='keeper', mb=mb, before=before, after=after, intact=(before == after),
           pushers_done=pushers_done, swap_mib_at_check=swapped_before_check, verify_s=round(verify_s, 3))
    sys.exit(0 if before == after else 1)
elif mode == 'pusher':
    mb, secs, prefix, name = int(sys.argv[2]), float(sys.argv[3]), sys.argv[4], sys.argv[5]
    deadline = time.monotonic() + 60
    while not os.path.exists(prefix + '.ready') and time.monotonic() < deadline:
        time.sleep(0.1)
    r = hot(mb, secs)
    open(prefix + '.done.' + name, 'w').close()
    result(**r)
else:
    sys.exit('unknown mode ' + mode)
"#;

const SCRIPT_NAME: &str = "ration_swapbench.py";

/// Writes the workload script into the rig's work directory.
fn install_script(rig: &Rig) {
    fs::write(rig.dir.join("work").join(SCRIPT_NAME), SCRIPT).unwrap();
}

fn bench(args: &str) -> String {
    format!("python3 {SCRIPT_NAME} {args}")
}

/// The `RESULT {json}` line of a call, or `Null`.
fn result_of(c: &Call) -> Value {
    c.stdout
        .lines()
        .find_map(|l| l.strip_prefix("RESULT "))
        .and_then(|j| serde_json::from_str(j).ok())
        .unwrap_or(Value::Null)
}

fn f64_of(v: &Value, k: &str) -> f64 {
    v[k].as_f64().unwrap_or_else(|| panic!("no {k} in {v}"))
}

/// Short, readable summary of a call for failure messages.
fn brief(c: &Call) -> String {
    format!(
        "[{}] exit={} timed_out={} elapsed={:.1?} ration={:?} context={:?} result={}",
        c.original,
        c.exit,
        c.timed_out,
        c.elapsed,
        c.ration_lines(),
        c.context,
        result_of(c)
    )
}

/// Prints how long a test ran (after it got the machine-wide rig lock).
struct Timing(&'static str, Instant);

impl Timing {
    fn start(test: &'static str) -> Timing {
        Timing(test, Instant::now())
    }
}

impl Drop for Timing {
    fn drop(&mut self) {
        eprintln!("TIMING {} {:.1}s{}", self.0, self.1.elapsed().as_secs_f64(), if thread::panicking() { " (failed)" } else { "" });
    }
}

// ---------------------------------------------------------------------------
// Slice swap sampling
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone)]
struct SwapStats {
    samples: u64,
    max_swap_current: u64,
    max_swap_peak: u64,
    max_memory_current: u64,
    last_swap_current: u64,
    swap_max: Option<u64>,
}

/// Samples the slice's `memory.swap.*` files every 100 ms (the slice cgroup
/// may vanish once it is empty, so readings are taken while it is busy).
struct SwapSampler {
    stop: Arc<AtomicBool>,
    stats: Arc<Mutex<SwapStats>>,
    handle: Option<thread::JoinHandle<()>>,
    cgroup: PathBuf,
}

impl SwapSampler {
    fn start(rig: &Rig) -> SwapSampler {
        let stop = Arc::new(AtomicBool::new(false));
        let stats = Arc::new(Mutex::new(SwapStats::default()));
        let cgroup = rig.cgroup.clone();
        let (s2, st2, cg) = (stop.clone(), stats.clone(), cgroup.clone());
        let handle = thread::spawn(move || {
            while !s2.load(Ordering::SeqCst) {
                let cur = read_u64(&cg.join("memory.swap.current"));
                let peak = read_u64(&cg.join("memory.swap.peak"));
                let mem = read_u64(&cg.join("memory.current"));
                let max = read_u64(&cg.join("memory.swap.max"));
                {
                    let mut s = st2.lock().unwrap();
                    if let Some(cur) = cur {
                        s.samples += 1;
                        s.max_swap_current = s.max_swap_current.max(cur);
                        s.last_swap_current = cur;
                    }
                    if let Some(p) = peak {
                        s.max_swap_peak = s.max_swap_peak.max(p);
                    }
                    if let Some(m) = mem {
                        s.max_memory_current = s.max_memory_current.max(m);
                    }
                    if max.is_some() {
                        s.swap_max = max;
                    }
                }
                thread::sleep(Duration::from_millis(100));
            }
        });
        SwapSampler { stop, stats, handle: Some(handle), cgroup }
    }

    fn stats(&self) -> SwapStats {
        self.stats.lock().unwrap().clone()
    }

    /// The slice's swap usage right now (0 if the slice is gone: an empty,
    /// garbage-collected slice holds no swap).
    fn swap_now(&self) -> u64 {
        read_u64(&self.cgroup.join("memory.swap.current")).unwrap_or(0)
    }
}

impl Drop for SwapSampler {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn mib(b: u64) -> String {
    format!("{:.0} MiB", b as f64 / MIB as f64)
}

/// Job scopes still present under the slice.
fn job_scopes(rig: &Rig) -> Vec<String> {
    fs::read_dir(&rig.cgroup)
        .map(|d| {
            d.flatten()
                .filter_map(|e| e.file_name().to_str().map(str::to_string))
                .filter(|n| n.starts_with("job-"))
                .collect()
        })
        .unwrap_or_default()
}

/// A service-lane `sleep` that keeps the slice cgroup alive (an empty slice
/// is garbage-collected, and with it the `memory.swap.*` files we check).
fn anchor(rig: &Rig) -> Agent<'_> {
    let a = rig.agent("anchor");
    a.bash_background("sleep 300");
    assert!(
        wait_until(Duration::from_secs(5), || rig.cgroup.join("memory.swap.current").exists()),
        "the anchor job never created the slice {}",
        rig.cgroup.display()
    );
    a
}

/// Waits for the slice's swap to drain (the slice must still exist: the
/// anchor keeps it). Returns how long it took.
fn assert_swap_drains(rig: &Rig, sampler: &SwapSampler, what: &str) -> Duration {
    let t = Instant::now();
    let file = rig.cgroup.join("memory.swap.current");
    let drained = wait_until(Duration::from_secs(15), || read_u64(&file).is_some_and(|v| v <= 16 * MIB));
    let now = read_u64(&file);
    eprintln!("{what}: slice swap drained to {:?} MiB in {:.1?}", now.map(|v| v >> 20), t.elapsed());
    assert!(now.is_some(), "{what}: the slice vanished while the anchor job was still running");
    assert!(drained, "{what}: slice swap did not drain: still {} after 15 s", mib(sampler.swap_now()));
    t.elapsed()
}

/// After the load: swap drains (checked on the live slice), then the anchor
/// is stopped and no scope or workload process is left and the daemon has
/// nothing running or queued.
fn assert_drained(rig: &Rig, sampler: &SwapSampler, anchor: Agent<'_>) {
    assert_swap_drains(rig, sampler, "after the load");
    anchor.end();
    drop(anchor);
    assert!(
        wait_until(Duration::from_secs(10), || job_scopes(rig).is_empty()),
        "job scopes leaked: {:?}",
        job_scopes(rig)
    );
    assert!(
        wait_until(Duration::from_secs(5), || pids_matching(SCRIPT_NAME).is_empty()),
        "workload processes leaked: {:?}",
        pids_matching(SCRIPT_NAME)
    );
    assert!(
        wait_until(Duration::from_secs(5), || {
            let s = &rig.snapshot()["status"];
            s["running_jobs"].as_u64() == Some(0) && s["queued_jobs"].as_u64() == Some(0)
        }),
        "the daemon still reports running/queued jobs: {}",
        rig.snapshot()["status"]
    );
}

/// The swap cap is respected: the slice's peak swap never exceeded its
/// `memory.swap.max`.
fn assert_swap_cap(stats: &SwapStats, cap: u64) {
    assert_eq!(stats.swap_max, Some(cap), "slice memory.swap.max is not what the rig set: {stats:?}");
    assert!(
        stats.max_swap_peak <= cap,
        "slice memory.swap.peak {} exceeded the cap {}: {stats:?}",
        mib(stats.max_swap_peak),
        mib(cap)
    );
    assert!(stats.max_swap_current <= cap, "{stats:?}");
}

fn history_oom_kills(rig: &Rig) -> u64 {
    rig.history().iter().map(|j| j["limits"]["oom_kill"].as_u64().unwrap_or(0)).sum()
}

/// Runs one Bash call per `(agent, command)` concurrently; returns the calls
/// in the same order. `stagger` delays each start a little so the TUI shows
/// them arriving.
fn run_parallel(rig: &Rig, jobs: &[(&str, String)], stagger: Duration) -> Vec<Call> {
    thread::scope(|s| {
        let handles: Vec<_> = jobs
            .iter()
            .enumerate()
            .map(|(i, (name, cmd))| {
                s.spawn(move || {
                    thread::sleep(stagger * i as u32);
                    let a = rig.agent(name);
                    let c = a.bash(cmd, CLAUDE_TIMEOUT);
                    a.end();
                    c
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Four agents each allocate 450 MiB of random data at once (1.8 GiB against
/// 1 GiB of RAM; fits in RAM + 2 GiB swap). Swap absorbs the overflow: every
/// job completes, nothing is OOM-killed, Claude is never told "OOM-killed",
/// the slice really used swap but stayed within its cap, and afterwards the
/// swap drains and nothing leaks.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn oversubscription_within_ram_plus_swap_completes_without_oom() {
    let test = "oversubscription_within_ram_plus_swap_completes_without_oom";
    let rig = Rig::new(test, BURST_CONFIG, &ONE_GIB_2G_SWAP);
    install_script(&rig);
    let sampler = SwapSampler::start(&rig);
    let anchor = anchor(&rig);
    let _timing = Timing::start(test);

    let jobs: Vec<(&str, String)> = ["alloc-a", "alloc-b", "alloc-c", "alloc-d"]
        .into_iter()
        .map(|n| (n, bench("cold 450 7")))
        .collect();
    let t = Instant::now();
    let calls = run_parallel(&rig, &jobs, Duration::from_millis(150));
    eprintln!("burst took {:.1?}", t.elapsed());
    for c in &calls {
        eprintln!("{}", brief(c));
    }
    let stats = sampler.stats();
    let obs = rig.observed();
    eprintln!("swap: {stats:?}\nobserved: {obs:?}");

    for c in &calls {
        assert!(c.rewritten, "{}", brief(c));
        assert!(!c.timed_out, "{}", brief(c));
        assert_eq!(c.exit, 0, "a job that fits in RAM + swap must complete: {}", brief(c));
        assert!(c.stdout.contains("allocated 450"), "{}", brief(c));
        let ctx = c.context.as_deref().unwrap_or_default();
        assert!(!ctx.contains("OOM-killed"), "Claude was told about an OOM kill that did not happen: {}", brief(c));
    }
    assert_eq!(history_oom_kills(&rig), 0, "no job should be OOM-killed: {:#?}", rig.history());
    assert!(obs.peak_running_jobs >= 3, "the burst should have run (nearly) all at once: {obs:?}");
    assert!(
        stats.max_swap_peak >= 400 * MIB,
        "1.8 GiB in a 1 GiB slice must have used swap (peak {}): {stats:?}",
        mib(stats.max_swap_peak)
    );
    // memory.current may overshoot memory.max by a few charge batches.
    assert!(stats.max_memory_current <= GIB + 8 * MIB, "RAM use exceeded MemoryMax: {stats:?}");
    assert_swap_cap(&stats, 2 * GIB);
    assert_drained(&rig, &sampler, anchor);
}

/// A "keeper" allocates 500 MiB of random data, checksums it, and then sits
/// idle while two "pushers" keep 400 MiB each hot (1.3 GiB total), so the
/// idle keeper is pushed out to swap. When the pushers are done the keeper
/// re-checksums: the data must be bit-for-bit intact.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn data_survives_being_swapped_out() {
    let test = "data_survives_being_swapped_out";
    let rig = Rig::new(test, BURST_CONFIG, &ONE_GIB_2G_SWAP);
    install_script(&rig);
    let sampler = SwapSampler::start(&rig);
    let anchor = anchor(&rig);
    let _timing = Timing::start(test);

    let jobs: Vec<(&str, String)> = vec![
        ("keeper", bench("keeper 500 integrity 2 45")),
        ("pusher-1", bench("pusher 400 6 integrity p1")),
        ("pusher-2", bench("pusher 400 6 integrity p2")),
    ];
    let calls = run_parallel(&rig, &jobs, Duration::from_millis(200));
    for c in &calls {
        eprintln!("{}", brief(c));
    }
    let stats = sampler.stats();
    eprintln!("swap: {stats:?}");

    let keeper = &calls[0];
    let r = result_of(keeper);
    assert_eq!(r["pushers_done"].as_u64(), Some(2), "the pushers never finished: {}", brief(keeper));
    assert_eq!(r["intact"], Value::Bool(true), "swapped data came back corrupted: {}", brief(keeper));
    assert_eq!(keeper.exit, 0, "{}", brief(keeper));
    let keeper_swap = r["max_swap_mib"].as_u64().unwrap_or(0);
    eprintln!("keeper had up to {keeper_swap} MiB in swap; verify took {}s", r["verify_s"]);
    assert!(
        keeper_swap >= 64,
        "the idle keeper should have been pushed out to swap (max VmSwap {keeper_swap} MiB): {}",
        brief(keeper)
    );
    for c in &calls[1..] {
        assert_eq!(c.exit, 0, "{}", brief(c));
        assert!(f64_of(&result_of(c), "passes") >= 1.0, "{}", brief(c));
    }
    assert_eq!(history_oom_kills(&rig), 0, "no job should be OOM-killed: {:#?}", rig.history());
    assert_swap_cap(&stats, 2 * GIB);
    assert_drained(&rig, &sampler, anchor);
}

/// Thrash: hot memory that is rewritten pass after pass. First one job keeps
/// 600 MiB hot alone (fits in RAM: the unloaded rate). Then three jobs keep
/// 600 MiB hot each at once (1.8 GiB hot against 1 GiB of RAM), so every pass
/// swaps pages in and out. They must all still finish within a bound, with
/// no OOM kill; the slowdown factor is printed.
///
/// Measured bound: each job runs for a fixed 8 s of passes; a pass already
/// started when the time is up must finish, so a job may run longer. We
/// require each loaded job to be done within 8 s + 30 s and to complete at
/// least one full pass.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn hot_memory_thrash_completes_within_bound() {
    let test = "hot_memory_thrash_completes_within_bound";
    let rig = Rig::new(test, BURST_CONFIG, &ONE_GIB_2G_SWAP);
    install_script(&rig);
    let sampler = SwapSampler::start(&rig);
    let anchor = anchor(&rig);
    let _timing = Timing::start(test);

    // Unloaded baseline.
    let base = run_parallel(&rig, &[("baseline", bench("hot 600 4"))], Duration::ZERO).remove(0);
    eprintln!("baseline: {}", brief(&base));
    assert_eq!(base.exit, 0, "{}", brief(&base));
    let base_r = result_of(&base);
    let base_rate = f64_of(&base_r, "passes_per_s");
    let base_swap = sampler.stats().max_swap_peak;

    // Loaded: three hot jobs at once.
    let secs = 8.0;
    let jobs: Vec<(&str, String)> = ["thrash-1", "thrash-2", "thrash-3"]
        .into_iter()
        .map(|n| (n, bench(&format!("hot 600 {secs}"))))
        .collect();
    let calls = run_parallel(&rig, &jobs, Duration::from_millis(100));
    let stats = sampler.stats();
    let mut rates = Vec::new();
    for c in &calls {
        eprintln!("{}", brief(c));
        assert!(!c.timed_out, "{}", brief(c));
        assert_eq!(c.exit, 0, "a thrashing job must still complete: {}", brief(c));
        let r = result_of(c);
        assert!(f64_of(&r, "passes") >= 1.0, "no full pass completed: {}", brief(c));
        let run_s = f64_of(&r, "run_s");
        assert!(
            run_s <= secs + 30.0,
            "thrashing job exceeded the bound ({run_s:.1}s > {}s): {}",
            secs + 30.0,
            brief(c)
        );
        rates.push(f64_of(&r, "passes_per_s"));
    }
    let worst = rates.iter().cloned().fold(f64::INFINITY, f64::min);
    let mean = rates.iter().sum::<f64>() / rates.len() as f64;
    eprintln!(
        "THRASH: unloaded {base_rate:.1} passes/s (600 MiB); loaded per-job {rates:?} passes/s; \
         slowdown mean x{:.1}, worst x{:.1}; aggregate throughput x{:.2} of one unloaded job; \
         slice swap peak {} (baseline run {}), RAM peak {}",
        base_rate / mean,
        base_rate / worst,
        rates.iter().sum::<f64>() / base_rate,
        mib(stats.max_swap_peak),
        mib(base_swap),
        mib(stats.max_memory_current)
    );
    assert!(stats.max_swap_peak >= 500 * MIB, "1.8 GiB hot must have used swap: {stats:?}");
    assert_eq!(history_oom_kills(&rig), 0, "no job should be OOM-killed: {:#?}", rig.history());
    assert_swap_cap(&stats, 2 * GIB);
    assert_drained(&rig, &sampler, anchor);
}

/// A fixed amount of work (allocate 700 MiB, 40 rewrite passes) runs once
/// unloaded and once while a "hog" keeps 700 MiB hot (1.4 GiB in a 1 GiB
/// slice). The slowdown is measured, and we record what Claude is told.
///
/// Current behaviour (asserted): the unloaded run gets no message; the
/// slowed run is not OOM-killed and is told it "reached the shared agent
/// memory limit (1G); allocations may have failed or been stalled" (the
/// slice's `memory.events max` is attributed to every job that used a large
/// share of the slice). With swap, nothing failed: the message is partly
/// misleading ("allocations may have failed") but its advice (reduce
/// parallelism) is reasonable. It never mentions swap.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn claude_is_told_about_a_swap_slowed_job() {
    let test = "claude_is_told_about_a_swap_slowed_job";
    let rig = Rig::new(test, BURST_CONFIG, &ONE_GIB_2G_SWAP);
    install_script(&rig);
    let sampler = SwapSampler::start(&rig);
    let anchor = anchor(&rig);
    let _timing = Timing::start(test);
    let work = bench("work 700 40 4");

    let alone = run_parallel(&rig, &[("solo", work.clone())], Duration::ZERO).remove(0);
    eprintln!("alone: {}", brief(&alone));
    assert_eq!(alone.exit, 0, "{}", brief(&alone));
    assert_eq!(alone.context, None, "an unloaded 700 MiB job in a 1 GiB slice hit no limit: {}", brief(&alone));
    let alone_s = f64_of(&result_of(&alone), "work_s");

    let calls = run_parallel(
        &rig,
        &[("hog", bench("hot 700 10")), ("slowed", work.clone())],
        Duration::from_millis(2500),
    );
    let (hog, slowed) = (&calls[0], &calls[1]);
    eprintln!("hog: {}\nslowed: {}", brief(hog), brief(slowed));
    let stats = sampler.stats();
    let slowed_r = result_of(slowed);
    let slowed_s = f64_of(&slowed_r, "work_s");
    eprintln!(
        "SLOWDOWN: fixed work (700 MiB x 40 passes) {alone_s:.2}s unloaded vs {slowed_s:.2}s next to a 700 MiB hog \
         = x{:.1}; slowed job max VmSwap {} MiB; slice swap peak {}",
        slowed_s / alone_s.max(1e-3),
        slowed_r["max_swap_mib"],
        mib(stats.max_swap_peak)
    );

    for c in [hog, slowed] {
        assert_eq!(c.exit, 0, "swap should absorb 1.4 GiB: {}", brief(c));
        assert!(!c.timed_out, "{}", brief(c));
    }
    assert_eq!(history_oom_kills(&rig), 0, "{:#?}", rig.history());
    assert!(stats.max_swap_peak >= 200 * MIB, "1.4 GiB in a 1 GiB slice must have used swap: {stats:?}");

    // What Claude is told (current behaviour).
    let ctx = slowed.context.as_deref().unwrap_or_default();
    eprintln!("Claude was told (slowed): {ctx:?}\nClaude was told (hog): {:?}", hog.context);
    assert!(!ctx.contains("OOM-killed"), "the slowed job was not OOM-killed: {ctx:?}");
    assert!(
        ctx.contains("reached the shared agent memory limit (1G)") || ctx.contains("slowed down by memory throttling"),
        "a job slowed by swapping at the slice's limit should be told it hit the memory limit; got {ctx:?}"
    );
    assert!(ctx.contains("Reduce parallelism") || ctx.contains("reduce parallelism"), "{ctx:?}");
    assert_swap_cap(&stats, 2 * GIB);
    assert_drained(&rig, &sampler, anchor);
}

/// With a small swap allowance (1 GiB RAM + 512 MiB swap), three jobs of
/// 600 MiB random data each (1.8 GiB) cannot all fit. The kernel must keep
/// swap at or under the 512 MiB cap and OOM-kill rather than exceed it;
/// Claude is told about the kill, the survivors finish, and the queue is not
/// wedged: a later job runs normally.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn small_swap_cap_is_respected_and_overflow_is_oom_killed() {
    let test = "small_swap_cap_is_respected_and_overflow_is_oom_killed";
    let rig = Rig::new(test, BURST_CONFIG, &ONE_GIB_HALF_G_SWAP);
    install_script(&rig);
    let sampler = SwapSampler::start(&rig);
    let anchor = anchor(&rig);
    let _timing = Timing::start(test);

    let jobs: Vec<(&str, String)> = ["big-1", "big-2", "big-3"]
        .into_iter()
        .map(|n| (n, bench("cold 600 6")))
        .collect();
    let calls = run_parallel(&rig, &jobs, Duration::from_millis(300));
    for c in &calls {
        eprintln!("{}", brief(c));
    }
    let stats = sampler.stats();
    eprintln!("swap: {stats:?}");

    assert_swap_cap(&stats, 512 * MIB);
    let killed: Vec<&Call> = calls.iter().filter(|c| c.exit != 0).collect();
    assert!(!killed.is_empty(), "1.8 GiB cannot fit in 1 GiB + 512 MiB; someone must be OOM-killed: {calls:#?}");
    assert!(killed.len() < 3, "swap should let at least one job survive: {calls:#?}");
    for c in &calls {
        assert!(!c.timed_out, "the overflow must be resolved by the kernel, not Claude's timeout: {}", brief(c));
        assert!(c.elapsed < Duration::from_secs(40), "{}", brief(c));
    }
    let hist = rig.history();
    let limits_of = |name: &str| {
        let session = format!("{test}.{name}");
        hist.iter()
            .filter(|j| j["session"].as_str() == Some(session.as_str()))
            .map(|j| j["limits"].clone())
            .collect::<Vec<_>>()
    };
    for (name, c) in jobs.iter().map(|(n, _)| *n).zip(&calls).filter(|(_, c)| c.exit != 0) {
        assert_eq!(c.exit, 137, "a killed job should die of SIGKILL (OOM): {}", brief(c));
        let ctx = c.context.as_deref().unwrap_or_default();
        assert!(
            ctx.contains("OOM-killed"),
            "Claude must be told the job was OOM-killed (it died of SIGKILL with the slice at its RAM + swap cap); \
             the daemon recorded limits {:?} for {name}: {}",
            limits_of(name),
            brief(c)
        );
    }
    assert!(
        history_oom_kills(&rig) >= killed.len() as u64,
        "the daemon should record every OOM kill ({} jobs died of SIGKILL): {hist:#?}",
        killed.len()
    );

    // Not wedged: a new job is admitted and runs normally.
    let after = run_parallel(&rig, &[("after", bench("cold 200 3"))], Duration::ZERO).remove(0);
    eprintln!("after: {}", brief(&after));
    assert_eq!(after.exit, 0, "{}", brief(&after));
    assert!(after.elapsed < Duration::from_secs(15), "the queue looks wedged: {}", brief(&after));
    assert_drained(&rig, &sampler, anchor);
}

/// Waves: three rounds of three 400 MiB jobs (1.2 GiB each round, just over
/// RAM), with the slice's swap checked between rounds. Swap must drain back
/// near zero after every round (no slow leak of swap from finished jobs), and
/// every job of every round must complete.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn swap_drains_between_waves() {
    let test = "swap_drains_between_waves";
    let rig = Rig::new(test, BURST_CONFIG, &ONE_GIB_2G_SWAP);
    install_script(&rig);
    let sampler = SwapSampler::start(&rig);
    let anchor = anchor(&rig);
    let _timing = Timing::start(test);

    let mut peaks = Vec::new();
    for wave in 1..=3 {
        let names = [format!("wave{wave}-a"), format!("wave{wave}-b"), format!("wave{wave}-c")];
        let jobs: Vec<(&str, String)> = names.iter().map(|n| (n.as_str(), bench("cold 400 4"))).collect();
        let calls = run_parallel(&rig, &jobs, Duration::from_millis(100));
        for c in &calls {
            eprintln!("wave {wave}: {}", brief(c));
            assert_eq!(c.exit, 0, "wave {wave}: {}", brief(c));
        }
        let peak = sampler.stats().max_swap_current;
        peaks.push(peak);
        assert_swap_drains(&rig, &sampler, &format!("wave {wave}"));
    }
    let stats = sampler.stats();
    eprintln!("WAVES: running max swap after each wave {:?}; {stats:?}", peaks.iter().map(|p| mib(*p)).collect::<Vec<_>>());
    assert!(stats.max_swap_peak >= 100 * MIB, "1.2 GiB per wave should have used some swap: {stats:?}");
    assert_eq!(history_oom_kills(&rig), 0, "{:#?}", rig.history());
    assert_swap_cap(&stats, 2 * GIB);
    assert_drained(&rig, &sampler, anchor);
}
