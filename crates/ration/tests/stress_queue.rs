mod common;

// Stress tests for the admission queue: bursts, FIFO order, the settle rule,
// cancellation storms, fast/service lanes under a saturated queue, the
// starvation guard, and a long churn checked for leaked slots and scopes.
//
// Harness in `common/mod.rs`. Every job process lives at least ~3 s (except
// the short filler jobs in the `max_jobs = 1` burst) so the run can be
// watched in ration's TUI (`RATION_FT_WATCH=1`).
//
// ```sh
// cargo test -p ration --test stress_queue -- --ignored --test-threads=1
// ```

use common::*;

use std::collections::HashMap;
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

const MIB: u64 = 1 << 20;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Holds `mb` MiB of touched memory for `secs`, with `tag` on its command
/// line (so leftovers can be found with [`pids_matching`]) and in its output.
fn hold_tagged(mb: u64, secs: u64, tag: &str) -> String {
    format!(
        "python3 -c \"import sys, time; b = bytearray(b'x') * ({mb} << 20); print('held', sys.argv[1], flush=True); time.sleep({secs})\" {tag}"
    )
}

/// What a background sampler saw over the life of a scenario.
#[derive(Default, Debug)]
struct Sampled {
    samples: u64,
    /// Non-lingering job-lane jobs in `snapshot.running`.
    max_running_job_lane: u64,
    max_status_running: u64,
    max_queued: u64,
    max_service: u64,
    /// Samples where something was queued while a slot was free (and the
    /// queue was not explained by memory/settle: only counted when the
    /// caller says the scenario has no memory load).
    idle_slot_with_queue: u64,
    violations: Vec<String>,
}

/// Samples `ration status --json` every ~100 ms until `stop`, checking the
/// queue invariants on every sample:
/// - at most `max_jobs` job-lane jobs hold a slot (snapshot and status);
/// - the queue listing is in id (= arrival) order;
/// - every queued job arrived after every admitted job-lane job (FIFO: no
///   job overtakes one that queued before it).
fn sample(rig: &Rig, stop: &AtomicBool, max_jobs: u64) -> Sampled {
    let mut s = Sampled::default();
    let violate = |s: &mut Sampled, msg: String| {
        if s.violations.len() < 20 {
            s.violations.push(msg);
        }
    };
    loop {
        let snap = rig.snapshot();
        if !snap.is_null() {
            s.samples += 1;
            let st = &snap["status"];
            let status_running = st["running_jobs"].as_u64().unwrap_or(0);
            let queued = st["queued_jobs"].as_u64().unwrap_or(0);
            s.max_status_running = s.max_status_running.max(status_running);
            s.max_queued = s.max_queued.max(queued);
            s.max_service = s.max_service.max(st["service_jobs"].as_u64().unwrap_or(0));

            let running: Vec<&Value> = snap["running"].as_array().map(|v| v.iter().collect()).unwrap_or_default();
            let slot_holders: Vec<u64> = running
                .iter()
                .filter(|j| j["lane"] == "job" && j["lingering"] != true)
                .filter_map(|j| j["id"].as_u64())
                .collect();
            s.max_running_job_lane = s.max_running_job_lane.max(slot_holders.len() as u64);
            if slot_holders.len() as u64 > max_jobs || status_running > max_jobs {
                violate(&mut s, format!(
                    "max_jobs={max_jobs} exceeded: slot holders {slot_holders:?}, status.running_jobs={status_running}"
                ));
            }
            let queue: Vec<u64> = snap["queue"]
                .as_array()
                .map(|v| v.iter().filter_map(|j| j["id"].as_u64()).collect())
                .unwrap_or_default();
            if queue.windows(2).any(|w| w[0] >= w[1]) {
                violate(&mut s, format!("queue not in arrival order: {queue:?}"));
            }
            let max_admitted =
                running.iter().filter(|j| j["lane"] == "job").filter_map(|j| j["id"].as_u64()).max();
            if let (Some(admitted), Some(&head)) = (max_admitted, queue.first()) {
                if admitted > head {
                    violate(&mut s, format!(
                        "FIFO broken: job {admitted} is running while earlier job {head} still queues (queue {queue:?})"
                    ));
                }
            }
            if !queue.is_empty() && (slot_holders.len() as u64) < max_jobs && !st["paused_all"].as_bool().unwrap_or(false) {
                s.idle_slot_with_queue += 1;
            }
        }
        if stop.load(Ordering::SeqCst) {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    s
}

/// `job-*.scope` cgroups still under the rig's slice.
fn leftover_scopes(rig: &Rig) -> Vec<String> {
    fs::read_dir(&rig.cgroup)
        .map(|rd| {
            rd.flatten()
                .filter_map(|e| e.file_name().to_str().map(str::to_string))
                .filter(|n| n.starts_with("job-") && n.ends_with(".scope"))
                .collect()
        })
        .unwrap_or_default()
}

/// Waits for the daemon to be idle: no slot held, empty queue, no admitted
/// job left and no job scope in the slice. Panics with the evidence if it
/// doesn't get there.
fn assert_drained(rig: &Rig, what: &str) {
    let ok = wait_until(Duration::from_secs(15), || {
        let snap = rig.snapshot();
        snap["status"]["running_jobs"] == 0
            && snap["status"]["queued_jobs"] == 0
            && snap["queue"].as_array().is_some_and(|q| q.is_empty())
            && snap["running"].as_array().is_some_and(|r| r.iter().all(|j| j["lane"] != "job"))
            && leftover_scopes(rig).is_empty()
    });
    assert!(
        ok,
        "{what}: the daemon did not drain (slot or scope leak): scopes left {:?}\nstatus: {}",
        leftover_scopes(rig),
        serde_json::to_string_pretty(&rig.snapshot()).unwrap_or_default()
    );
}

/// No `ration enter` client of this test is still alive.
fn assert_no_enter_clients(rig: &Rig) {
    let needle = format!("enter --session {}.", rig.test);
    assert!(
        wait_until(Duration::from_secs(5), || pids_matching(&needle).is_empty()),
        "ration enter clients leaked: {:?}",
        pids_matching(&needle)
    );
}

/// History entries in the job lane, by id (= arrival order).
fn job_lane_history(rig: &Rig) -> Vec<Value> {
    let mut v: Vec<Value> = rig.history().into_iter().filter(|j| j["lane"] == "job").collect();
    v.sort_by_key(|j| j["id"].as_u64().unwrap_or(0));
    v
}

fn ms(j: &Value, field: &str) -> Option<u64> {
    j[field].as_u64()
}

/// Admission order must follow arrival order: by id, `started_at` never
/// goes backwards among admitted jobs.
fn assert_fifo(hist: &[Value], what: &str) {
    let admitted: Vec<&Value> = hist.iter().filter(|j| j["started_at"].is_u64()).collect();
    for w in admitted.windows(2) {
        let (a, b) = (w[0], w[1]);
        assert!(
            ms(a, "started_at") <= ms(b, "started_at"),
            "{what}: FIFO broken: job {} (queued {:?}) started at {:?}, after job {} (queued {:?}) started at {:?}\n{a}\n{b}",
            a["id"], ms(a, "queued_at"), ms(a, "started_at"), b["id"], ms(b, "queued_at"), ms(b, "started_at")
        );
    }
}

/// Peak number of overlapping `[started_at, finished_at)` intervals, after
/// trimming `slack_ms` off each end (the slot is freed when the shell exits,
/// `finished_at` is stamped when the scope is seen empty a little later).
fn peak_overlap(hist: &[Value], slack_ms: u64) -> usize {
    let mut ev: Vec<(u64, i32)> = Vec::new();
    for j in hist {
        if let (Some(s), Some(f)) = (ms(j, "started_at"), ms(j, "finished_at")) {
            let f = f.saturating_sub(slack_ms);
            if f > s {
                ev.push((s, 1));
                ev.push((f, -1));
            }
        }
    }
    ev.sort_by_key(|&(t, d)| (t, d));
    let (mut cur, mut peak) = (0i32, 0i32);
    for (_, d) in ev {
        cur += d;
        peak = peak.max(cur);
    }
    peak as usize
}

/// The `N`s of every `ration: queued (position N)` line, in order.
fn positions(c: &Call) -> Vec<u32> {
    c.stderr
        .lines()
        .filter_map(|l| l.strip_prefix("ration: queued (position ")?.strip_suffix(')')?.parse().ok())
        .collect()
}

fn slice_oom_kills(rig: &Rig) -> u64 {
    fs::read_to_string(rig.cgroup.join("memory.events"))
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix("oom_kill ")?.trim().parse().ok())
        .unwrap_or(0)
}

/// Runs `calls` (agent name, command, timeout) all at once, one thread per
/// call; calls by the same agent name share one simulated session (Claude
/// Code's parallel tool calls). Returns the calls in input order.
fn burst(rig: &Rig, calls: &[(String, String, Duration)], stagger: Duration) -> Vec<Call> {
    let names: Vec<&str> = {
        let mut v: Vec<&str> = calls.iter().map(|(a, _, _)| a.as_str()).collect();
        v.sort();
        v.dedup();
        v
    };
    let agents: HashMap<&str, Agent<'_>> = names.iter().map(|n| (*n, rig.agent(n))).collect();
    let out = thread::scope(|s| {
        let handles: Vec<_> = calls
            .iter()
            .enumerate()
            .map(|(i, (name, cmd, timeout))| {
                let a = &agents[name.as_str()];
                s.spawn(move || {
                    thread::sleep(stagger * i as u32);
                    a.bash(cmd, *timeout)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>()
    });
    for a in agents.values() {
        a.end();
    }
    out
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// 20 job-lane commands from 5 agents land at once on `max_jobs = 1`. They
/// run strictly one at a time in arrival order, every waiting client sees
/// its queue position only go down, and nothing is left behind. Four of the
/// jobs are long (3 s) so the queue is easy to follow in the TUI; the rest
/// are short fillers so the test stays well under a minute.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn burst_of_twenty_with_one_slot_runs_in_arrival_order() {
    let rig = Rig::new("burst_of_twenty_with_one_slot_runs_in_arrival_order", "max_jobs = 1\ncpus = \"0-3\"\n", &ONE_GIB);
    let agents = ["alpha", "bravo", "charlie", "delta", "echo"];
    let calls: Vec<(String, String, Duration)> = (0..20)
        .map(|i| {
            let secs = if i % 5 == 0 { "3" } else { "0.8" };
            (agents[i % 5].to_string(), format!("sleep {secs}; echo b1-{i:02}"), CLAUDE_TIMEOUT)
        })
        .collect();
    let stop = AtomicBool::new(false);
    let (results, sampled) = thread::scope(|s| {
        let sampler = s.spawn(|| sample(&rig, &stop, 1));
        let r = burst(&rig, &calls, Duration::ZERO);
        stop.store(true, Ordering::SeqCst);
        (r, sampler.join().unwrap())
    });
    eprintln!("sampled: {sampled:?}");
    assert_drained(&rig, "after the burst");
    assert_no_enter_clients(&rig);

    for c in &results {
        assert!(c.rewritten && !c.timed_out && c.exit == 0, "{c:?}");
        let tag = c.original.rsplit(' ').next().unwrap();
        assert_eq!(c.stdout.trim(), tag, "{c:?}");
        let p = positions(c);
        assert!(p.windows(2).all(|w| w[0] > w[1]), "queue position must only go down: {p:?} in {c:?}");
        if !p.is_empty() {
            assert!(c.stderr.contains("ration: admitted after"), "{c:?}");
        }
    }
    let queued = results.iter().filter(|c| c.queued()).count();
    assert_eq!(queued, 19, "with one slot, every command but the first must queue");
    assert!(sampled.violations.is_empty(), "queue invariants violated: {:#?}", sampled.violations);
    assert!(sampled.max_queued >= 15, "the sampler should have seen a deep queue: {sampled:?}");
    assert_eq!(sampled.max_running_job_lane, 1, "{sampled:?}");

    let hist = job_lane_history(&rig);
    assert_eq!(hist.len(), 20, "every job should be in history: {hist:#?}");
    assert!(hist.iter().all(|j| j["state"] == "finished"), "{hist:#?}");
    assert_fifo(&hist, "max_jobs=1 burst");
    // One at a time: the next job starts only once the previous one ended.
    assert_eq!(peak_overlap(&hist, 300), 1, "two jobs overlapped with max_jobs = 1: {hist:#?}");
    assert!(rig.observed().peak_running_jobs <= 1, "{:?}", rig.observed());
}

/// 28 job-lane commands from 7 agents land at once on `max_jobs = 4`: four
/// run at a time (the limit is actually reached, never exceeded), in arrival
/// order, and the queue drains to nothing.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn burst_of_twenty_eight_with_four_slots_never_exceeds_max_jobs() {
    let rig = Rig::new(
        "burst_of_twenty_eight_with_four_slots_never_exceeds_max_jobs",
        "max_jobs = 4\ncpus = \"0-3\"\n",
        &ONE_GIB,
    );
    let agents = ["build", "test", "lint", "bench", "docs", "fmt", "deploy"];
    let calls: Vec<(String, String, Duration)> = (0..28)
        .map(|i| (agents[i % 7].to_string(), format!("sleep 3; echo b4-{i:02}"), CLAUDE_TIMEOUT))
        .collect();
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    let (results, sampled) = thread::scope(|s| {
        let sampler = s.spawn(|| sample(&rig, &stop, 4));
        let r = burst(&rig, &calls, Duration::ZERO);
        stop.store(true, Ordering::SeqCst);
        (r, sampler.join().unwrap())
    });
    let took = start.elapsed();
    eprintln!("took {took:?}, sampled: {sampled:?}");
    assert_drained(&rig, "after the burst");
    assert_no_enter_clients(&rig);

    for c in &results {
        assert!(c.rewritten && !c.timed_out && c.exit == 0, "{c:?}");
        let p = positions(c);
        assert!(p.windows(2).all(|w| w[0] > w[1]), "queue position must only go down: {p:?} in {c:?}");
    }
    assert_eq!(results.iter().filter(|c| !c.queued()).count(), 4, "exactly four start at once");
    assert!(sampled.violations.is_empty(), "queue invariants violated: {:#?}", sampled.violations);
    assert_eq!(sampled.max_running_job_lane, 4, "four slots should be used: {sampled:?}");
    assert!(sampled.max_status_running <= 4, "{sampled:?}");

    let hist = job_lane_history(&rig);
    assert_eq!(hist.len(), 28, "{hist:#?}");
    assert!(hist.iter().all(|j| j["state"] == "finished"), "{hist:#?}");
    assert_fifo(&hist, "max_jobs=4 burst");
    let overlap = peak_overlap(&hist, 300);
    assert!(overlap <= 4, "history shows {overlap} jobs overlapping with max_jobs = 4");
    // 7 waves of 3 s; anything near 2× that means slots sat idle.
    assert!(took < Duration::from_secs(40), "the burst drained too slowly ({took:?}): slots idle?");
}

/// The settle rule: a 420 MiB job keeps the slice past half the admission
/// limit, then 8 jobs of 220 MiB arrive at once with `max_jobs = 4` and no
/// swap. Without the settle rule three would be admitted together (each one
/// not yet visible in `memory.current`) and the slice would be OOM-killed.
/// With it, admissions are at least ~`ADMIT_SETTLE_MS` (1 s) apart, at most
/// base + 2 run at once, and nothing is OOM-killed.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn burst_under_memory_load_is_admitted_one_settle_at_a_time() {
    let rig = Rig::new("burst_under_memory_load_is_admitted_one_settle_at_a_time", "max_jobs = 4\n", &ONE_GIB);
    let stop = AtomicBool::new(false);
    let (base, results, sampled) = thread::scope(|s| {
        let sampler = s.spawn(|| sample(&rig, &stop, 4));
        let base = s.spawn(|| {
            let a = rig.agent("base");
            let c = a.bash(&hold_tagged(420, 24, "settle-base"), CLAUDE_TIMEOUT);
            a.end();
            c
        });
        assert!(
            wait_until(Duration::from_secs(10), || read_u64(&rig.cgroup.join("memory.current")).unwrap_or(0) >= 420 * MIB),
            "the 420 MiB base job never showed up in the slice"
        );
        let agents = ["web", "api", "worker", "cron"];
        let calls: Vec<(String, String, Duration)> = (0..8)
            .map(|i| (agents[i % 4].to_string(), hold_tagged(220, 4, &format!("settle-{i}")), CLAUDE_TIMEOUT))
            .collect();
        let r = burst(&rig, &calls, Duration::ZERO);
        let base = base.join().unwrap();
        stop.store(true, Ordering::SeqCst);
        (base, r, sampler.join().unwrap())
    });
    eprintln!("sampled: {sampled:?}\nobserved: {:?}", rig.observed());
    assert_drained(&rig, "after the burst");

    assert_eq!(base.exit, 0, "{base:?}");
    for c in &results {
        assert!(!c.timed_out && c.exit == 0 && c.stdout.contains("held"), "a burst job failed: {c:?}");
        assert!(c.context.is_none(), "no limit should be reported: {c:?}");
    }
    assert_eq!(slice_oom_kills(&rig), 0, "the slice saw OOM kills");
    assert!(sampled.violations.is_empty(), "{:#?}", sampled.violations);

    let hist = job_lane_history(&rig);
    assert!(
        hist.iter().all(|j| j["limits"]["oom_kill"].as_u64().unwrap_or(0) == 0),
        "history records an OOM kill: {hist:#?}"
    );
    let base_job = hist.iter().find(|j| j["command"].as_str().is_some_and(|c| c.contains("settle-base"))).unwrap();
    let base_end = ms(base_job, "finished_at").unwrap();
    let mut burst_starts: Vec<u64> = hist
        .iter()
        .filter(|j| j["id"] != base_job["id"])
        .filter_map(|j| ms(j, "started_at"))
        .collect();
    burst_starts.sort();
    eprintln!(
        "burst admissions (ms after the first): {:?}",
        burst_starts.iter().map(|t| t - burst_starts[0]).collect::<Vec<_>>()
    );
    for w in burst_starts.windows(2) {
        if w[1] < base_end {
            assert!(
                w[1] - w[0] >= 950,
                "two jobs admitted {} ms apart while the slice was past half the admission limit (settle is 1000 ms): {burst_starts:?}",
                w[1] - w[0]
            );
        }
    }
    // 420 + 2 × 220 MiB is past 0.8 GiB: a third burst job must wait.
    assert!(sampled.max_running_job_lane <= 3, "memory admission let too many in: {sampled:?}");
    assert!(sampled.max_queued >= 5, "{sampled:?}");
}

/// A cancellation storm: two blockers hold both slots of `max_jobs = 2`
/// while 16 commands queue behind them; 10 of them belong to impatient
/// Claude calls whose timeouts (1.5–7.8 s) kill them while queued, some
/// right around the moment the blockers finish. Cancelled jobs leave the
/// queue without ever getting a scope, no slot leaks, and the 6 patient
/// survivors still run two at a time in arrival order.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn cancellation_storm_leaves_no_leaked_slots() {
    let rig = Rig::new("cancellation_storm_leaves_no_leaked_slots", "max_jobs = 2\ncpus = \"0-3\"\n", &ONE_GIB);
    let impatient = [1.5, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 7.2, 7.5, 7.8];
    let stop = AtomicBool::new(false);
    let (blockers, results, sampled) = thread::scope(|s| {
        let sampler = s.spawn(|| sample(&rig, &stop, 2));
        let blockers = s.spawn(|| {
            burst(
                &rig,
                &[
                    ("blocker".into(), "sleep 8; echo blocker-1".into(), CLAUDE_TIMEOUT),
                    ("blocker".into(), "sleep 8; echo blocker-2".into(), CLAUDE_TIMEOUT),
                ],
                Duration::ZERO,
            )
        });
        assert!(
            wait_until(Duration::from_secs(5), || rig.snapshot()["status"]["running_jobs"] == 2),
            "the blockers never took both slots: {}",
            rig.status()
        );
        // Interleave impatient and patient calls in arrival order.
        let mut calls = Vec::new();
        let mut imp = impatient.iter();
        for i in 0..16 {
            if i % 8 == 1 || i % 8 == 4 || i % 8 == 7 {
                calls.push((format!("patient{}", i % 2 + 1), format!("sleep 3; echo survivor-{i:02}"), CLAUDE_TIMEOUT));
            } else {
                let t = imp.next().unwrap();
                calls.push((
                    format!("impatient{}", i % 3 + 1),
                    format!("sleep 3; echo impatient-{i:02}"),
                    Duration::from_secs_f64(*t),
                ));
            }
        }
        let r = burst(&rig, &calls, Duration::from_millis(40));
        let b = blockers.join().unwrap();
        stop.store(true, Ordering::SeqCst);
        (b, r, sampler.join().unwrap())
    });
    eprintln!("sampled: {sampled:?}");
    assert_drained(&rig, "after the storm");
    assert_no_enter_clients(&rig);
    assert!(pids_matching("echo impatient-").is_empty(), "a killed command left processes behind");

    for b in &blockers {
        assert!(!b.queued() && b.exit == 0, "{b:?}");
    }
    let (survivors, impatients): (Vec<&Call>, Vec<&Call>) =
        results.iter().partition(|c| c.original.contains("survivor-"));
    assert_eq!((survivors.len(), impatients.len()), (6, 10));
    for c in &impatients {
        assert!(c.timed_out, "an impatient call should hit its timeout while queued: {c:?}");
        assert!(c.queued(), "{c:?}");
        let ctx = c.context.as_deref().unwrap_or_default();
        assert!(!ctx.contains("OOM"), "a cancelled call must not be reported as OOM-killed: {c:?}");
    }
    for c in &survivors {
        assert!(!c.timed_out && c.exit == 0, "a survivor failed: {c:?}");
        assert!(c.queued() && c.stderr.contains("ration: admitted after"), "{c:?}");
        let p = positions(c);
        assert!(p.windows(2).all(|w| w[0] > w[1]), "queue position must only go down: {p:?} in {c:?}");
    }
    assert!(sampled.violations.is_empty(), "{:#?}", sampled.violations);

    let hist = job_lane_history(&rig);
    let by_tag = |tag: &str| -> Vec<Value> {
        hist.iter().filter(|j| j["command"].as_str().is_some_and(|c| c.contains(tag))).cloned().collect()
    };
    let cancelled = by_tag("impatient-");
    assert_eq!(cancelled.len(), 10, "every impatient job should be in history: {hist:#?}");
    let mut never_started = 0;
    for j in &cancelled {
        if j["state"] == "cancelled" {
            never_started += 1;
            assert!(j["started_at"].is_null() && j["scope"].is_null(), "a cancelled job got a scope: {j}");
        } else {
            // Killed right as it was admitted: it ran briefly.
            assert!(j["started_at"].is_u64(), "{j}");
        }
    }
    eprintln!("impatient jobs cancelled while queued: {never_started}/10");
    assert!(never_started >= 7, "most impatient jobs should be cancelled while queued: {cancelled:#?}");
    let surv = by_tag("survivor-");
    assert_eq!(surv.len(), 6);
    assert!(surv.iter().all(|j| j["state"] == "finished"), "{surv:#?}");
    assert_fifo(&surv, "survivors");
    // Both slots still work after the storm: survivors ran two at a time.
    assert_eq!(peak_overlap(&surv, 300), 2, "survivors never ran two at a time: a slot leaked? {surv:#?}");
}

/// While one slot is saturated and four jobs wait, three agents fire 15 fast
/// commands each (`ls`, `pwd`, `cat`, `head`, a fast pipeline, `git status`).
/// None of them queues, takes a slot, or prints anything from ration, and
/// each finishes quickly.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn fast_lane_flood_stays_fast_while_queue_is_saturated() {
    let rig = Rig::new("fast_lane_flood_stays_fast_while_queue_is_saturated", "max_jobs = 1\ncpus = \"0-3\"\n", &ONE_GIB);
    let stop = AtomicBool::new(false);
    let fast_cmds = [
        "ls",
        "pwd",
        "ls -la /proc/self",
        "cat /proc/loadavg",
        "head -3 /proc/meminfo",
        "which bash",
        "cat /proc/loadavg | head -1",
        "git status",
    ];
    let (jobs, fast, sampled) = thread::scope(|s| {
        let sampler = s.spawn(|| sample(&rig, &stop, 1));
        let jobs = s.spawn(|| {
            let mut calls = vec![("slow".to_string(), "sleep 6; echo hog".to_string(), CLAUDE_TIMEOUT)];
            for i in 0..4 {
                calls.push((format!("waiter{}", i % 2 + 1), format!("sleep 3; echo waited-{i}"), CLAUDE_TIMEOUT));
            }
            burst(&rig, &calls, Duration::from_millis(100))
        });
        assert!(
            wait_until(Duration::from_secs(5), || rig.snapshot()["status"]["queued_jobs"].as_u64().unwrap_or(0) >= 3),
            "the queue never filled: {}",
            rig.status()
        );
        let fast: Vec<Call> = thread::scope(|s2| {
            let hs: Vec<_> = ["grep-er", "reader", "lister"]
                .into_iter()
                .map(|n| {
                    let rig = &rig;
                    s2.spawn(move || {
                        let a = rig.agent(n);
                        let v: Vec<Call> = (0..15).map(|i| a.bash(fast_cmds[i % fast_cmds.len()], CLAUDE_TIMEOUT)).collect();
                        a.end();
                        v
                    })
                })
                .collect();
            hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
        });
        let queued_after_flood = rig.snapshot()["status"]["queued_jobs"].as_u64().unwrap_or(0);
        let jobs = jobs.join().unwrap();
        stop.store(true, Ordering::SeqCst);
        assert!(queued_after_flood >= 1, "the flood should finish while jobs still queue (it was slow?)");
        (jobs, fast, sampler.join().unwrap())
    });
    eprintln!("sampled: {sampled:?}");
    assert_drained(&rig, "after the flood");

    let max = fast.iter().map(|c| c.elapsed).max().unwrap();
    let mut sorted: Vec<Duration> = fast.iter().map(|c| c.elapsed).collect();
    sorted.sort();
    eprintln!("fast lane: {} calls, median {:?}, max {max:?}", fast.len(), sorted[sorted.len() / 2]);
    for c in &fast {
        assert!(c.rewritten, "{c:?}");
        assert!(!c.queued() && c.ration_lines().is_empty(), "fast lane must stay silent: {c:?}");
        assert!(c.elapsed < Duration::from_secs(2), "a fast-lane call took {:?}: {c:?}", c.elapsed);
        if !c.original.starts_with("git") {
            assert_eq!(c.exit, 0, "{c:?}");
        }
    }
    assert!(sorted[sorted.len() / 2] < Duration::from_millis(700), "fast lane median too slow: {sorted:?}");
    for c in &jobs {
        assert_eq!(c.exit, 0, "{c:?}");
    }
    assert!(sampled.violations.is_empty(), "{:#?}", sampled.violations);
    assert_eq!(sampled.max_running_job_lane, 1, "{sampled:?}");

    let hist = rig.history();
    let fast_hist = hist.iter().filter(|j| j["lane"] == "fast").count();
    assert_eq!(fast_hist, 45, "every fast call should be recorded in the fast lane");
    assert_fifo(&job_lane_history(&rig), "queued jobs");
}

/// Eight `run_in_background` services pile up, then six job-lane commands
/// arrive with `max_jobs = 2`. Services never take a slot: exactly two jobs
/// start at once, the rest queue for those two slots only, and ending the
/// session stops every service.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn service_pile_up_takes_no_job_slots() {
    let rig = Rig::new("service_pile_up_takes_no_job_slots", "max_jobs = 2\ncpus = \"0-3\"\n", &ONE_GIB);
    let svc = rig.agent("services");
    for i in 1..=8 {
        svc.bash_background(&format!("sleep 40.0{i}"));
    }
    assert!(
        wait_until(Duration::from_secs(10), || rig.snapshot()["status"]["service_jobs"].as_u64() == Some(8)),
        "eight services should be running: {}",
        rig.status()
    );
    assert_eq!(rig.snapshot()["status"]["running_jobs"], 0, "services must not hold job slots: {}", rig.status());

    let stop = AtomicBool::new(false);
    let (results, sampled) = thread::scope(|s| {
        let sampler = s.spawn(|| sample(&rig, &stop, 2));
        let calls: Vec<(String, String, Duration)> = (0..6)
            .map(|i| (["frontend", "backend", "infra"][i % 3].to_string(), format!("sleep 3; echo svcjob-{i}"), CLAUDE_TIMEOUT))
            .collect();
        let r = burst(&rig, &calls, Duration::ZERO);
        stop.store(true, Ordering::SeqCst);
        (r, sampler.join().unwrap())
    });
    eprintln!("sampled: {sampled:?}");
    for c in &results {
        assert_eq!(c.exit, 0, "{c:?}");
    }
    assert_eq!(results.iter().filter(|c| !c.queued()).count(), 2, "exactly max_jobs = 2 should start at once: {results:#?}");
    assert!(sampled.violations.is_empty(), "{:#?}", sampled.violations);
    assert_eq!(sampled.max_running_job_lane, 2, "{sampled:?}");
    assert_eq!(sampled.max_service, 8, "{sampled:?}");
    assert_eq!(
        rig.snapshot()["status"]["service_jobs"].as_u64(),
        Some(8),
        "services should still run after the jobs: {}",
        rig.status()
    );

    svc.end();
    assert!(
        wait_until(Duration::from_secs(10), || (1..=8).all(|i| pids_matching(&format!("sleep 40.0{i}")).is_empty())),
        "session end should stop all services"
    );
    assert_drained(&rig, "after session end");
    assert!(
        wait_until(Duration::from_secs(5), || rig.snapshot()["status"]["service_jobs"] == 0),
        "service jobs still listed: {}",
        rig.status()
    );
    assert_fifo(&job_lane_history(&rig), "jobs behind services");
}

/// The starvation guard: a service fills the slice to ~900 MiB (past the
/// 0.8 × 1 GiB admission limit) while six CPU spinners max out the CPU
/// quota. A job-lane command arriving with nothing else in the job lane is
/// admitted at once anyway; a second one arriving while the first runs
/// waits (the slice really is too full), and is admitted by the guard as
/// soon as the first finishes.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn starvation_guard_admits_a_lone_job_under_awful_pressure() {
    let rig = Rig::new("starvation_guard_admits_a_lone_job_under_awful_pressure", "max_jobs = 4\n", &ONE_GIB_2G_SWAP);
    let hog = rig.agent("hog");
    hog.bash_background(&hold_tagged(900, 40, "starve-hog"));
    for i in 0..6 {
        hog.bash_background(&format!(
            "python3 -c \"exec('import time\\ne=time.time()+40\\nwhile time.time()<e: pass')\" starve-spin-{i}"
        ));
    }
    assert!(
        wait_until(Duration::from_secs(15), || read_u64(&rig.cgroup.join("memory.current")).unwrap_or(0) >= 840 * MIB),
        "the hog never filled the slice: memory.current={:?}",
        read_u64(&rig.cgroup.join("memory.current"))
    );
    thread::sleep(Duration::from_secs(2)); // let CPU pressure build
    let pressure = |f: &str| fs::read_to_string(rig.cgroup.join(f)).unwrap_or_default().lines().next().unwrap_or_default().to_string();
    eprintln!(
        "slice before: memory.current={:?} cpu.pressure: {} memory.pressure: {}",
        read_u64(&rig.cgroup.join("memory.current")),
        pressure("cpu.pressure"),
        pressure("memory.pressure")
    );

    let (first, second) = thread::scope(|s| {
        let first = s.spawn(|| {
            let a = rig.agent("lonely");
            let c = a.bash("sleep 4; echo admitted-alone", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        thread::sleep(Duration::from_millis(1200));
        let second = s.spawn(|| {
            let a = rig.agent("second");
            let c = a.bash("sleep 3; echo admitted-after", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        (first.join().unwrap(), second.join().unwrap())
    });
    eprintln!("first: {first:?}\nsecond: {second:?}");
    assert_eq!(first.exit, 0, "{first:?}");
    assert!(!first.queued(), "the starvation guard should admit a lone job at once: {first:?}");
    assert!(first.elapsed < Duration::from_secs(8), "the lone job was held up: {first:?}");
    assert_eq!(second.exit, 0, "{second:?}");
    assert!(second.queued(), "with a job running and the slice over the memory limit, the second job must wait: {second:?}");
    assert!(second.stderr.contains("ration: admitted after"), "{second:?}");

    let hist = job_lane_history(&rig);
    let find = |tag: &str| hist.iter().find(|j| j["command"].as_str().is_some_and(|c| c.contains(tag))).cloned().unwrap();
    let (a, b) = (find("admitted-alone"), find("admitted-after"));
    assert!(ms(&a, "started_at").unwrap() - ms(&a, "queued_at").unwrap() < 1000, "{a}");
    assert!(
        ms(&b, "started_at").unwrap() + 300 >= ms(&a, "finished_at").unwrap(),
        "the second job should start only when the first ended: first {a}\nsecond {b}"
    );
    assert!(b["started_at"].as_u64().unwrap() - ms(&a, "finished_at").unwrap().min(b["started_at"].as_u64().unwrap()) < 2000,
        "the guard should admit the second job promptly once the job lane was empty: first {a}\nsecond {b}");

    hog.end();
    assert!(
        wait_until(Duration::from_secs(10), || pids_matching("starve-").is_empty()),
        "hog processes survived session end: {:?}",
        pids_matching("starve-")
    );
    assert_drained(&rig, "after the hog ended");
}

/// ~45 s of churn: five agents keep submitting 3 s, 130 MiB jobs (plus a
/// fast `ls` now and then) to `max_jobs = 3`. At the end every job finished
/// cleanly, none was OOM-killed, the slot limit was never exceeded, and the
/// daemon is idle again: no slot held, queue empty, no scope or process left.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn long_churn_of_medium_jobs_leaks_nothing() {
    let rig = Rig::new("long_churn_of_medium_jobs_leaks_nothing", "max_jobs = 3\n", &ONE_GIB_2G_SWAP);
    let stop = AtomicBool::new(false);
    let start = Instant::now();
    let window = Duration::from_secs(40);
    let (calls, sampled) = thread::scope(|s| {
        let sampler = s.spawn(|| sample(&rig, &stop, 3));
        let workers: Vec<_> = ["compile", "unit", "integration", "e2e", "profile"]
            .into_iter()
            .enumerate()
            .map(|(w, name)| {
                let rig = &rig;
                s.spawn(move || {
                    thread::sleep(Duration::from_millis(150 * w as u64));
                    let a = rig.agent(name);
                    let mut v = Vec::new();
                    let mut i = 0;
                    while start.elapsed() < window {
                        v.push(a.bash(&hold_tagged(130, 3, &format!("churn-{name}-{i}")), CLAUDE_TIMEOUT));
                        if i % 3 == 2 {
                            v.push(a.bash("ls", CLAUDE_TIMEOUT));
                        }
                        i += 1;
                    }
                    a.end();
                    v
                })
            })
            .collect();
        let calls: Vec<Call> = workers.into_iter().flat_map(|h| h.join().unwrap()).collect();
        stop.store(true, Ordering::SeqCst);
        (calls, sampler.join().unwrap())
    });
    eprintln!("churn: {} calls in {:?}; sampled: {sampled:?}", calls.len(), start.elapsed());
    assert_drained(&rig, "after the churn");
    assert_no_enter_clients(&rig);
    assert!(pids_matching("churn-").is_empty(), "churn processes left behind: {:?}", pids_matching("churn-"));

    let jobs: Vec<&Call> = calls.iter().filter(|c| c.original.starts_with("python3")).collect();
    for c in &calls {
        assert!(!c.timed_out && c.exit == 0, "{c:?}");
        assert!(c.context.is_none(), "no limit should be hit: {c:?}");
    }
    assert!(jobs.len() >= 30, "the churn ran only {} jobs", jobs.len());
    assert!(sampled.violations.is_empty(), "{:#?}", sampled.violations);
    assert_eq!(sampled.max_running_job_lane, 3, "{sampled:?}");
    assert_eq!(slice_oom_kills(&rig), 0);

    let hist = job_lane_history(&rig);
    assert_eq!(hist.len(), jobs.len(), "history should hold every churn job");
    assert!(hist.iter().all(|j| j["state"] == "finished"), "{hist:#?}");
    assert!(hist.iter().all(|j| j["limits"]["oom_kill"].as_u64().unwrap_or(0) == 0), "{hist:#?}");
    assert_fifo(&hist, "churn");
    assert!(peak_overlap(&hist, 300) <= 3);
}
