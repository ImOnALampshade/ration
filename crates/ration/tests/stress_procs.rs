//! Stress tests: process-level chaos inside ration jobs (harness in
//! `common/mod.rs`).
//!
//! Fork floods that hit `TasksMax`, one job fanning out into dozens of
//! processes, detached/daemonized children, CPU hogs, "pause all" under load
//! (through the daemon and behind its back), shells killed from outside,
//! jobs that ignore SIGTERM and are killed by Claude's timeout, and
//! zombie-producing parents. Every job lives a few seconds so the run can be
//! watched in the TUI (`RATION_FT_WATCH=1`, see `common/mod.rs`).
//!
//! ```sh
//! cargo test -p ration --test stress_procs -- --ignored --test-threads=1
//! ```

mod common;

use common::*;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::Command;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

// ---------------------------------------------------------------------------
// Helpers local to this file
// ---------------------------------------------------------------------------

/// Write a helper script into the rig's work dir (the agents' cwd), so the
/// TUI shows a readable command such as `python3 forker.py 5`.
fn script(rig: &Rig, name: &str, body: &str) {
    fs::write(rig.dir.join("work").join(name), body).unwrap();
}

/// One raw request to the daemon (for requests with no CLI, e.g. pause all).
fn daemon_request(rig: &Rig, mut req: Value) -> Value {
    let mut s = UnixStream::connect(&rig.socket).expect("connect to the daemon");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    req["proto"] = json!(1);
    writeln!(s, "{req}").unwrap();
    let mut line = String::new();
    let _ = BufReader::new(s).read_line(&mut line);
    serde_json::from_str(&line).unwrap_or(Value::Null)
}

fn running(rig: &Rig) -> Vec<Value> {
    rig.snapshot()["running"].as_array().cloned().unwrap_or_default()
}

fn queued(rig: &Rig) -> Vec<Value> {
    rig.snapshot()["queue"].as_array().cloned().unwrap_or_default()
}

fn session(rig: &Rig, agent: &str) -> String {
    format!("{}.{agent}", rig.test)
}

/// The running (or lingering) job of `agent`, if any.
fn job_of(rig: &Rig, agent: &str) -> Option<Value> {
    let s = session(rig, agent);
    running(rig).into_iter().find(|j| j["session"] == s.as_str())
}

fn running_job_count(rig: &Rig) -> u64 {
    rig.snapshot()["status"]["running_jobs"].as_u64().unwrap_or(u64::MAX)
}

fn scope_dir(rig: &Rig, job: &Value) -> PathBuf {
    rig.cgroup.join(job["scope"].as_str().unwrap_or("none"))
}

/// `job-*.scope` cgroups currently under the rig's slice.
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

fn set_slice_property(rig: &Rig, prop: &str) {
    let ok = Command::new("systemctl")
        .args(["--user", "set-property", "--runtime", &rig.slice, prop])
        .status()
        .expect("systemctl")
        .success();
    assert!(ok, "systemctl set-property {} {prop} failed", rig.slice);
}

fn history_of<'a>(hist: &'a [Value], rig: &Rig, agent: &str) -> Vec<&'a Value> {
    let s = session(rig, agent);
    hist.iter().filter(|j| j["session"] == s.as_str()).collect()
}

fn lines_in(rig: &Rig, file: &str) -> usize {
    fs::read_to_string(rig.dir.join("work").join(file)).map(|s| s.lines().count()).unwrap_or(0)
}

/// The rig ends with no job scopes and none of `markers` alive.
fn assert_clean(rig: &Rig, markers: &[&str]) {
    let ok = wait_until(Duration::from_secs(10), || {
        job_scopes(rig).is_empty() && markers.iter().all(|m| pids_matching(m).is_empty())
    });
    let left: Vec<_> = markers.iter().map(|m| (m, pids_matching(m))).filter(|(_, p)| !p.is_empty()).collect();
    assert!(ok, "leaked scopes {:?} / processes {left:?}\nstatus: {}", job_scopes(rig), rig.status());
}

/// Prints how long a test's body took (after the rig lock was won), so
/// `--nocapture` runs report per-test timings without queue waits.
struct Timer(String, Instant);

impl Timer {
    fn start(rig: &Rig) -> Timer {
        Timer(rig.test.clone(), Instant::now())
    }
}

impl Drop for Timer {
    fn drop(&mut self) {
        eprintln!("[timing] {}: {:.1}s", self.0, self.1.elapsed().as_secs_f64());
    }
}

/// Thaws the slice when dropped, so a failed assertion can't leave it frozen.
struct Thaw<'a>(&'a Rig);

impl Drop for Thaw<'_> {
    fn drop(&mut self) {
        let _ = fs::write(self.0.cgroup.join("cgroup.freeze"), "0");
    }
}

fn no_misleading_context(c: &Call) {
    let ctx = c.context.as_deref().unwrap_or_default();
    assert!(
        !ctx.contains("OOM") && !ctx.contains("memory limit") && !ctx.contains("stopped by the user"),
        "Claude was told something untrue about {:?}: {ctx:?}",
        c.original
    );
}

const FORKER: &str = r#"
import os, sys, time
hold = float(sys.argv[1])
kids, err = [], None
for _ in range(5000):
    try:
        pid = os.fork()
    except OSError as e:
        err = e
        break
    if pid == 0:
        time.sleep(hold)
        os._exit(0)
    kids.append(pid)
print(f"forked {len(kids)} then {type(err).__name__ if err else 'no-error'}", flush=True)
for k in kids:
    os.waitpid(k, 0)
print("reaped", flush=True)
"#;

const ZOMBIES: &str = r#"
import os, sys, time
n, hold = int(sys.argv[1]), float(sys.argv[2])
for _ in range(n):
    if os.fork() == 0:
        os._exit(0)
time.sleep(0.5)
z = 0
for p in os.listdir('/proc'):
    if p.isdigit():
        try:
            st = open(f'/proc/{p}/stat').read().rsplit(')', 1)[1].split()
            if st[0] == 'Z' and int(st[1]) == os.getpid():
                z += 1
        except OSError:
            pass
print(f"zombies {z}", flush=True)
time.sleep(hold)
"#;

const STUBBORN: &str = r#"
import signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
b = bytearray(b'x') * (100 << 20)
print("holding", sys.argv[1], flush=True)
time.sleep(60)
"#;

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Two jobs fork until the slice hits a low `TasksMax` (96) and hold their
/// children for 5 s. Forks fail inside the slice, but the daemon keeps
/// answering, a job already running finishes, a job admitted during the
/// flood is not wedged, and once the flood ends new jobs start at once.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn fork_flood_hits_tasks_max_without_wedging() {
    let rig = Rig::new("fork_flood_hits_tasks_max_without_wedging", "max_jobs = 4\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    set_slice_property(&rig, "TasksMax=96");
    script(&rig, "forker.py", FORKER);

    let (bystander, forkers, during) = thread::scope(|s| {
        let rig = &rig;
        let bystander = s.spawn(move || {
            let a = rig.agent("bystander");
            let c = a.bash("sleep 8; echo bystander-ok", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        thread::sleep(Duration::from_millis(800));
        let forkers: Vec<_> = ["forker1", "forker2"]
            .into_iter()
            .map(|n| {
                s.spawn(move || {
                    let a = rig.agent(n);
                    let c = a.bash("python3 forker.py 5", CLAUDE_TIMEOUT);
                    a.end();
                    c
                })
            })
            .collect();
        // Wait for the slice to hit its task limit.
        let hit = wait_until(Duration::from_secs(10), || {
            read_u64(&rig.cgroup.join("pids.current")).unwrap_or(0) >= 90
        });
        assert!(hit, "the forkers never filled TasksMax: pids.current={:?}", read_u64(&rig.cgroup.join("pids.current")));
        // The daemon still answers while the slice is full.
        let t = Instant::now();
        assert!(rig.snapshot()["status"].is_object(), "daemon did not answer during the fork flood");
        assert!(t.elapsed() < Duration::from_secs(2), "status took {:?} during the flood", t.elapsed());
        // A job admitted while the slice is full: bash's own fork retry
        // carries it past the flood.
        let during = s.spawn(move || {
            let a = rig.agent("during");
            let c = a.bash("sleep 3; echo during-ok", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        (
            bystander.join().unwrap(),
            forkers.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>(),
            during.join().unwrap(),
        )
    });
    eprintln!("bystander: {bystander:?}\nduring: {during:?}");
    for f in &forkers {
        eprintln!("forker: {f:?}");
    }
    let pids_events = fs::read_to_string(rig.cgroup.join("pids.events")).unwrap_or_default();
    eprintln!("slice pids.events: {pids_events}");

    assert_eq!(bystander.exit, 0, "{bystander:?}");
    assert!(bystander.stdout.contains("bystander-ok"));
    for f in &forkers {
        assert!(!f.timed_out, "{f:?}");
        assert_eq!(f.exit, 0, "{f:?}");
        assert!(f.stdout.contains("BlockingIOError"), "fork should fail with EAGAIN at TasksMax: {f:?}");
        assert!(f.stdout.contains("reaped"), "{f:?}");
        no_misleading_context(f);
    }
    assert!(!during.timed_out && during.exit == 0, "a job admitted during the flood must finish: {during:?}");
    assert!(
        pids_events.split_whitespace().nth(1).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0) > 0,
        "the slice should have recorded pids.max hits: {pids_events}"
    );

    // The flood is over: the next job starts at once.
    let after = rig.agent("after");
    let c = after.bash("sleep 3; echo after-ok", CLAUDE_TIMEOUT);
    assert!(!c.queued() && c.exit == 0 && c.elapsed < Duration::from_secs(6), "{c:?}");
    after.end();

    let hist = rig.history();
    for n in ["forker1", "forker2"] {
        let h = history_of(&hist, &rig, n);
        assert!(h.iter().any(|j| j["state"] == "finished"), "{n} should be finished in history: {h:?}");
    }
    assert_clean(&rig, &["forker.py"]);
}

/// One job fans out into 50 processes (40 sleeps, 10 small allocators). It
/// still takes exactly one slot: a neighbour starts beside it at once and a
/// third job waits for a slot.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn one_job_with_fifty_children_is_one_slot() {
    let rig = Rig::new("one_job_with_fifty_children_is_one_slot", "max_jobs = 2\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    let fan = "for i in $(seq 40); do sleep 6.01 & done; \
               for i in $(seq 10); do python3 -c \"import time; b = bytearray(b'x') * (8 << 20); time.sleep(6)\" & done; \
               wait; echo fanned";
    let (fanout, neighbour, third, fan_pids, running_jobs) = thread::scope(|s| {
        let rig = &rig;
        let fanout = s.spawn(move || {
            let a = rig.agent("fanout");
            let c = a.bash(fan, CLAUDE_TIMEOUT);
            a.end();
            c
        });
        let mut fan_pids = 0;
        assert!(
            wait_until(Duration::from_secs(10), || {
                fan_pids = job_of(rig, "fanout").and_then(|j| read_u64(&scope_dir(rig, &j).join("pids.current"))).unwrap_or(0);
                fan_pids >= 50
            }),
            "the fan-out job never reached 50 processes (saw {fan_pids}): {}",
            rig.status()
        );
        let running_jobs = running_job_count(rig);
        let neighbour = s.spawn(move || {
            let a = rig.agent("neighbour");
            let c = a.bash("sleep 4; echo neighbour-ok", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        thread::sleep(Duration::from_millis(800));
        let third = s.spawn(move || {
            let a = rig.agent("third");
            let c = a.bash("sleep 3; echo third-ok", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        (fanout.join().unwrap(), neighbour.join().unwrap(), third.join().unwrap(), fan_pids, running_jobs)
    });
    let obs = rig.observed();
    eprintln!("fanout pids {fan_pids}, running_jobs then {running_jobs}, observed {obs:?}\nthird: {third:?}");

    assert_eq!(running_jobs, 1, "50 processes in one job must count as one running job");
    assert!(fanout.exit == 0 && fanout.stdout.contains("fanned"), "{fanout:?}");
    assert!(!neighbour.queued() && neighbour.exit == 0, "the neighbour must start beside the fan-out: {neighbour:?}");
    assert!(third.queued(), "with two slots taken the third job must queue: {third:?}");
    assert!(third.exit == 0 && third.stderr.contains("ration: admitted after"), "{third:?}");
    assert!(obs.peak_running_jobs <= 2, "{obs:?}");
    assert_clean(&rig, &["sleep 6.01"]);
}

/// Jobs that detach children every way a shell can (`setsid`, `nohup`,
/// double fork, `disown`) and then exit. Their shells are gone, so they
/// linger without holding slots and a new job starts at once; ending the
/// sessions reaps every leftover and every scope.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn detached_children_linger_and_get_reaped() {
    let rig = Rig::new("detached_children_linger_and_get_reaped", "max_jobs = 2\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    let patterns = [
        ("setsid", "for i in 1 2 3 4 5; do setsid sleep 4101 > /dev/null 2>&1 & done; sleep 3; echo detached"),
        ("nohup", "for i in 1 2 3 4 5; do nohup sleep 4102 > /dev/null 2>&1 & done; sleep 3; echo detached"),
        ("doublefork", "for i in 1 2 3 4 5; do ( (sleep 4103 > /dev/null 2>&1 &) & ); done; sleep 3; echo detached"),
        ("disown", "for i in 1 2 3 4 5; do sleep 4104 > /dev/null 2>&1 & disown; done; sleep 3; echo detached"),
    ];
    let markers = ["sleep 4101", "sleep 4102", "sleep 4103", "sleep 4104"];
    let agents: Vec<Agent> = patterns.iter().map(|(n, _)| rig.agent(n)).collect();
    let calls: Vec<Call> = thread::scope(|s| {
        let hs: Vec<_> = agents
            .iter()
            .zip(patterns.iter())
            .map(|(a, (_, cmd))| s.spawn(move || a.bash(cmd, CLAUDE_TIMEOUT)))
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    for c in &calls {
        assert!(c.exit == 0 && c.stdout.contains("detached") && !c.timed_out, "{c:?}");
    }
    assert!(
        wait_until(Duration::from_secs(5), || markers.iter().all(|m| pids_matching(m).len() == 5)),
        "detached children did not all start: {:?}",
        markers.iter().map(|m| pids_matching(m).len()).collect::<Vec<_>>()
    );
    // All four shells exited: nothing holds a slot, all four linger.
    assert!(
        wait_until(Duration::from_secs(8), || running_job_count(&rig) == 0),
        "lingering jobs must not hold slots: {}",
        rig.status()
    );
    let lingering = running(&rig).iter().filter(|j| j["lingering"] == true).count();
    assert_eq!(lingering, 4, "each detaching job should linger: {}", rig.status());

    let fresh = rig.agent("fresh");
    let c = fresh.bash("sleep 3; echo fresh-ok", CLAUDE_TIMEOUT);
    assert!(!c.queued() && c.exit == 0, "a new job must not wait behind lingering ones: {c:?}");
    fresh.end();

    for a in &agents {
        a.end();
    }
    assert_clean(&rig, &markers);
    let hist = rig.history();
    for (n, _) in &patterns {
        let h = history_of(&hist, &rig, n);
        assert!(h.iter().any(|j| j["state"] == "killed"), "{n}: session end should record the job as killed: {h:?}");
    }
}

/// Five agents run CPU hogs that spin on every CPU they are given, against
/// `cpus = "0-1"`, `max_jobs = 3` and a low CPU-pressure threshold. Each hog
/// sees exactly 2 CPUs; the CPU pressure holds the queue, but the
/// starvation guard keeps it moving, so every hog finishes.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn cpu_hogs_respect_affinity_and_the_queue_keeps_moving() {
    let rig = Rig::new(
        "cpu_hogs_respect_affinity_and_the_queue_keeps_moving",
        "max_jobs = 3\ncpus = \"0-1\"\nadmit_cpu_psi = 5.0\n",
        &ONE_GIB,
    );
    let _timer = Timer::start(&rig);
    let hog = "nproc; taskset -pc $$ | sed 's/.*: //'; \
               for i in $(seq $(nproc)); do timeout 4 sh -c 'while :; do :; done' & done; wait; echo spun";
    let names = ["hog1", "hog2", "hog3", "hog4", "hog5"];
    let start = Instant::now();
    let calls: Vec<Call> = thread::scope(|s| {
        let rig = &rig;
        let hs: Vec<_> = names
            .iter()
            .enumerate()
            .map(|(i, n)| {
                s.spawn(move || {
                    thread::sleep(Duration::from_millis(300 * i as u64));
                    let a = rig.agent(n);
                    let c = a.bash(hog, CLAUDE_TIMEOUT);
                    a.end();
                    c
                })
            })
            .collect();
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let total = start.elapsed();
    let obs = rig.observed();
    eprintln!("total {total:?}, observed {obs:?}");
    for c in &calls {
        eprintln!("{} queued={} elapsed={:?} {:?}", c.stdout.lines().next().unwrap_or(""), c.queued(), c.elapsed, c.ration_lines());
    }

    for c in &calls {
        assert!(!c.timed_out && c.exit == 0 && c.stdout.contains("spun"), "{c:?}");
        let mut l = c.stdout.lines();
        assert_eq!(l.next(), Some("2"), "nproc must follow cpus = \"0-1\": {c:?}");
        let aff = l.next();
        assert!(aff == Some("0,1") || aff == Some("0-1"), "the shell's affinity must be 0-1: {c:?}");
    }
    assert!(obs.peak_running_jobs <= 3, "{obs:?}");
    let waited = calls.iter().filter(|c| c.queued()).count();
    assert!(waited >= 2, "with 5 hogs and 3 slots at least 2 must queue: {waited}");
    for c in calls.iter().filter(|c| c.queued()) {
        assert!(c.stderr.contains("ration: admitted after"), "{c:?}");
    }
    // 5 hogs of 4 s: even fully serialised they finish well inside 45 s.
    assert!(total < Duration::from_secs(45), "the queue crawled under CPU pressure: {total:?}");
    assert_clean(&rig, &["while :; do :; done"]);
}

/// "Pause all" through the daemon while two jobs tick: the slice freezes,
/// the jobs stop ticking, a new job-lane command queues, fast- and
/// service-lane commands run unconfined with one warning instead of
/// freezing. On resume everything carries on and completes.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn pause_all_under_load_then_resume() {
    let rig = Rig::new("pause_all_under_load_then_resume", "max_jobs = 2\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    let tick = |f: &str| format!("for i in $(seq 25); do echo t >> {f}; sleep 0.2; done; echo ticked");
    let (t1, t2, waiter, fast, bg_cgroup, frozen_ticks) = thread::scope(|s| {
        let rig = &rig;
        let (c1, c2) = (tick("tick1.log"), tick("tick2.log"));
        let h1 = s.spawn(move || { let a = rig.agent("ticker1"); let c = a.bash(&c1, CLAUDE_TIMEOUT); a.end(); c });
        let h2 = s.spawn(move || { let a = rig.agent("ticker2"); let c = a.bash(&c2, CLAUDE_TIMEOUT); a.end(); c });
        assert!(
            wait_until(Duration::from_secs(5), || lines_in(rig, "tick1.log") >= 3 && lines_in(rig, "tick2.log") >= 3),
            "tickers never started"
        );

        let r = daemon_request(rig, json!({"type": "pause_all"}));
        let _thaw = Thaw(rig);
        assert_eq!(r["type"], "ok", "pause_all failed: {r}");
        assert_eq!(rig.snapshot()["status"]["paused_all"], true);
        assert!(
            wait_until(Duration::from_secs(3), || fs::read_to_string(rig.cgroup.join("cgroup.events"))
                .is_ok_and(|e| e.contains("frozen 1"))),
            "the slice did not freeze"
        );
        let before = (lines_in(rig, "tick1.log"), lines_in(rig, "tick2.log"));

        let waiter = s.spawn(move || { let a = rig.agent("waiter"); let c = a.bash("sleep 3; echo waited", CLAUDE_TIMEOUT); a.end(); c });
        assert!(
            wait_until(Duration::from_secs(4), || queued(rig).len() == 1),
            "a job-lane command must queue while paused: {}",
            rig.status()
        );

        let fa = rig.agent("fast");
        let fast = fa.bash("ls", Duration::from_secs(10));
        fa.end();

        let bg = rig.agent("service");
        bg.bash_background("sleep 4201");
        let mut bg_cgroup = String::new();
        wait_until(Duration::from_secs(4), || {
            bg_cgroup = pids_matching("sleep 4201")
                .first()
                .and_then(|p| fs::read_to_string(format!("/proc/{p}/cgroup")).ok())
                .unwrap_or_default();
            !bg_cgroup.is_empty()
        });
        drop(bg);

        thread::sleep(Duration::from_secs(4));
        let after = (lines_in(rig, "tick1.log"), lines_in(rig, "tick2.log"));
        assert!(queued(rig).len() == 1, "the waiter must still be queued after 4 s of pause: {}", rig.status());

        let r = daemon_request(rig, json!({"type": "resume_all"}));
        assert_eq!(r["type"], "ok", "resume_all failed: {r}");
        (h1.join().unwrap(), h2.join().unwrap(), waiter.join().unwrap(), fast, bg_cgroup, (before, after))
    });
    eprintln!("frozen ticks {frozen_ticks:?}\nwaiter {waiter:?}\nfast {fast:?}\nservice cgroup {bg_cgroup:?}");

    let ((b1, b2), (a1, a2)) = frozen_ticks;
    assert!(a1 <= b1 + 1 && a2 <= b2 + 1, "frozen jobs kept ticking: {frozen_ticks:?}");
    for t in [&t1, &t2] {
        assert!(t.exit == 0 && t.stdout.contains("ticked") && !t.timed_out, "{t:?}");
    }
    assert_eq!((lines_in(&rig, "tick1.log"), lines_in(&rig, "tick2.log")), (25, 25));
    assert!(waiter.queued() && waiter.exit == 0 && waiter.stderr.contains("admitted after"), "{waiter:?}");
    assert!(waiter.elapsed >= Duration::from_secs(7), "the waiter ran during the pause: {waiter:?}");
    assert!(fast.exit == 0 && !fast.timed_out && fast.elapsed < Duration::from_secs(3), "fast lane froze: {fast:?}");
    assert_eq!(fast.ration_lines().len(), 1, "an unconfined fast-lane command warns once: {fast:?}");
    assert!(fast.stderr.contains("paused"), "{fast:?}");
    assert!(!bg_cgroup.is_empty(), "the service-lane command never started while paused");
    assert!(!bg_cgroup.contains(&rig.slice), "a service-lane command must not be adopted into the frozen slice: {bg_cgroup}");
    assert_eq!(rig.snapshot()["status"]["paused_all"], false);
    assert_clean(&rig, &["sleep 4201"]);
}

/// Someone freezes the slice behind ration's back (`cgroup.freeze` written
/// directly). Current behaviour: the daemon does not notice (`paused_all`
/// stays false) and still admits a job, which is adopted into the frozen
/// slice and waits there until the thaw. Nothing wedges: the daemon keeps
/// answering and everything completes after the thaw.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn external_freeze_delays_jobs_but_does_not_wedge() {
    let rig = Rig::new("external_freeze_delays_jobs_but_does_not_wedge", "max_jobs = 2\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    let (runner, late, paused_flag, freeze_for) = thread::scope(|s| {
        let rig = &rig;
        let runner = s.spawn(move || {
            let a = rig.agent("runner");
            let c = a.bash("for i in $(seq 20); do echo t >> run.log; sleep 0.2; done; echo ran", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        assert!(wait_until(Duration::from_secs(5), || lines_in(rig, "run.log") >= 3), "runner never started");
        fs::write(rig.cgroup.join("cgroup.freeze"), "1").expect("freeze the slice");
        let thaw = Thaw(rig);
        let frozen_at = Instant::now();
        let late = s.spawn(move || {
            let a = rig.agent("late");
            let c = a.bash("echo late-start; sleep 3; echo late-done", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        thread::sleep(Duration::from_secs(4));
        let t = Instant::now();
        let paused_flag = rig.snapshot()["status"]["paused_all"].clone();
        assert!(t.elapsed() < Duration::from_secs(2), "daemon slow to answer during an external freeze");
        drop(thaw);
        let freeze_for = frozen_at.elapsed();
        (runner.join().unwrap(), late.join().unwrap(), paused_flag, freeze_for)
    });
    eprintln!("paused_all during external freeze: {paused_flag}\nlate: {late:?}\nrunner: {runner:?}");
    assert_eq!(paused_flag, false, "current behaviour: the daemon does not notice an external freeze");
    assert!(runner.exit == 0 && runner.stdout.contains("ran"), "{runner:?}");
    assert!(late.exit == 0 && late.stdout.contains("late-done") && !late.timed_out, "{late:?}");
    assert!(
        late.elapsed + Duration::from_millis(500) >= freeze_for,
        "current behaviour: the late job is adopted into the frozen slice and waits for the thaw ({:?} vs freeze {freeze_for:?})",
        late.elapsed
    );
    let after = rig.agent("after");
    let c = after.bash("sleep 3; echo after-ok", CLAUDE_TIMEOUT);
    assert!(c.exit == 0 && c.elapsed < Duration::from_secs(6), "{c:?}");
    after.end();
    assert_clean(&rig, &[]);
}

/// The shell of a running job is SIGKILLed from outside. Its child keeps the
/// scope populated, so the job lingers and frees its slot for the queued job.
/// A second job whose whole process group is killed finishes outright. Session
/// end reaps the leftover.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn killing_a_job_shell_from_outside_frees_its_slot() {
    let rig = Rig::new("killing_a_job_shell_from_outside_frees_its_slot", "max_jobs = 1\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    let victim = rig.agent("victim");
    let victim2 = rig.agent("victim2");
    let (v1, waiter, v2, admit_delay) = thread::scope(|s| {
        let rig = &rig;
        let (victim, victim2) = (&victim, &victim2);
        let v1 = s.spawn(move || victim.bash("sleep 3217; echo never", CLAUDE_TIMEOUT));
        assert!(wait_until(Duration::from_secs(5), || job_of(rig, "victim").is_some()), "victim never ran");
        let waiter = s.spawn(move || {
            let a = rig.agent("waiter");
            let c = a.bash("sleep 4; echo waited", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        assert!(wait_until(Duration::from_secs(5), || queued(rig).len() == 1), "waiter did not queue");
        thread::sleep(Duration::from_secs(2));

        let shell = job_of(rig, "victim").unwrap()["shell_pid"].as_u64().expect("shell_pid");
        Command::new("kill").args(["-KILL", &shell.to_string()]).status().unwrap();
        let killed_at = Instant::now();
        assert!(
            wait_until(Duration::from_secs(8), || queued(rig).is_empty()),
            "the queued job was not admitted after the shell died: {}",
            rig.status()
        );
        let admit_delay = killed_at.elapsed();
        let v1 = v1.join().unwrap();
        let waiter = waiter.join().unwrap();

        // Second victim: its whole process group is killed.
        let v2 = s.spawn(move || victim2.bash("sleep 3219; echo never", CLAUDE_TIMEOUT));
        assert!(wait_until(Duration::from_secs(5), || job_of(rig, "victim2").is_some()), "victim2 never ran");
        thread::sleep(Duration::from_secs(3));
        let shell = job_of(rig, "victim2").unwrap()["shell_pid"].as_u64().expect("shell_pid");
        kill_group(shell as u32, "TERM");
        (v1, waiter, v2.join().unwrap(), admit_delay)
    });
    eprintln!("admit delay after kill {admit_delay:?}\nv1 {v1:?}\nv2 {v2:?}");

    assert_eq!(v1.exit, 137, "{v1:?}");
    no_misleading_context(&v1);
    assert!(waiter.queued() && waiter.exit == 0 && waiter.stdout.contains("waited"), "{waiter:?}");
    assert!(admit_delay < Duration::from_secs(5), "slot freed only after {admit_delay:?}");
    let lingering = job_of(&rig, "victim");
    assert!(
        lingering.as_ref().is_some_and(|j| j["lingering"] == true),
        "the victim's job should linger (its sleep survived): {lingering:?}"
    );
    assert_eq!(pids_matching("sleep 3217").len(), 1);

    assert_eq!(v2.exit, 143, "{v2:?}");
    no_misleading_context(&v2);
    assert!(pids_matching("sleep 3219").is_empty(), "group kill should take the child too");
    assert!(
        wait_until(Duration::from_secs(5), || history_of(&rig.history(), &rig, "victim2")
            .iter()
            .any(|j| j["state"] == "finished")),
        "victim2's emptied scope should finish the job"
    );

    victim.end();
    victim2.end();
    assert_clean(&rig, &["sleep 3217", "sleep 3219"]);
}

/// A job ignores SIGTERM and hangs, so Claude's timeout kills its process
/// group (TERM, then KILL after 2 s). Its scope empties and the queued job
/// starts. A second stubborn job had escaped into its own session with
/// `setsid`: the group kill misses it, the job lingers without a slot, and
/// session end reaps it.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn sigterm_ignoring_job_is_killed_by_claude_timeout() {
    let rig = Rig::new("sigterm_ignoring_job_is_killed_by_claude_timeout", "max_jobs = 1\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    script(&rig, "stubborn.py", STUBBORN);
    let (stubborn, next) = thread::scope(|s| {
        let rig = &rig;
        let st = s.spawn(move || {
            let a = rig.agent("stubborn");
            let c = a.bash("python3 stubborn.py main-4301", Duration::from_secs(5));
            a.end();
            c
        });
        thread::sleep(Duration::from_millis(1000));
        let next = s.spawn(move || {
            let a = rig.agent("next");
            let c = a.bash("sleep 3; echo next-ok", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        (st.join().unwrap(), next.join().unwrap())
    });
    eprintln!("stubborn {stubborn:?}\nnext {next:?}");
    assert!(stubborn.timed_out, "{stubborn:?}");
    assert!(stubborn.stdout.contains("holding"), "{stubborn:?}");
    assert_eq!(stubborn.exit, 137, "SIGTERM is ignored, so SIGKILL ends it: {stubborn:?}");
    no_misleading_context(&stubborn);
    assert!(pids_matching("main-4301").is_empty());
    assert!(next.queued() && next.exit == 0, "{next:?}");
    // stubborn: 5 s + 2 s grace; next waited for it, then ran 3 s.
    assert!(next.elapsed < Duration::from_secs(14), "slot freed late: {next:?}");
    assert!(
        wait_until(Duration::from_secs(5), || history_of(&rig.history(), &rig, "stubborn")
            .iter()
            .any(|j| j["state"] == "finished")),
        "the timed-out job should be finished in history"
    );

    // The escaper: one copy in its own session survives the group kill.
    let esc = rig.agent("escaper");
    let c = esc.bash("setsid python3 stubborn.py escaped-4302 & python3 stubborn.py main-4303", Duration::from_secs(5));
    eprintln!("escaper {c:?}");
    // bash itself dies of the SIGTERM (143); the group KILL then takes the
    // TERM-ignoring python.
    assert!(c.timed_out && (c.exit == 143 || c.exit == 137), "{c:?}");
    assert!(pids_matching("main-4303").is_empty());
    assert_eq!(pids_matching("escaped-4302").len(), 1, "the setsid copy should survive the group kill");
    assert!(
        wait_until(Duration::from_secs(5), || running_job_count(&rig) == 0
            && job_of(&rig, "escaper").is_some_and(|j| j["lingering"] == true)),
        "the escaper's job should linger without a slot: {}",
        rig.status()
    );
    let free = rig.agent("free");
    let f = free.bash("sleep 3; echo free-ok", CLAUDE_TIMEOUT);
    assert!(!f.queued() && f.exit == 0, "{f:?}");
    free.end();
    esc.end();
    let ended = Instant::now();
    let reaped = wait_until(Duration::from_secs(10), || pids_matching("escaped-4302").is_empty());
    let left = pids_matching("stubborn.py");
    for p in &left {
        let _ = Command::new("kill").args(["-KILL", &p.to_string()]).status();
    }
    assert!(
        reaped,
        "session end did not stop the SIGTERM-ignoring leftover {left:?} within {:?}: the daemon stops the \
         scope with systemd StopUnit only (SIGTERM, then SIGKILL after the scope's TimeoutStopSec, 90 s by \
         default), and only falls back to cgroup.kill when StopUnit itself fails\nstatus: {}",
        ended.elapsed(),
        rig.status()
    );
    assert_clean(&rig, &["stubborn.py"]);
}

/// Parents that fork 40 children and never wait for them. The zombies count
/// as tasks in the scope until the parent exits; then the scope empties and
/// the job finishes. A detached zombie parent outlives its shell: its job
/// lingers and then finishes on its own once the parent exits.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn zombie_producing_parents_do_not_leak_jobs() {
    let rig = Rig::new("zombie_producing_parents_do_not_leak_jobs", "max_jobs = 2\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    script(&rig, "zombies.py", ZOMBIES);
    let (z, orphan, zpids) = thread::scope(|s| {
        let rig = &rig;
        let z = s.spawn(move || {
            let a = rig.agent("zombies");
            let c = a.bash("python3 zombies.py 40 4", CLAUDE_TIMEOUT);
            a.end();
            c
        });
        let orphan = s.spawn(move || {
            let a = rig.agent("orphan");
            a.bash("setsid python3 zombies.py 30 7 > orphan.out 2>&1 & sleep 3; echo shell-done", CLAUDE_TIMEOUT)
        });
        let mut zpids = 0;
        wait_until(Duration::from_secs(4), || {
            zpids = job_of(rig, "zombies").and_then(|j| read_u64(&scope_dir(rig, &j).join("pids.current"))).unwrap_or(0);
            zpids >= 41
        });
        (z.join().unwrap(), orphan.join().unwrap(), zpids)
    });
    eprintln!("zombies {z:?} (scope pids {zpids})\norphan {orphan:?}");
    assert!(z.exit == 0 && z.stdout.contains("zombies 40"), "{z:?}");
    assert!(zpids >= 41, "zombies should count as tasks in the scope: {zpids}");
    assert!(orphan.exit == 0 && orphan.stdout.contains("shell-done"), "{orphan:?}");
    assert!(
        wait_until(Duration::from_secs(5), || job_of(&rig, "orphan").is_some_and(|j| j["lingering"] == true)),
        "the orphan zombie parent should leave a lingering job: {}",
        rig.status()
    );
    assert_eq!(running_job_count(&rig), 0);
    // The detached parent exits after 7 s; its zombies go with it and the
    // lingering job finishes by itself, without a session end.
    assert!(
        wait_until(Duration::from_secs(12), || job_of(&rig, "orphan").is_none()),
        "the lingering job never finished after its last process exited: {}",
        rig.status()
    );
    let out = fs::read_to_string(rig.dir.join("work/orphan.out")).unwrap_or_default();
    assert!(out.contains("zombies 30"), "{out}");
    let hist = rig.history();
    for n in ["zombies", "orphan"] {
        assert!(
            history_of(&hist, &rig, n).iter().any(|j| j["state"] == "finished"),
            "{n} should be finished in history: {:?}",
            history_of(&hist, &rig, n)
        );
    }
    let after = rig.agent("after");
    let c = after.bash("sleep 3; echo after-ok", CLAUDE_TIMEOUT);
    assert!(!c.queued() && c.exit == 0, "{c:?}");
    after.end();
    assert_clean(&rig, &["zombies.py"]);
}

/// A session id longer than the 64 characters `ration enter` arguments are
/// capped at. Claude Code's ids are 36-character UUIDs, so this is an edge
/// case, but session end should still reap the session's leftovers.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn session_ids_longer_than_sixty_four_characters_are_still_reaped() {
    let rig = Rig::new("session_ids_longer_than_sixty_four_characters_are_still_reaped", "max_jobs = 2\n", &ONE_GIB);
    let _timer = Timer::start(&rig);
    let a = rig.agent("detacher");
    assert!(a.session.len() > 64);
    let c = a.bash("setsid sleep 4401 > /dev/null 2>&1 & sleep 3; echo started", CLAUDE_TIMEOUT);
    assert!(c.exit == 0 && c.stdout.contains("started"), "{c:?}");
    let recorded = running(&rig).first().map(|j| j["session"].clone());
    eprintln!("session sent {:?}, job recorded under {recorded:?}", a.session);
    a.end();
    let reaped = wait_until(Duration::from_secs(10), || pids_matching("sleep 4401").is_empty());
    let left = pids_matching("sleep 4401");
    for p in &left {
        let _ = Command::new("kill").args(["-KILL", &p.to_string()]).status();
    }
    assert!(
        reaped,
        "session end did not reap the leftover {left:?}: the job was recorded under session {recorded:?} \
         (the 64-char-capped `ration enter --session` value) but SessionEnd carried the full id {:?}",
        a.session
    );
    assert_clean(&rig, &["sleep 4401"]);
}
