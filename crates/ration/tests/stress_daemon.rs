//! Stress tests: daemon chaos under load. Fail-open is the hard requirement:
//! whatever happens to the daemon (SIGKILL loops, SIGSTOP, a deleted socket,
//! protocol garbage, a crowd of TUIs) no command is blocked for longer than
//! the documented timeouts, altered, or given a different exit code, and the
//! slice is left without stray scopes or processes.
//!
//! Harness in `common/mod.rs`. Every rig is at most 1 GiB RAM + 2 GiB swap.
//! Every job lives at least ~3 s so the run can be watched in the TUI
//! (`RATION_FT_WATCH=1`, see `common/mod.rs`).
//!
//! ```sh
//! cargo test -p ration --test stress_daemon -- --ignored --test-threads=1
//! ```

mod common;

use common::*;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

// ---------------------------------------------------------------------------
// Helpers local to this file
// ---------------------------------------------------------------------------

/// `enter`'s bound on the daemon's first reply (src/enter.rs).
const FIRST_REPLY_TIMEOUT: Duration = Duration::from_secs(15);
/// `enter`'s bound on the gap between messages once queued (src/enter.rs).
const QUEUED_TIMEOUT: Duration = Duration::from_secs(20);

fn daemon_pid(rig: &Rig) -> u32 {
    let snap = rig.snapshot();
    snap["status"]["daemon_pid"]
        .as_u64()
        .unwrap_or_else(|| panic!("daemon should be online: {}", rig.status())) as u32
}

fn online(rig: &Rig) -> bool {
    rig.status()["daemon"]["online"] == true
}

fn signal(pid: u32, sig: &str) {
    let _ = Command::new("kill").args([format!("-{sig}"), pid.to_string()]).stderr(Stdio::null()).status();
}

/// SIGCONTs a stopped daemon even if an assertion fails while it is stopped.
struct ContOnDrop(u32);

impl Drop for ContOnDrop {
    fn drop(&mut self) {
        signal(self.0, "CONT");
    }
}

/// Ids of every job in a snapshot (queue, running, recent).
fn job_ids(snap: &Value) -> BTreeSet<u64> {
    ["queue", "running", "recent"]
        .iter()
        .flat_map(|k| snap[*k].as_array().cloned().unwrap_or_default())
        .filter_map(|j| j["id"].as_u64())
        .collect()
}

fn running_ids(snap: &Value) -> BTreeSet<u64> {
    snap["running"].as_array().into_iter().flatten().filter_map(|j| j["id"].as_u64()).collect()
}

/// `job-<id>.scope` directories currently in the rig's slice.
fn scope_ids(rig: &Rig) -> BTreeSet<u64> {
    fs::read_dir(&rig.cgroup)
        .map(|d| {
            d.flatten()
                .filter_map(|e| {
                    let n = e.file_name().to_string_lossy().into_owned();
                    n.strip_prefix("job-")?.strip_suffix(".scope")?.parse().ok()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// A job (in any list of the snapshot) whose command contains `marker`.
fn find_job(snap: &Value, marker: &str) -> Option<Value> {
    ["queue", "running", "recent"]
        .iter()
        .flat_map(|k| snap[*k].as_array().cloned().unwrap_or_default())
        .find(|j| j["command"].as_str().is_some_and(|c| c.contains(marker)))
}

/// Every `ration:` line on a call's stderr must be one of the sanctioned
/// kinds (queued / admitted / one fail-open warning). Returns the number of
/// fail-open warnings (0 or 1).
fn check_ration_lines(c: &Call) -> usize {
    let mut warnings = 0;
    for l in c.ration_lines() {
        if l.starts_with("ration: queued (position ") || l.starts_with("ration: admitted after ") {
            continue;
        }
        if l.ends_with("; running unconfined") {
            warnings += 1;
            continue;
        }
        panic!("unexpected ration line {l:?} in {c:#?}");
    }
    assert!(warnings <= 1, "at most one fail-open warning per command, got {warnings}: {c:#?}");
    warnings
}

/// Unique-id check on the daemon's history file.
fn assert_history_ids_unique(rig: &Rig) {
    let hist = rig.history();
    let mut seen = BTreeMap::<u64, usize>::new();
    for j in &hist {
        if let Some(id) = j["id"].as_u64() {
            *seen.entry(id).or_default() += 1;
        }
    }
    let dups: Vec<_> = seen.iter().filter(|(_, n)| **n > 1).collect();
    assert!(
        dups.is_empty(),
        "job ids must never be reused or recorded twice in history.jsonl: duplicates (id, count) = {dups:?}\nhistory: {}",
        hist.iter().map(|j| j.to_string()).collect::<Vec<_>>().join("\n")
    );
}

/// The daemon is online with nothing running or queued, the slice has no job
/// scopes left, and no test process (matched by `needles`) survives.
fn assert_quiesced(rig: &Rig, needles: &[&str]) {
    let ok = wait_until(Duration::from_secs(15), || {
        let st = rig.status();
        let snap = &st["daemon"]["snapshot"];
        st["daemon"]["online"] == true
            && scope_ids(rig).is_empty()
            && snap["status"]["running_jobs"] == 0
            && snap["status"]["queued_jobs"] == 0
            && snap["running"].as_array().is_some_and(|a| a.is_empty())
            && snap["queue"].as_array().is_some_and(|a| a.is_empty())
            && needles.iter().all(|n| pids_matching(n).is_empty())
    });
    let leftovers: Vec<_> = needles.iter().map(|n| (*n, pids_matching(n))).collect();
    assert!(
        ok,
        "the rig did not quiesce: scopes={:?} leftovers={leftovers:?}\nstatus: {}",
        scope_ids(rig),
        rig.status()
    );
}

/// Python allocator that holds `mb` MiB for `secs` seconds; its command line
/// contains `print('held <mb>')`, which `pids_matching` can find.
fn held_needle(mb: u64) -> String {
    format!("print('held {mb}')")
}

/// One protocol line with the envelope's `proto` field.
fn line(v: Value) -> Vec<u8> {
    let mut v = v;
    v.as_object_mut().unwrap().insert("proto".into(), json!(1));
    let mut s = v.to_string().into_bytes();
    s.push(b'\n');
    s
}

fn connect(rig: &Rig) -> UnixStream {
    let s = UnixStream::connect(&rig.socket).expect("connect to the daemon socket");
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(3))).unwrap();
    s
}

/// Read one reply line (`None` on EOF, reset or timeout).
fn read_reply(r: &mut BufReader<UnixStream>) -> Option<Value> {
    let mut buf = Vec::new();
    match r.read_until(b'\n', &mut buf) {
        Ok(0) | Err(_) => None,
        Ok(_) => serde_json::from_slice(&buf).ok().or(Some(Value::String(String::from_utf8_lossy(&buf).into()))),
    }
}

/// Whether the daemon closed this connection (EOF or reset within 3 s).
fn closed_by_daemon(r: &mut BufReader<UnixStream>) -> bool {
    let mut buf = [0u8; 4096];
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        match r.read(&mut buf) {
            Ok(0) => return true,
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::ConnectionReset | ErrorKind::BrokenPipe) => return true,
            Err(_) => return false,
        }
        if Instant::now() > deadline {
            return false;
        }
    }
}

fn vm_rss_kib(pid: u32) -> u64 {
    fs::read_to_string(format!("/proc/{pid}/status"))
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse().ok())
        })
        .unwrap_or(0)
}

fn fd_count(pid: u32) -> usize {
    fs::read_dir(format!("/proc/{pid}/fd")).map(|d| d.count()).unwrap_or(0)
}

/// Gone, or a zombie nobody reaped yet.
fn process_exited(pid: u32) -> bool {
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(_) => true,
        Ok(s) => s.rfind(')').and_then(|i| s[i + 1..].split_whitespace().next()).is_some_and(|st| st == "Z"),
    }
}

// ---------------------------------------------------------------------------
// 1. SIGKILL / restart loop while jobs queue and run
// ---------------------------------------------------------------------------

/// Three agents keep a `max_jobs = 2` slice full of 4-second jobs (so one of
/// them is always queued) while the daemon is SIGKILLed and restarted three
/// times. Running jobs survive and finish normally, queued clients fail open
/// with exactly one warning, every restarted daemon rebuilds the running jobs
/// from the surviving scopes, and job ids keep increasing across restarts.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn crash_restart_loop_while_jobs_queue_and_run() {
    let test = "crash_restart_loop_while_jobs_queue_and_run";
    let rig = Rig::new(test, "max_jobs = 2\n", &ONE_GIB_2G_SWAP);
    let stop = AtomicBool::new(false);
    let calls = Mutex::new(Vec::<Call>::new());
    let mut probes = Vec::new();
    let probe = rig.agent("probe");

    thread::scope(|s| {
        for name in ["builder", "tester", "linter"] {
            let (rig, stop, calls) = (&rig, &stop, &calls);
            s.spawn(move || {
                let a = rig.agent(name);
                while !stop.load(Ordering::SeqCst) {
                    let c = a.bash(&hold(61, 4), CLAUDE_TIMEOUT);
                    calls.lock().unwrap().push(c);
                }
                a.end();
            });
        }
        thread::sleep(Duration::from_secs(3));

        for generation in 0..3 {
            assert!(
                wait_until(Duration::from_secs(10), || !running_ids(&rig.snapshot()).is_empty()),
                "gen {generation}: no job running before the crash: {}",
                rig.status()
            );
            let before = rig.snapshot();
            let mut max_before = job_ids(&before).into_iter().max().unwrap_or(0);

            rig.crash_daemon();
            eprintln!("gen {generation}: daemon SIGKILLed with running={:?}", running_ids(&before));
            // Clients keep calling the dead daemon for a moment: they fail open.
            thread::sleep(Duration::from_millis(1500));
            max_before = max_before.max(rig.history().iter().filter_map(|j| j["id"].as_u64()).max().unwrap_or(0));

            rig.start_daemon();
            assert!(wait_until(Duration::from_secs(5), || online(&rig)), "gen {generation}: restarted daemon never answered");

            // Rebuild: every surviving job scope is a running job again.
            let mut restored = BTreeSet::new();
            assert!(
                wait_until(Duration::from_secs(5), || {
                    let scopes = scope_ids(&rig);
                    let running = running_ids(&rig.snapshot());
                    restored = running.clone();
                    scopes.is_subset(&running)
                }),
                "gen {generation}: the restarted daemon did not rebuild the running jobs: scopes={:?}\nstatus: {}",
                scope_ids(&rig),
                rig.status()
            );

            // A fresh job gets a fresh, larger id.
            let marker = format!("probe-gen{generation}");
            let cmd = format!("sleep 3.0{generation}; echo {marker}");
            let probe = &probe;
            let h = s.spawn(move || probe.bash(&cmd, CLAUDE_TIMEOUT));
            let mut id = None;
            wait_until(Duration::from_secs(20), || {
                id = find_job(&rig.snapshot(), &marker).and_then(|j| j["id"].as_u64());
                id.is_some()
            });
            let id = id.unwrap_or_else(|| panic!("gen {generation}: probe job never appeared: {}", rig.status()));
            let max_restored = restored.iter().copied().max().unwrap_or(0);
            eprintln!("gen {generation}: max id before crash {max_before}, restored {restored:?}, probe id {id}");
            assert!(
                id > max_before && id > max_restored,
                "gen {generation}: job ids must keep increasing across restarts: probe got {id}, \
                 max before the crash {max_before}, restored {restored:?}"
            );
            let pc = h.join().unwrap();
            assert_eq!(pc.exit, 0, "{pc:#?}");
            assert_eq!(pc.stdout.trim(), marker, "{pc:#?}");
            assert_eq!(check_ration_lines(&pc), 0, "the daemon was up for the probe: {pc:#?}");
            probes.push(pc);
        }
        stop.store(true, Ordering::SeqCst);
    });

    let calls = calls.into_inner().unwrap();
    let mut warnings = 0;
    for c in &calls {
        assert!(c.rewritten, "{c:#?}");
        assert!(!c.timed_out, "no command may be blocked until Claude's timeout: {c:#?}");
        assert_eq!(c.exit, 0, "a daemon crash must not change a command's exit code: {c:#?}");
        assert!(c.stdout.contains("held 61"), "the job must have run to completion: {c:#?}");
        warnings += check_ration_lines(c);
    }
    eprintln!(
        "{} churn calls, {warnings} fail-open warnings, {} queued; observed {:?}",
        calls.len(),
        calls.iter().filter(|c| c.queued()).count(),
        rig.observed()
    );
    assert!(calls.len() >= 9, "the churn barely ran: {} calls", calls.len());
    assert!(warnings >= 1, "three crashes with a queued client should produce at least one fail-open warning");

    assert_quiesced(&rig, &[&held_needle(61)]);
    assert_history_ids_unique(&rig);
    let a = rig.agent("after");
    let c = a.bash("sleep 3.09; echo after", CLAUDE_TIMEOUT);
    assert_eq!((c.exit, c.stdout.trim()), (0, "after"), "{c:#?}");
    assert!(c.ration_lines().is_empty(), "the queue must not be wedged after the crashes: {c:#?}");
    a.end();
}

// ---------------------------------------------------------------------------
// 2. SIGSTOP (hung daemon) while a client is queued and others enter
// ---------------------------------------------------------------------------

/// With `max_jobs = 1`, one job runs and another waits in the queue when the
/// daemon is SIGSTOPped (hung). The queued client fails open within
/// `QUEUED_TIMEOUT` (20 s), a client entering while the daemon is hung fails
/// open within `FIRST_REPLY_TIMEOUT` (15 s), both commands run and keep their
/// exit codes, and the warning says why. After SIGCONT the daemon recovers
/// and the queue is not wedged by the abandoned requests.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn sigstopped_daemon_fails_open_within_timeouts_and_recovers() {
    let test = "sigstopped_daemon_fails_open_within_timeouts_and_recovers";
    let rig = Rig::new(test, "max_jobs = 1\n", &ONE_GIB_2G_SWAP);
    let holder = rig.agent("holder");
    let waiter = rig.agent("waiter");
    let newcomer = rig.agent("newcomer");
    let fast = rig.agent("fast");
    let pid = daemon_pid(&rig);

    thread::scope(|s| {
        let h_holder = s.spawn(|| holder.bash(&format!("{}; echo holder-done", hold(64, 6)), CLAUDE_TIMEOUT));
        assert!(
            wait_until(Duration::from_secs(5), || rig.snapshot()["status"]["running_jobs"] == 1),
            "holder never started: {}",
            rig.status()
        );
        let h_waiter = s.spawn(|| waiter.bash("sleep 3.11; echo waiter-done; exit 7", CLAUDE_TIMEOUT));
        assert!(
            wait_until(Duration::from_secs(5), || rig.snapshot()["status"]["queued_jobs"] == 1),
            "waiter never queued: {}",
            rig.status()
        );

        signal(pid, "STOP");
        let _cont = ContOnDrop(pid);
        let stopped_at = Instant::now();
        eprintln!("daemon {pid} SIGSTOPped");

        thread::sleep(Duration::from_secs(1));
        let h_new = s.spawn(|| newcomer.bash("sleep 3.12; echo newcomer-done", CLAUDE_TIMEOUT));
        let h_fast = s.spawn(|| fast.bash("ls", CLAUDE_TIMEOUT));

        let holder_call = h_holder.join().unwrap();
        let fast_call = h_fast.join().unwrap();
        let new_call = h_new.join().unwrap();
        let waiter_call = h_waiter.join().unwrap();
        let hung_for = stopped_at.elapsed();

        // The job that was already running is unaffected.
        assert_eq!(holder_call.exit, 0, "{holder_call:#?}");
        assert!(holder_call.stdout.contains("holder-done"), "{holder_call:#?}");
        assert_eq!(check_ration_lines(&holder_call), 0, "{holder_call:#?}");

        // Queued when the daemon hung: fails open after at most QUEUED_TIMEOUT.
        assert_eq!(waiter_call.exit, 7, "exit code must be preserved: {waiter_call:#?}");
        assert_eq!(waiter_call.stdout.trim(), "waiter-done", "{waiter_call:#?}");
        assert!(waiter_call.queued(), "{waiter_call:#?}");
        assert_eq!(check_ration_lines(&waiter_call), 1, "{waiter_call:#?}");
        assert!(waiter_call.stderr.contains("stopped responding"), "the warning should say why: {waiter_call:#?}");
        assert!(!waiter_call.timed_out);
        // It had queued before the stop; it can only wait QUEUED_TIMEOUT from
        // the last keepalive, then runs a 3 s command.
        assert!(
            hung_for < QUEUED_TIMEOUT + Duration::from_secs(9),
            "the queued client waited too long on a hung daemon: {hung_for:?}: {waiter_call:#?}"
        );

        // Entered while hung: fails open after FIRST_REPLY_TIMEOUT.
        for c in [&new_call, &fast_call] {
            assert_eq!(c.exit, 0, "{c:#?}");
            assert_eq!(check_ration_lines(c), 1, "{c:#?}");
            assert!(c.stderr.contains("stopped responding"), "{c:#?}");
            assert!(
                c.elapsed < FIRST_REPLY_TIMEOUT + Duration::from_secs(7),
                "entering against a hung daemon took {:?}: {c:#?}",
                c.elapsed
            );
            assert!(c.elapsed >= FIRST_REPLY_TIMEOUT - Duration::from_secs(1), "it should have waited for the daemon: {c:#?}");
        }
        assert_eq!(new_call.stdout.trim(), "newcomer-done");
        eprintln!(
            "holder {:?}, waiter {:?}, newcomer {:?}, fast {:?}",
            holder_call.elapsed, waiter_call.elapsed, new_call.elapsed, fast_call.elapsed
        );
    });

    signal(pid, "CONT");
    assert!(wait_until(Duration::from_secs(5), || online(&rig)), "daemon did not recover after SIGCONT");
    assert_eq!(daemon_pid(&rig), pid, "the same daemon should carry on");

    let after = rig.agent("after");
    let c = after.bash("sleep 3.13; cat /proc/self/cgroup", CLAUDE_TIMEOUT);
    assert_eq!(c.exit, 0, "{c:#?}");
    assert_eq!(check_ration_lines(&c), 0, "the recovered daemon must admit normally: {c:#?}");
    assert!(c.stdout.contains(&format!("/{}/job-", rig.slice)), "should be confined again: {c:#?}");
    assert!(c.elapsed < Duration::from_secs(12), "the queue is wedged by the abandoned requests: {c:#?}");
    for a in [&holder, &waiter, &newcomer, &fast, &after] {
        a.end();
    }
    assert_quiesced(&rig, &[&held_needle(64), "sleep 3.11", "sleep 3.12", "sleep 3.13"]);
}

// ---------------------------------------------------------------------------
// 3. Socket file deleted while the daemon runs
// ---------------------------------------------------------------------------

/// Someone deletes the socket file under a running daemon with two jobs in
/// flight. New commands are left alone (not rewritten, no warning, unchanged
/// exit code), the running jobs finish normally, and a replacement daemon
/// rebuilds them. When the orphaned old daemon is then stopped, it must not
/// take the replacement's socket with it.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn socket_deleted_under_running_daemon() {
    let test = "socket_deleted_under_running_daemon";
    let rig = Rig::new(test, "max_jobs = 2\n", &ONE_GIB_2G_SWAP);
    let alpha = rig.agent("alpha");
    let beta = rig.agent("beta");
    let gamma = rig.agent("gamma");
    let delta = rig.agent("delta");
    let mut orphan_bug = None;

    thread::scope(|s| {
        let ha = s.spawn(|| alpha.bash(&format!("{}; echo alpha-done", hold(65, 9)), CLAUDE_TIMEOUT));
        let hb = s.spawn(|| beta.bash("sleep 9.04; echo beta-done; exit 3", CLAUDE_TIMEOUT));
        assert!(
            wait_until(Duration::from_secs(5), || rig.snapshot()["status"]["running_jobs"] == 2),
            "jobs never started: {}",
            rig.status()
        );
        let old_pid = daemon_pid(&rig);
        fs::remove_file(&rig.socket).unwrap();

        // No socket: the hook leaves commands alone.
        let c = gamma.bash("sleep 3.05; echo gamma-done; exit 5", CLAUDE_TIMEOUT);
        assert!(!c.rewritten, "without a socket the hook must not rewrite: {c:#?}");
        assert_eq!((c.exit, c.stdout.trim()), (5, "gamma-done"), "{c:#?}");
        assert!(c.ration_lines().is_empty(), "{c:#?}");
        let st = rig.status();
        assert_eq!(st["daemon"]["online"], false, "{st}");
        assert_eq!(st["scopes"].as_array().map(|a| a.len()), Some(2), "status still lists the scopes: {st}");

        // A replacement daemon (e.g. `systemctl --user restart` or a manual
        // `ration daemon`) while the orphan still runs.
        rig.start_daemon();
        let new_pid = daemon_pid(&rig);
        assert_ne!(new_pid, old_pid);
        assert!(
            wait_until(Duration::from_secs(5), || scope_ids(&rig).is_subset(&running_ids(&rig.snapshot()))
                && running_ids(&rig.snapshot()).len() == 2),
            "the replacement daemon did not rebuild the running jobs: {}",
            rig.status()
        );

        // Stop the orphan. It must only remove the socket file it created.
        signal(old_pid, "TERM");
        assert!(wait_until(Duration::from_secs(5), || process_exited(old_pid)), "old daemon ignored SIGTERM");
        let socket_survived = rig.socket.exists();
        let reachable = online(&rig);
        if !(socket_survived && reachable) {
            orphan_bug = Some(format!(
                "stopping the orphaned daemon removed the replacement daemon's socket \
                 (socket exists: {socket_survived}, daemon reachable: {reachable}); \
                 the daemon unconditionally unlinks paths.socket on exit (daemon/mod.rs run())"
            ));
            // Restart so the rest of the scenario can still be checked.
            rig.stop_daemon();
            rig.start_daemon();
            assert!(wait_until(Duration::from_secs(5), || online(&rig)), "restart after the lost socket failed");
        }

        let c = delta.bash("sleep 3.06; cat /proc/self/cgroup", CLAUDE_TIMEOUT);
        assert_eq!(c.exit, 0, "{c:#?}");
        assert_eq!(check_ration_lines(&c), 0, "{c:#?}");
        assert!(c.stdout.contains(&format!("/{}/job-", rig.slice)), "should be confined again: {c:#?}");

        let a = ha.join().unwrap();
        let b = hb.join().unwrap();
        assert_eq!((a.exit, a.stdout.contains("alpha-done")), (0, true), "{a:#?}");
        assert_eq!((b.exit, b.stdout.trim()), (3, "beta-done"), "{b:#?}");
        assert_eq!(check_ration_lines(&a) + check_ration_lines(&b), 0);
    });
    for a in [&alpha, &beta, &gamma, &delta] {
        a.end();
    }
    assert_quiesced(&rig, &[&held_needle(65), "sleep 9.04", "sleep 3.05", "sleep 3.06"]);
    assert_history_ids_unique(&rig);
    if let Some(bug) = orphan_bug {
        panic!("{bug}");
    }
}

// ---------------------------------------------------------------------------
// 4. Protocol garbage flood
// ---------------------------------------------------------------------------

#[derive(Default, Debug)]
struct Flood {
    rounds: u64,
    error_replies: u64,
    missing_error_replies: Vec<String>,
    closed_as_expected: u64,
    not_closed: Vec<String>,
    rejected_enters: u64,
    pipelined_status: u64,
    half_open: usize,
}

/// One round of abuse against the socket. Lines the daemon can parse as
/// "a bad request" must be answered with an `error`; unreadable streams must
/// be dropped.
fn flood_round(rig: &Rig, f: &mut Flood, idle: &mut Vec<UnixStream>) {
    f.rounds += 1;
    let bad_lines: Vec<(&str, Vec<u8>)> = vec![
        ("not json", b"this is not json\n".to_vec()),
        ("array", b"[1,2,3]\n".to_vec()),
        ("missing proto", b"{\"type\":\"status\"}\n".to_vec()),
        ("proto string", b"{\"proto\":\"1\",\"type\":\"status\"}\n".to_vec()),
        ("unknown type", line(json!({"type": "launch_missiles"}))),
        ("kill unknown job", line(json!({"type": "kill", "id": 987_654_321u64}))),
        ("pause unknown job", line(json!({"type": "pause", "id": 987_654_322u64}))),
        ("negative pid", line(json!({"type": "enter", "lane": "job", "shell_pid": -5}))),
        ("pid overflow", line(json!({"type": "enter", "lane": "job", "shell_pid": 1u64 << 40}))),
        ("bad lane", line(json!({"type": "enter", "lane": "turbo", "shell_pid": 1}))),
        ("deep nesting", {
            let mut v = "[".repeat(5000).into_bytes();
            v.extend("]".repeat(5000).into_bytes());
            v.push(b'\n');
            v
        }),
        ("nul bytes", b"{\"proto\":1,\0\"type\":\"status\"}\n".to_vec()),
    ];
    for (what, bytes) in &bad_lines {
        let s = connect(rig);
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut w = s;
        let _ = w.write_all(bytes);
        match read_reply(&mut r) {
            Some(v) if v["type"] == "error" => f.error_replies += 1,
            other => f.missing_error_replies.push(format!("{what}: {other:?}")),
        }
    }

    // Unreadable streams: the daemon should drop them.
    let closing: Vec<(&str, Vec<u8>)> = vec![
        ("wrong proto version", b"{\"proto\":99,\"type\":\"status\"}\n".to_vec()),
        ("invalid utf-8", b"{\"proto\":1,\"type\":\"st\xff\xfeatus\"}\n".to_vec()),
        ("oversized line", vec![b'{'; (1 << 20) + 4096]),
    ];
    for (what, bytes) in &closing {
        let s = connect(rig);
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut w = s;
        let _ = w.write_all(bytes);
        if closed_by_daemon(&mut r) {
            f.closed_as_expected += 1;
        } else {
            f.not_closed.push(what.to_string());
        }
    }

    // An `enter` for a shell that is not our parent: rejected by the peer
    // check, never queued.
    {
        let s = connect(rig);
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut w = s;
        let _ = w.write_all(&line(json!({"type": "enter", "lane": "job", "shell_pid": 1, "session": "flood.fake"})));
        if read_reply(&mut r).is_some_and(|v| v["type"] == "rejected") {
            f.rejected_enters += 1;
        }
    }

    // 300 pipelined status requests in one write, answered in order.
    {
        let s = connect(rig);
        let mut r = BufReader::new(s.try_clone().unwrap());
        let mut w = s;
        let one = line(json!({"type": "status"}));
        let many: Vec<u8> = one.iter().copied().cycle().take(one.len() * 300).collect();
        let writer = thread::spawn(move || {
            let _ = w.write_all(&many);
            w
        });
        for _ in 0..300 {
            match read_reply(&mut r) {
                Some(v) if v["type"] == "status" => f.pipelined_status += 1,
                _ => break,
            }
        }
        let _ = writer.join();
    }

    // Connect-and-vanish, subscribe-and-vanish, half-written lines left open,
    // and a subscriber that never reads.
    drop(connect(rig));
    {
        let mut s = connect(rig);
        let _ = s.write_all(&line(json!({"type": "subscribe"})));
    }
    if idle.len() < 300 {
        for i in 0..50 {
            let mut s = connect(rig);
            match i % 3 {
                0 => {}
                1 => {
                    let _ = s.write_all(b"{\"proto\":1,\"ty");
                }
                _ => {
                    let _ = s.write_all(&line(json!({"type": "subscribe"})));
                }
            }
            idle.push(s);
        }
    }
    f.half_open = idle.len();
}

/// Real agents keep running 4-second jobs through a `max_jobs = 2` slice
/// while another thread floods the socket with malformed, oversized,
/// pipelined and half-open connections (300 of them left idle, a third of
/// them subscribers that never read). Every real job is admitted normally
/// with no fail-open warning, every parseable bad line is answered with an
/// error, unreadable streams are dropped, a bogus `enter` is rejected
/// instead of queued, and the daemon's memory and fds stay bounded.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn protocol_garbage_flood_does_not_disturb_real_jobs() {
    let test = "protocol_garbage_flood_does_not_disturb_real_jobs";
    let rig = Rig::new(test, "max_jobs = 2\n", &ONE_GIB_2G_SWAP);
    let pid = daemon_pid(&rig);
    let fds_before = fd_count(pid);
    let stop = AtomicBool::new(false);
    let mut flood = Flood::default();
    let mut idle = Vec::new();
    let mut status_latency = Duration::ZERO;

    let calls: Vec<Call> = thread::scope(|s| {
        let flooder = s.spawn(|| {
            while !stop.load(Ordering::SeqCst) {
                flood_round(&rig, &mut flood, &mut idle);
            }
        });
        let agents: Vec<_> = ["api", "web", "db"]
            .into_iter()
            .map(|name| {
                let rig = &rig;
                s.spawn(move || {
                    let a = rig.agent(name);
                    let v = vec![
                        a.bash(&hold(62, 4), CLAUDE_TIMEOUT),
                        a.bash("sleep 3.21; echo second; exit 4", CLAUDE_TIMEOUT),
                        a.bash(&hold(62, 3), CLAUDE_TIMEOUT),
                    ];
                    a.end();
                    v
                })
            })
            .collect();
        let calls: Vec<Call> = agents.into_iter().flat_map(|h| h.join().unwrap()).collect();
        for _ in 0..5 {
            let t = Instant::now();
            assert!(online(&rig), "status failed during the flood");
            status_latency = status_latency.max(t.elapsed());
        }
        stop.store(true, Ordering::SeqCst);
        flooder.join().unwrap();
        calls
    });
    let rss = vm_rss_kib(pid);
    let fds_flood = fd_count(pid);
    eprintln!(
        "flood: {flood:?}\ndaemon rss {rss} KiB, fds {fds_before} -> {fds_flood}, max status latency {status_latency:?}\nobserved {:?}",
        rig.observed()
    );

    for c in &calls {
        assert!(c.rewritten, "{c:#?}");
        assert_eq!(check_ration_lines(c), 0, "the flood must not make real jobs fail open: {c:#?}");
        assert!(!c.timed_out, "{c:#?}");
    }
    for c in calls.iter().filter(|c| c.original.starts_with("python3")) {
        assert_eq!(c.exit, 0, "{c:#?}");
        assert!(c.stdout.contains("held 62"), "{c:#?}");
    }
    for c in calls.iter().filter(|c| c.original.starts_with("sleep")) {
        assert_eq!((c.exit, c.stdout.trim()), (4, "second"), "{c:#?}");
    }
    assert!(calls.iter().any(|c| c.queued()), "three agents and two slots: someone should have queued");

    assert!(flood.rounds >= 2, "{flood:?}");
    assert!(flood.missing_error_replies.is_empty(), "bad requests must get an error reply: {:?}", flood.missing_error_replies);
    assert!(flood.not_closed.is_empty(), "unreadable streams should be dropped: {:?}", flood.not_closed);
    assert_eq!(flood.rejected_enters, flood.rounds, "a bogus enter must be rejected: {flood:?}");
    assert_eq!(flood.pipelined_status, 300 * flood.rounds, "pipelined requests must all be answered: {flood:?}");
    assert!(status_latency < Duration::from_secs(2), "status was slow during the flood: {status_latency:?}");
    assert!(rss < 256 * 1024, "daemon RSS grew to {rss} KiB under the flood");

    // Drop the idle connections: the daemon must release them.
    drop(idle);
    assert!(
        wait_until(Duration::from_secs(5), || fd_count(pid) <= fds_before + 10),
        "the daemon kept connections open after the peers left: {fds_before} -> {}",
        fd_count(pid)
    );
    assert_eq!(daemon_pid(&rig), pid, "the daemon must survive the flood");
    assert_quiesced(&rig, &[&held_needle(62), "sleep 3.21"]);
    let snap = rig.snapshot();
    assert!(
        find_job(&snap, "flood.fake").is_none() && snap["sessions"].as_array().is_none_or(|v| v.iter().all(|s| s["session_id"] != "flood.fake")),
        "garbage requests left records behind: {snap}"
    );
}

// ---------------------------------------------------------------------------
// 5. Many TUIs and status pollers during job churn
// ---------------------------------------------------------------------------

#[derive(Default, Debug)]
struct Tui {
    lines: u64,
    snapshots: u64,
    first_was_snapshot: bool,
    states: BTreeMap<u64, String>,
    peak_running: u64,
    bad_lines: Vec<String>,
}

impl Tui {
    fn apply(&mut self, v: &Value) {
        self.lines += 1;
        match v["type"].as_str() {
            Some("snapshot") => {
                if self.lines == 1 {
                    self.first_was_snapshot = true;
                }
                self.snapshots += 1;
                for k in ["queue", "running", "recent"] {
                    for j in v[k].as_array().into_iter().flatten() {
                        self.job(j);
                    }
                }
                self.peak_running = self.peak_running.max(v["status"]["running_jobs"].as_u64().unwrap_or(0));
            }
            Some("update") => match v["kind"].as_str() {
                Some("job") => self.job(&v["job"]),
                Some("status") => {
                    self.peak_running = self.peak_running.max(v["status"]["running_jobs"].as_u64().unwrap_or(0))
                }
                Some(_) => {}
                None => self.bad_lines.push(v.to_string()),
            },
            _ => self.bad_lines.push(v.to_string()),
        }
    }
    fn job(&mut self, j: &Value) {
        if let (Some(id), Some(state)) = (j["id"].as_u64(), j["state"].as_str()) {
            self.states.insert(id, state.to_string());
        }
    }
}

/// A raw subscriber, like the TUI. `slow` sleeps between reads.
fn run_tui(rig: &Rig, stop: &AtomicBool, slow: bool) -> Tui {
    let s = connect(rig);
    s.set_read_timeout(Some(Duration::from_millis(300))).unwrap();
    let mut w = s.try_clone().unwrap();
    w.write_all(&line(json!({"type": "subscribe"}))).unwrap();
    let mut r = BufReader::new(s);
    let mut t = Tui::default();
    let mut buf = Vec::new();
    // After `stop`, drain at full speed until the stream has been quiet for
    // a second (a slow reader has a backlog in its socket buffer).
    let mut last_data = Instant::now();
    let mut drain_deadline: Option<Instant> = None;
    loop {
        let draining = stop.load(Ordering::SeqCst);
        if draining && drain_deadline.is_none() {
            drain_deadline = Some(Instant::now() + Duration::from_secs(15));
        }
        if draining && (last_data.elapsed() > Duration::from_secs(1) || drain_deadline.is_some_and(|d| Instant::now() > d)) {
            break;
        }
        let res = r.read_until(b'\n', &mut buf);
        if matches!(res, Ok(n) if n > 0) {
            last_data = Instant::now();
        }
        match res {
            Ok(0) => {
                t.bad_lines.push("daemon closed the subscription".into());
                break;
            }
            Ok(_) if buf.ends_with(b"\n") => {
                match serde_json::from_slice::<Value>(&buf) {
                    Ok(v) => t.apply(&v),
                    Err(e) => t.bad_lines.push(format!("{e}: {}", String::from_utf8_lossy(&buf))),
                }
                buf.clear();
                if slow && !draining {
                    thread::sleep(Duration::from_millis(250));
                }
            }
            Ok(_) => {}
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut | ErrorKind::Interrupted) => {}
            Err(e) => {
                t.bad_lines.push(format!("read error: {e}"));
                break;
            }
        }
    }
    t
}

/// Eight subscribers (two of them slow readers) and three `ration status
/// --json` pollers watch four agents churn through a mix of 3-second jobs
/// and instant commands. Every status call answers quickly and online, and
/// every subscriber ends up seeing every finished job in a terminal state,
/// with `running_jobs` never above `max_jobs`.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn many_tuis_and_status_pollers_during_churn() {
    let test = "many_tuis_and_status_pollers_during_churn";
    let rig = Rig::new(test, "max_jobs = 3\n", &ONE_GIB_2G_SWAP);
    let stop = AtomicBool::new(false);
    let poll_stats = Mutex::new((0u64, 0u64, Duration::ZERO)); // (calls, offline, max latency)

    let (tuis, calls) = thread::scope(|s| {
        let tuis: Vec<_> = (0..8).map(|i| {
            let (rig, stop) = (&rig, &stop);
            s.spawn(move || run_tui(rig, stop, i >= 6))
        }).collect();
        for _ in 0..3 {
            let (rig, stop, poll_stats) = (&rig, &stop, &poll_stats);
            s.spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let t = Instant::now();
                    let up = online(rig);
                    let dt = t.elapsed();
                    let mut p = poll_stats.lock().unwrap();
                    p.0 += 1;
                    p.1 += u64::from(!up);
                    p.2 = p.2.max(dt);
                    drop(p);
                    thread::sleep(Duration::from_millis(50));
                }
            });
        }
        thread::sleep(Duration::from_millis(500));
        let agents: Vec<_> = ["ui", "core", "docs", "ci"]
            .into_iter()
            .map(|name| {
                let rig = &rig;
                s.spawn(move || {
                    let a = rig.agent(name);
                    let v = vec![
                        a.bash(&hold(63, 3), CLAUDE_TIMEOUT),
                        a.bash("echo quick", CLAUDE_TIMEOUT),
                        a.bash("sleep 3.31; echo slept", CLAUDE_TIMEOUT),
                        a.bash("true", CLAUDE_TIMEOUT),
                        a.bash("false || true; ls", CLAUDE_TIMEOUT),
                        a.bash(&hold(63, 3), CLAUDE_TIMEOUT),
                    ];
                    a.end();
                    v
                })
            })
            .collect();
        let calls: Vec<Call> = agents.into_iter().flat_map(|h| h.join().unwrap()).collect();
        // Let the last job records reach the subscribers.
        thread::sleep(Duration::from_millis(1500));
        stop.store(true, Ordering::SeqCst);
        let tuis: Vec<Tui> = tuis.into_iter().map(|h| h.join().unwrap()).collect();
        (tuis, calls)
    });
    let (polls, offline, max_latency) = *poll_stats.lock().unwrap();
    eprintln!("status polls {polls}, offline {offline}, max latency {max_latency:?}; observed {:?}", rig.observed());
    for (i, t) in tuis.iter().enumerate() {
        eprintln!("tui {i}: {} lines, {} snapshots, {} jobs, peak running {}", t.lines, t.snapshots, t.states.len(), t.peak_running);
    }

    for c in &calls {
        assert!(c.rewritten, "{c:#?}");
        assert_eq!(c.exit, 0, "{c:#?}");
        assert_eq!(check_ration_lines(c), 0, "watchers must not make jobs fail open: {c:#?}");
    }
    assert!(polls >= 20, "pollers barely ran: {polls}");
    assert_eq!(offline, 0, "status must answer during churn");
    assert!(max_latency < Duration::from_secs(2), "status took {max_latency:?}");

    let hist = rig.history();
    let finished: Vec<u64> = hist.iter().filter_map(|j| j["id"].as_u64()).collect();
    assert!(finished.len() >= 8, "history should hold the churned jobs: {hist:?}");
    for (i, t) in tuis.iter().enumerate() {
        assert!(t.first_was_snapshot, "tui {i}: the first message must be a snapshot: {t:?}");
        assert!(t.bad_lines.is_empty(), "tui {i}: bad stream: {:?}", t.bad_lines);
        assert!(t.peak_running <= 3, "tui {i}: running_jobs above max_jobs: {t:?}");
        let stale: Vec<_> = finished
            .iter()
            .filter(|id| !matches!(t.states.get(id).map(String::as_str), Some("finished" | "killed" | "cancelled")))
            .map(|id| (id, t.states.get(id)))
            .collect();
        assert!(stale.is_empty(), "tui {i} never saw these jobs finish (id, last state): {stale:?}");
    }
    assert_quiesced(&rig, &[&held_needle(63), "sleep 3.31"]);
}

// ---------------------------------------------------------------------------
// 6. Hooks fed garbage
// ---------------------------------------------------------------------------

/// Run `ration hook <event>` with `input` on stdin (None = /dev/null).
/// Returns (exit code, stdout, stderr, elapsed).
fn run_hook(rig: &Rig, event: &str, input: Option<Vec<u8>>) -> (i32, String, String, Duration) {
    let start = Instant::now();
    let mut child = KillOnDrop(
        rig.command(BIN)
            .args(["hook", event])
            .stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn hook"),
    );
    let writer = input.map(|bytes| {
        let mut stdin = child.0.stdin.take().unwrap();
        // The hook may stop reading early (input cap): ignore EPIPE.
        thread::spawn(move || {
            let _ = stdin.write_all(&bytes);
        })
    });
    let mut out = String::new();
    let mut err = String::new();
    let mut so = child.0.stdout.take().unwrap();
    let mut se = child.0.stderr.take().unwrap();
    let eh = thread::spawn(move || {
        let mut e = String::new();
        let _ = se.read_to_string(&mut e);
        e
    });
    let _ = so.read_to_string(&mut out);
    err.push_str(&eh.join().unwrap());
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(s) = child.0.try_wait().unwrap() {
            break s;
        }
        assert!(Instant::now() < deadline, "hook {event} hung");
        thread::sleep(Duration::from_millis(10));
    };
    if let Some(w) = writer {
        let _ = w.join();
    }
    (status.code().unwrap_or(-1), out, err, start.elapsed())
}

/// Every hook, fed every kind of garbage on stdin (empty, binary, invalid
/// UTF-8, truncated, deeply nested, 20 MiB, wrong JSON types), exits 0 and
/// prints nothing on stdout or stderr, quickly, while real jobs run. Then,
/// with the daemon SIGSTOPped, well-formed hook calls stay bounded by the
/// 200 ms client timeouts and still exit 0.
#[test]
#[ignore = "stress test: needs a systemd user session; run with --ignored --test-threads=1"]
fn hooks_with_garbage_stdin_exit_zero_and_stay_silent() {
    let test = "hooks_with_garbage_stdin_exit_zero_and_stay_silent";
    let rig = Rig::new(test, "max_jobs = 2\n", &ONE_GIB_2G_SWAP);
    let events = ["session-start", "pre-tool-use", "post-tool-use", "post-tool-use-failure", "session-end"];

    let mut noise = Vec::with_capacity(4096);
    let mut x: u32 = 0x9e37_79b9;
    for _ in 0..4096 {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        noise.push((x & 0xff) as u8);
    }
    let mut nested = "[".repeat(100_000).into_bytes();
    nested.extend("]".repeat(100_000).into_bytes());
    let mut huge = b"{\"tool_name\":\"Bash\",\"tool_input\":{\"command\":\"".to_vec();
    huge.extend(std::iter::repeat_n(b'a', 20 << 20));
    huge.extend(b"\"}}");

    // Inputs that are not a usable hook payload: nothing may be printed.
    let garbage: Vec<(&str, Option<Vec<u8>>)> = vec![
        ("stdin /dev/null", None),
        ("empty", Some(Vec::new())),
        ("whitespace", Some(b"  \n\t \n".to_vec())),
        ("null", Some(b"null".to_vec())),
        ("number", Some(b"42".to_vec())),
        ("string", Some(b"\"PreToolUse\"".to_vec())),
        ("array", Some(b"[{\"tool_name\":\"Bash\"}]".to_vec())),
        ("truncated", Some(b"{\"hook_event_name\":\"PreToolUse\",\"tool_name\":\"Bash\",\"tool_input\":{\"command\":\"ls".to_vec())),
        ("binary noise", Some(noise)),
        ("invalid utf-8", Some(b"{\"session_id\":\"\xff\xfe\",\"tool_input\":{\"command\":\"\xc3\x28\"}}".to_vec())),
        ("nul bytes", Some(b"\0\0\0{}\0".to_vec())),
        ("deep nesting", Some(nested)),
        ("20 MiB command (over the input cap)", Some(huge)),
        ("tool_input is a string", Some(br#"{"hook_event_name":"PreToolUse","tool_name":"Bash","tool_input":"sleep 3"}"#.to_vec())),
        ("command is a number", Some(br#"{"tool_name":"Bash","tool_input":{"command":42}}"#.to_vec())),
        ("command is null", Some(br#"{"tool_name":"Bash","tool_input":{"command":null}}"#.to_vec())),
        ("command is empty", Some(br#"{"tool_name":"Bash","tool_input":{"command":"   "}}"#.to_vec())),
        ("not Bash", Some(br#"{"tool_name":"Read","tool_input":{"command":"sleep 3","file_path":"/etc/passwd"}}"#.to_vec())),
        ("tool_name is a number", Some(br#"{"tool_name":7,"tool_input":{"command":"sleep 3"}}"#.to_vec())),
        ("session_id object, no tool", Some(br#"{"session_id":{"a":1},"cwd":[],"source":5,"reason":null}"#.to_vec())),
        ("empty object", Some(b"{}".to_vec())),
    ];

    let results = thread::scope(|s| {
        // Visible background load while the hooks are hammered.
        let load: Vec<_> = ["busy1", "busy2"]
            .into_iter()
            .map(|n| {
                let rig = &rig;
                s.spawn(move || {
                    let a = rig.agent(n);
                    let v = vec![a.bash(&hold(66, 4), CLAUDE_TIMEOUT), a.bash("sleep 3.41; echo ok", CLAUDE_TIMEOUT)];
                    a.end();
                    v
                })
            })
            .collect();
        let mut failures = Vec::new();
        let mut slowest = Duration::ZERO;
        for _ in 0..2 {
            for ev in events {
                for (what, input) in &garbage {
                    let (code, out, err, dt) = run_hook(&rig, ev, input.clone());
                    slowest = slowest.max(dt);
                    if code != 0 || !out.is_empty() || !err.is_empty() || dt > Duration::from_secs(3) {
                        failures.push(format!(
                            "{ev} <- {what}: exit {code}, {dt:?}, stdout {:?}, stderr {:?}",
                            out.chars().take(300).collect::<String>(),
                            err.chars().take(300).collect::<String>()
                        ));
                    }
                }
            }
        }
        let load: Vec<Call> = load.into_iter().flat_map(|h| h.join().unwrap()).collect();
        (failures, slowest, load)
    });
    let (failures, slowest, load) = results;
    eprintln!("garbage hook calls: {} failures, slowest {slowest:?}", failures.len());
    assert!(failures.is_empty(), "hooks must exit 0 and print nothing on garbage input:\n{}", failures.join("\n"));
    for c in &load {
        assert_eq!(c.exit, 0, "{c:#?}");
        assert_eq!(check_ration_lines(c), 0, "{c:#?}");
    }

    // Well-formed hook calls against a hung daemon: bounded and exit 0.
    let pid = daemon_pid(&rig);
    let a = rig.agent("hung");
    signal(pid, "STOP");
    let cont = ContOnDrop(pid);
    let ghost = format!("{test}.ghost");
    let cwd = rig.dir.join("work");
    let cases = [
        ("session-start", json!({"hook_event_name": "SessionStart", "session_id": ghost, "cwd": cwd, "source": "startup"})),
        ("pre-tool-use", json!({"hook_event_name": "PreToolUse", "session_id": ghost, "cwd": cwd, "tool_name": "Bash",
            "tool_use_id": "toolu_ghost", "tool_input": {"command": "sleep 3", "description": "d"}})),
        ("post-tool-use", json!({"hook_event_name": "PostToolUse", "session_id": ghost, "cwd": cwd, "tool_name": "Bash",
            "tool_use_id": "toolu_ghost", "tool_input": {"command": "sleep 3"}, "tool_response": {}})),
        ("post-tool-use-failure", json!({"hook_event_name": "PostToolUseFailure", "session_id": ghost, "cwd": cwd,
            "tool_name": "Bash", "tool_use_id": "toolu_ghost", "tool_input": {"command": "sleep 3"}, "error": "x"})),
        ("session-end", json!({"hook_event_name": "SessionEnd", "session_id": ghost, "cwd": cwd, "reason": "other"})),
    ];
    for (ev, input) in &cases {
        let (code, out, err, dt) = run_hook(&rig, ev, Some(input.to_string().into_bytes()));
        eprintln!("{ev} against a hung daemon: {dt:?}");
        assert_eq!(code, 0, "{ev}: {err}");
        assert!(err.is_empty(), "{ev} printed to stderr: {err}");
        assert!(dt < Duration::from_millis(2500), "{ev} took {dt:?} against a hung daemon");
        if *ev == "pre-tool-use" {
            let v: Value = serde_json::from_str(&out).unwrap_or_else(|e| panic!("pre-tool-use output not JSON ({e}): {out}"));
            let cmd = v["hookSpecificOutput"]["updatedInput"]["command"].as_str().unwrap_or_default();
            assert!(cmd.starts_with("ration enter ") && cmd.ends_with("; sleep 3"), "{v}");
            assert!(v["hookSpecificOutput"].get("permissionDecision").is_none(), "{v}");
        } else {
            assert!(out.is_empty(), "{ev} printed {out:?} against a hung daemon");
        }
    }
    drop(cont);
    assert!(wait_until(Duration::from_secs(5), || online(&rig)), "daemon did not recover");
    let c = a.bash("sleep 3.42; echo recovered", CLAUDE_TIMEOUT);
    assert_eq!((c.exit, c.stdout.trim()), (0, "recovered"), "{c:#?}");
    assert_eq!(check_ration_lines(&c), 0, "{c:#?}");
    a.end();
    assert_quiesced(&rig, &[&held_needle(66), "sleep 3.41", "sleep 3.42"]);
}
