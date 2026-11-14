//! Functional tests: simulated Claude Code agents against a real daemon and a
//! real, small systemd slice (harness in `common/mod.rs`).
//!
//! Each simulated agent does what Claude Code does for one Bash tool call:
//! pipe the PreToolUse JSON into `ration hook pre-tool-use`, run the rewritten
//! command in a fresh `bash -c` (its own process group, killed on timeout the
//! way Claude Code does), then pipe the PostToolUse JSON into
//! `ration hook post-tool-use` and keep any `additionalContext`.
//!
//! Requirements: a systemd user session with the `memory`, `cpu` and `pids`
//! controllers delegated, and `python3`. Every test creates its own slice
//! (`rationft<pid><n>.slice`) capped at 1 GiB and stops it afterwards; nothing
//! touches the live ration setup or Claude Code settings.
//!
//! They are `#[ignore]`d by default. Run them one at a time:
//!
//! ```sh
//! cargo test -p ration --test functional -- --ignored --test-threads=1
//! ```

mod common;

use std::os::unix::process::CommandExt;
use std::process::Stdio;
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use common::*;
use serde_json::json;

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Three agents each run two 300 MiB jobs with an `ls` between them, against
/// a 1 GiB slice and `max_jobs = 2`. Jobs queue instead of piling up, never
/// more than two run at once, memory stays under the limit, and everything
/// succeeds.
#[test]
#[ignore = "needs a systemd user session; run with --ignored --test-threads=1"]
fn agents_share_a_one_gib_slice_and_queue() {
    let rig = Rig::new("agents_share_a_one_gib_slice_and_queue", "max_jobs = 2\ncpus = \"0-3\"\n", &ONE_GIB);
    let calls: Vec<Call> = thread::scope(|s| {
        let handles: Vec<_> = ["a1", "a2", "a3"]
            .into_iter()
            .map(|name| {
                let rig = &rig;
                s.spawn(move || {
                    let a = rig.agent(name);
                    let mut v = vec![a.bash(&hold(300, 3), CLAUDE_TIMEOUT)];
                    v.push(a.bash("ls", CLAUDE_TIMEOUT));
                    v.push(a.bash(&hold(300, 3), CLAUDE_TIMEOUT));
                    v.push(a.bash("nproc; cat /proc/self/cgroup", CLAUDE_TIMEOUT));
                    a.end();
                    v
                })
            })
            .collect();
        handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
    });
    let obs = rig.observed();
    eprintln!("observed: {obs:?}");

    for c in &calls {
        assert!(c.rewritten, "every call should be rewritten: {c:?}");
        assert_eq!(c.exit, 0, "{c:?}");
        assert!(!c.timed_out, "{c:?}");
    }
    let jobs: Vec<&Call> = calls.iter().filter(|c| c.original.starts_with("python3")).collect();
    assert_eq!(jobs.len(), 6);
    assert!(jobs.iter().all(|c| c.stdout.contains("held 300")), "every job should get its memory");
    assert!(jobs.iter().any(|c| c.queued()), "with 3 agents and max_jobs=2 someone must queue");
    for c in jobs.iter().filter(|c| c.queued()) {
        assert!(c.stderr.contains("ration: admitted after"), "a queued job says when it starts: {c:?}");
    }

    // The `nproc; cat /proc/self/cgroup` call ran inside a job scope in our
    // slice with the configured CPUs.
    for c in calls.iter().filter(|c| c.original.starts_with("nproc")) {
        let mut lines = c.stdout.lines();
        assert_eq!(lines.next(), Some("4"), "nproc should follow cpus = \"0-3\": {c:?}");
        let cg = lines.next().unwrap_or_default();
        assert!(cg.contains(&format!("/{}/job-", rig.slice)), "not in a job scope: {cg}");
    }

    assert!(obs.status_samples > 5, "sampler barely reached the daemon: {obs:?}");
    assert!(obs.peak_queued >= 1, "the sampler should have seen a queued job: {obs:?}");
    assert!(obs.peak_memory <= GIB, "slice exceeded 1 GiB: {obs:?}");
    assert!(obs.peak_running_jobs <= 2, "max_jobs = 2 was exceeded: {obs:?}");
}

/// While the only job slot is taken and another job waits, fast-lane commands
/// (`ls`, `pwd`) still start immediately.
#[test]
#[ignore = "needs a systemd user session; run with --ignored --test-threads=1"]
fn fast_lane_is_not_blocked_by_a_full_queue() {
    let rig = Rig::new("fast_lane_is_not_blocked_by_a_full_queue", "max_jobs = 1\n", &ONE_GIB);
    thread::scope(|s| {
        let rig = &rig;
        let first = s.spawn(move || rig.agent("busy").bash("sleep 4", CLAUDE_TIMEOUT));
        thread::sleep(Duration::from_millis(700));
        let second = s.spawn(move || rig.agent("waiting").bash("sleep 1", CLAUDE_TIMEOUT));
        thread::sleep(Duration::from_millis(700));

        let fast = rig.agent("fast");
        for cmd in ["ls", "pwd", "git status"] {
            let c = fast.bash(cmd, CLAUDE_TIMEOUT);
            assert!(c.rewritten);
            assert!(!c.queued(), "fast lane must not queue: {c:?}");
            assert!(c.elapsed < Duration::from_secs(2), "fast lane took {:?}: {c:?}", c.elapsed);
        }

        let first = first.join().unwrap();
        let second = second.join().unwrap();
        assert!(!first.queued(), "{first:?}");
        assert!(second.queued(), "the second job must wait for the only slot: {second:?}");
        assert!(second.stderr.contains("ration: admitted after"), "{second:?}");
        assert_eq!((first.exit, second.exit), (0, 0));
    });
}

/// A job that tries to use more than the whole slice is OOM-killed quickly,
/// Claude is told why, and the other agents' jobs are not held up behind it.
#[test]
#[ignore = "needs a systemd user session; run with --ignored --test-threads=1"]
fn leaking_job_is_oom_killed_quickly_and_reported() {
    let rig = Rig::new("leaking_job_is_oom_killed_quickly_and_reported", "max_jobs = 2\n", &ONE_GIB);
    let (leak, others) = thread::scope(|s| {
        let rig = &rig;
        let leak = s.spawn(move || {
            let a = rig.agent("leak");
            let c = a.bash(&hold(1400, 5), CLAUDE_TIMEOUT);
            a.end();
            c
        });
        let others: Vec<_> = ["ok1", "ok2"]
            .into_iter()
            .map(|n| {
                s.spawn(move || {
                    thread::sleep(Duration::from_millis(300));
                    let a = rig.agent(n);
                    let v = vec![a.bash(&hold(250, 2), CLAUDE_TIMEOUT), a.bash(&hold(250, 2), CLAUDE_TIMEOUT)];
                    a.end();
                    v
                })
            })
            .collect();
        (leak.join().unwrap(), others.into_iter().flat_map(|h| h.join().unwrap()).collect::<Vec<_>>())
    });
    eprintln!("leak: {leak:?}");
    let obs = rig.observed();
    eprintln!("observed: {obs:?}");

    assert!(!leak.timed_out, "the leak must die by itself, not by Claude's timeout: {leak:?}");
    assert_ne!(leak.exit, 0, "{leak:?}");
    assert!(!leak.stdout.contains("held 1400"), "{leak:?}");
    assert!(leak.elapsed < Duration::from_secs(30), "the leak took {:?} to die", leak.elapsed);
    let ctx = leak.context.as_deref().unwrap_or_default();
    assert!(ctx.contains("OOM-killed"), "Claude must be told the job was OOM-killed, got: {ctx:?}");

    for c in &others {
        // A neighbour may legitimately be caught by the same OOM; it must not
        // be stalled, though.
        assert!(c.elapsed < Duration::from_secs(30), "a neighbour was stalled {:?}: {c:?}", c.elapsed);
        assert!(!c.timed_out, "{c:?}");
    }
    assert!(others.iter().filter(|c| c.exit == 0).count() >= 3, "most neighbour jobs should succeed: {others:?}");
    assert!(obs.peak_memory <= GIB, "{obs:?}");

    let hist = rig.history();
    assert!(
        hist.iter().any(|j| j["limits"]["oom_kill"].as_u64().unwrap_or(0) > 0),
        "the daemon should record the OOM kill in its history"
    );
}

/// If the daemon crashes, running jobs keep running, new commands run
/// unconfined with exactly one warning, and a restarted daemon picks the
/// surviving job back up.
#[test]
#[ignore = "needs a systemd user session; run with --ignored --test-threads=1"]
fn daemon_crash_fails_open_and_restart_recovers_running_jobs() {
    let rig = Rig::new("daemon_crash_fails_open_and_restart_recovers_running_jobs", "max_jobs = 2\n", &ONE_GIB);
    let a = rig.agent("crash");
    // A job that is still running when the daemon dies.
    let survivor = KillOnDrop(rig
        .command("bash")
        .arg("-c")
        .arg("ration enter --session ft-crash --lane job; sleep 6; echo survived")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0)
        .spawn()
        .unwrap());
    assert!(
        wait_until(Duration::from_secs(5), || rig.snapshot()["running"]
            .as_array()
            .is_some_and(|r| !r.is_empty())),
        "the job never started"
    );

    rig.crash_daemon();
    assert!(rig.socket.exists(), "a crash leaves the socket file behind");

    let c = a.bash("echo unconfined", CLAUDE_TIMEOUT);
    assert_eq!(c.exit, 0, "{c:?}");
    assert_eq!(c.stdout.trim(), "unconfined");
    assert_eq!(c.ration_lines().len(), 1, "exactly one warning when the daemon is down: {c:?}");

    rig.start_daemon();
    assert!(
        wait_until(Duration::from_secs(5), || rig.snapshot()["running"]
            .as_array()
            .is_some_and(|r| !r.is_empty())),
        "the restarted daemon should rebuild the running job: {}",
        rig.status()
    );

    let mut survivor = survivor;
    let mut out = String::new();
    std::io::Read::read_to_string(&mut survivor.0.stdout.take().unwrap(), &mut out).unwrap();
    assert!(survivor.0.wait().unwrap().success());
    assert_eq!(out.trim(), "survived");

    let after = a.bash("echo confined-again", CLAUDE_TIMEOUT);
    assert_eq!(after.exit, 0);
    assert!(after.ration_lines().is_empty(), "no warnings once the daemon is back: {after:?}");
}

/// Ending a session stops what it left behind: a `run_in_background` service
/// and a process a foreground job detached.
#[test]
#[ignore = "needs a systemd user session; run with --ignored --test-threads=1"]
fn session_end_cleans_up_leftovers() {
    let rig = Rig::new("session_end_cleans_up_leftovers", "max_jobs = 2\n", &ONE_GIB);
    let a = rig.agent("cleanup");
    a.bash_background("sleep 3017");
    let c = a.bash("setsid sleep 3019 > /dev/null 2>&1 & echo started", CLAUDE_TIMEOUT);
    assert_eq!(c.exit, 0, "{c:?}");
    assert!(
        wait_until(Duration::from_secs(5), || !pids_matching("sleep 3017").is_empty()
            && !pids_matching("sleep 3019").is_empty()),
        "leftovers did not start"
    );

    // The foreground job's shell has exited: its slot must be free even
    // though its scope still holds the detached sleep.
    assert!(
        wait_until(Duration::from_secs(5), || rig.snapshot()["status"]["running_jobs"] == 0),
        "a lingering job must not hold a slot: {}",
        rig.status()
    );

    a.end();
    assert!(
        wait_until(Duration::from_secs(5), || pids_matching("sleep 3017").is_empty()
            && pids_matching("sleep 3019").is_empty()),
        "session end should stop the session's leftovers: 3017={:?} 3019={:?}",
        pids_matching("sleep 3017"),
        pids_matching("sleep 3019")
    );
}

/// A Claude Code process that dies without SessionEnd still gets its
/// leftovers cleaned up.
#[test]
#[ignore = "needs a systemd user session; run with --ignored --test-threads=1"]
fn dead_claude_process_gets_cleaned_up() {
    let rig = Rig::new("dead_claude_process_gets_cleaned_up", "max_jobs = 2\n", &ONE_GIB);
    // A stand-in for the Claude Code process: it runs the session-start hook
    // as its child (so the hook records it as claude_pid), then idles.
    let session = "ft-orphan";
    let start = json!({"hook_event_name": "SessionStart", "session_id": session, "cwd": rig.dir.join("work"), "source": "startup"});
    let py = format!(
        "import subprocess, time; subprocess.run([{BIN:?}, 'hook', 'session-start'], input={:?}.encode()); time.sleep(600)",
        start.to_string()
    );
    let mut claude = KillOnDrop(rig.command("python3").args(["-c", &py]).stdin(Stdio::null()).spawn().unwrap());
    assert!(
        wait_until(Duration::from_secs(5), || rig.snapshot()["sessions"]
            .as_array()
            .is_some_and(|s| s.iter().any(|x| x["session_id"] == session))),
        "session never registered: {}",
        rig.status()
    );

    let a = Agent { rig: &rig, session: session.into(), background: Mutex::new(Vec::new()) };
    a.bash_background("sleep 3023");
    assert!(wait_until(Duration::from_secs(5), || !pids_matching("sleep 3023").is_empty()));

    let _ = claude.0.kill();
    let _ = claude.0.wait();
    assert!(
        wait_until(Duration::from_secs(10), || pids_matching("sleep 3023").is_empty()),
        "leftovers of a dead Claude process should be stopped"
    );
}
