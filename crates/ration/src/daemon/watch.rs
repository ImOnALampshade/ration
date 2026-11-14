//! Per-scope watching (DESIGN.md §A1 "Limit reporting").
//!
//! Uses [`ration_cgroup::EventWatcher`] (inotify on `memory.events` and
//! `cgroup.events`) plus a poll fallback. Records `oom_kill`, `oom`, `max`,
//! `high` and `cpu.stat nr_throttled` into [`ration_proto::LimitEvents`]
//! before the scope disappears, marks the job finished and frees its slot on
//! `populated 0`, and wakes pending [`ration_proto::Request::QueryJob`]
//! waiters (through the shared `finished` broadcast).
//!
//! It also checks that each job's adopted shell is still alive. When the
//! shell has exited but processes it left behind (a Gradle daemon, an
//! sccache server, `cmd &`) keep the scope populated, the job becomes
//! *lingering*: it stops holding a `max_jobs` slot but is still watched and
//! cleaned up at session end.
//!
//! The watcher is only a latency optimisation: every trigger (inotify event,
//! overflow, explicit nudge, poll tick) re-reads every watched scope. If
//! inotify is unavailable the poll interval shortens.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ration_cgroup::{EventWatcher, WatchEvent};
use tokio::sync::mpsc::UnboundedReceiver;

use super::state::{Counters, Observation, WatchedScope};
use super::{now_ms, Shared};

/// Poll interval when inotify works (safety net only).
const POLL_WITH_INOTIFY: Duration = Duration::from_secs(2);
/// Poll interval without inotify.
const POLL_WITHOUT_INOTIFY: Duration = Duration::from_millis(250);

/// Read one scope's state.
pub fn observe_scope(w: &WatchedScope) -> Observation {
    match ration_cgroup::read_stats(&w.dir) {
        // `read_stats` tolerates unreadable files, so a scope that systemd
        // removed part way through the read comes back with zeroed counters
        // (an OOM kill it recorded would be lost). If the directory is gone
        // now, the reading may be torn: report the scope as gone and let the
        // slice's counter account for any kill (`Core::observe_round`).
        Ok(_) if !w.dir.is_dir() => Observation::Gone,
        Ok(s) => Observation::Sample {
            counters: Counters::from_stats(&s),
            populated: s.populated,
            peak: s.memory_peak.unwrap_or(0).max(s.memory_current),
            shell_alive: w.shell.map(|(pid, start)| shell_alive(pid, start, &w.unit)),
        },
        Err(_) => Observation::Gone,
    }
}

/// Whether `pid` is still the adopted shell: not a zombie, the same start
/// time (when known, to rule out pid reuse), and still in `unit`'s cgroup.
pub fn shell_alive(pid: u32, start: Option<u64>, unit: &str) -> bool {
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else { return false };
    let Some(rest) = stat.rfind(')').map(|i| &stat[i + 1..]) else { return false };
    let mut fields = rest.split_whitespace();
    if matches!(fields.next(), Some("Z" | "X" | "x")) {
        return false;
    }
    if let Some(start) = start {
        if super::sessions::parse_stat_start_time(&stat) != Some(start) {
            return false;
        }
    }
    let Ok(cg) = std::fs::read_to_string(format!("/proc/{pid}/cgroup")) else { return false };
    in_unit(&cg, unit)
}

/// Whether a `/proc/<pid>/cgroup` text places the process in `unit`.
fn in_unit(proc_cgroup: &str, unit: &str) -> bool {
    let suffix = format!("/{unit}");
    proc_cgroup.lines().any(|l| l.trim_end().ends_with(&suffix))
}

/// Read the slice's limit counters.
pub fn slice_counters(slice_dir: Option<&Path>) -> Option<Counters> {
    ration_cgroup::read_stats(slice_dir?).ok().map(|s| Counters::from_stats(&s))
}

/// Re-read every watched scope and apply the results. Returns the scopes
/// that finished (to unwatch).
pub fn poll_all(shared: &Shared) -> Vec<PathBuf> {
    let watched = shared.with_core(|c| c.watched());
    if watched.is_empty() {
        return Vec::new();
    }
    let readings: Vec<_> = watched.into_iter().map(|w| (w.id, observe_scope(&w), w.dir)).collect();
    // Read the slice *after* the scopes: a kill whose scope vanished before
    // its reading is then always in the slice's counter (see
    // `Core::observe_round`).
    let slice = shared.slice_dir.as_deref().and_then(|d| ration_cgroup::read_stats(d).ok());
    let slice_now = slice.as_ref().map(Counters::from_stats);
    let slice_high = slice.as_ref().and_then(|s| s.memory_high);
    let now = now_ms();
    let dirs: std::collections::HashMap<_, _> = readings.iter().map(|(id, _, dir)| (*id, dir.clone())).collect();
    let mut done = Vec::new();
    let any = shared.with_core(|c| {
        c.set_slice_memory_high(slice_high);
        let results = c.observe_round(readings.into_iter().map(|(id, obs, _)| (id, obs)).collect(), slice_now, now);
        let mut any = false;
        for (id, r) in results {
            any |= r.frees_slot();
            if r == super::state::Observed::Finished {
                if let Some(dir) = dirs.get(&id) {
                    done.push(dir.clone());
                }
            }
        }
        any
    });
    if any {
        shared.kick_admission.notify_one();
    }
    done
}

enum Trigger {
    Event(Option<anyhow::Result<WatchEvent>>),
    NewScope(Option<PathBuf>),
    Tick,
}

/// The watcher task: runs until the daemon exits.
pub async fn run(shared: Arc<Shared>, mut new_scopes: UnboundedReceiver<PathBuf>) {
    let mut watcher = EventWatcher::new().ok();
    loop {
        let interval = if watcher.is_some() { POLL_WITH_INOTIFY } else { POLL_WITHOUT_INOTIFY };
        let event = async {
            match watcher.as_mut() {
                Some(w) => Some(w.next().await),
                None => std::future::pending().await,
            }
        };
        // Handle results after the select so the event future's borrow of
        // `watcher` has ended.
        let trigger = tokio::select! {
            ev = event => Trigger::Event(ev),
            dir = new_scopes.recv() => Trigger::NewScope(dir),
            _ = shared.nudge_watch.notified() => Trigger::Tick,
            _ = tokio::time::sleep(interval) => Trigger::Tick,
        };
        match trigger {
            Trigger::Event(Some(Ok(_))) | Trigger::Tick => {}
            // A broken watcher: fall back to polling only.
            Trigger::Event(Some(Err(_)) | None) => watcher = None,
            Trigger::NewScope(None) => return,
            Trigger::NewScope(Some(dir)) => {
                // A failure (scope already gone, inotify trouble) is covered
                // by the poll below.
                if let Some(w) = watcher.as_mut() {
                    let _ = w.watch(&dir);
                }
            }
        }
        for dir in poll_all(&shared) {
            if let Some(w) = watcher.as_mut() {
                let _ = w.unwatch(&dir);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unit_membership() {
        let cg = "0::/user.slice/user-1000.slice/user@1000.service/rationdev.slice/job-4.scope\n";
        assert!(in_unit(cg, "job-4.scope"));
        assert!(!in_unit(cg, "job-41.scope"));
        assert!(!in_unit(cg, "b-4.scope"));
        assert!(!in_unit("0::/user.slice\n", "job-4.scope"));
    }

    #[test]
    fn own_process_is_not_in_a_job_scope() {
        let me = std::process::id();
        let start = super::super::sessions::proc_start_time(me);
        assert!(!shell_alive(me, start, "job-999999.scope"));
        assert!(!shell_alive(u32::MAX - 1, None, "job-1.scope"));
    }
}
