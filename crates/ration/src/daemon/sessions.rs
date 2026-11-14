//! Session tracking (DESIGN.md §4 "Session tracking").
//!
//! - `session-start` registers `{session_id, cwd, claude_pid, started_at}`;
//!   project = basename of `cwd`.
//! - `session-end` stops every remaining `job-*.scope` of that session (the
//!   caller does the stopping; this module only keeps the registry).
//! - If a `claude_pid` dies without `session-end`, the same cleanup runs. The
//!   daemon checks `/proc/<pid>` periodically; the process start time
//!   recorded at registration guards against PID reuse.

use std::collections::HashMap;
use std::path::Path;

use ration_proto::{SessionInfo, SessionStart};

#[derive(Debug, Clone)]
struct Entry {
    info: SessionInfo,
    /// `/proc/<pid>/stat` field 22 (start time in clock ticks) at
    /// registration, if it could be read.
    pid_start: Option<u64>,
}

/// Registry of live Claude Code sessions.
#[derive(Debug, Default)]
pub struct Sessions {
    map: HashMap<String, Entry>,
}

impl Sessions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register (or re-register) a session. `pid_start` is the start time of
    /// `claude_pid` as returned by [`proc_start_time`].
    pub fn start(&mut self, s: SessionStart, pid_start: Option<u64>) -> SessionInfo {
        let project = s.cwd.as_deref().and_then(project_name);
        let info = SessionInfo {
            session_id: s.session_id.clone(),
            cwd: s.cwd,
            claude_pid: s.claude_pid,
            started_at: s.started_at,
            project,
        };
        self.map.insert(s.session_id, Entry { info: info.clone(), pid_start });
        info
    }

    /// Forget a session. Returns whether it was known.
    pub fn end(&mut self, session_id: &str) -> bool {
        self.map.remove(session_id).is_some()
    }

    pub fn get(&self, session_id: &str) -> Option<&SessionInfo> {
        self.map.get(session_id).map(|e| &e.info)
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    /// All sessions, oldest first.
    pub fn list(&self) -> Vec<SessionInfo> {
        let mut v: Vec<SessionInfo> = self.map.values().map(|e| e.info.clone()).collect();
        v.sort_by(|a, b| a.started_at.cmp(&b.started_at).then(a.session_id.cmp(&b.session_id)));
        v
    }

    /// `(session_id, claude_pid, pid_start)` for every session with a pid,
    /// for the liveness check.
    pub fn pids(&self) -> Vec<(String, u32, Option<u64>)> {
        self.map
            .values()
            .filter_map(|e| e.info.claude_pid.map(|p| (e.info.session_id.clone(), p, e.pid_start)))
            .collect()
    }

    /// Sessions whose Claude process is gone, according to `alive(pid,
    /// recorded_start)`.
    pub fn dead_sessions(&self, alive: impl Fn(u32, Option<u64>) -> bool) -> Vec<String> {
        let mut v: Vec<String> = self
            .pids()
            .into_iter()
            .filter(|(_, pid, start)| !alive(*pid, *start))
            .map(|(id, _, _)| id)
            .collect();
        v.sort();
        v
    }
}

/// Basename of a cwd, as the project name.
pub fn project_name(cwd: &str) -> Option<String> {
    Path::new(cwd.trim_end_matches('/'))
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .filter(|s| !s.is_empty())
}

/// Start time of a process (`/proc/<pid>/stat` field 22), if readable.
pub fn proc_start_time(pid: u32) -> Option<u64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    parse_stat_start_time(&s)
}

/// Parse field 22 out of a `/proc/<pid>/stat` line. The command name (field
/// 2) is parenthesized and may itself contain spaces and parentheses, so
/// fields are counted from the last `)`.
pub fn parse_stat_start_time(stat: &str) -> Option<u64> {
    let rest = &stat[stat.rfind(')')? + 1..];
    // rest starts with field 3 (state); field 22 is the 20th from here.
    rest.split_whitespace().nth(19)?.parse().ok()
}

/// Whether `pid` is still the process that was registered. With no recorded
/// start time, existence of `/proc/<pid>` is all we can check.
pub fn pid_alive(pid: u32, recorded_start: Option<u64>) -> bool {
    if pid == 0 {
        return true; // Nonsense pid: never treat as dead.
    }
    match proc_start_time(pid) {
        None => Path::new(&format!("/proc/{pid}")).exists(),
        Some(now) => recorded_start.is_none_or(|r| r == now),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ss(id: &str, cwd: Option<&str>, pid: Option<u32>, at: u64) -> SessionStart {
        SessionStart {
            session_id: id.into(),
            cwd: cwd.map(Into::into),
            claude_pid: pid,
            started_at: at,
        }
    }

    #[test]
    fn registry() {
        let mut s = Sessions::new();
        let info = s.start(ss("b", Some("/home/u/proj/"), Some(10), 2), Some(5));
        assert_eq!(info.project.as_deref(), Some("proj"));
        s.start(ss("a", None, None, 1), None);
        assert_eq!(s.len(), 2);
        assert_eq!(s.list().iter().map(|i| i.session_id.as_str()).collect::<Vec<_>>(), ["a", "b"]);
        assert_eq!(s.pids(), vec![("b".to_string(), 10, Some(5))]);
        assert!(s.end("a"));
        assert!(!s.end("a"));
        assert!(s.get("b").is_some());
    }

    #[test]
    fn dead_detection() {
        let mut s = Sessions::new();
        s.start(ss("x", None, Some(1), 0), Some(100));
        s.start(ss("y", None, Some(2), 0), Some(200));
        s.start(ss("z", None, None, 0), None);
        // pid 1 reused (different start), pid 2 fine.
        let dead = s.dead_sessions(|pid, start| match pid {
            1 => start == Some(999),
            _ => true,
        });
        assert_eq!(dead, vec!["x".to_string()]);
    }

    #[test]
    fn stat_parsing_and_self_alive() {
        let line = "1234 (we ird) name)) S 1 1234 1234 0 -1 4194304 100 0 0 0 1 2 0 0 20 0 1 0 987654 1000 10";
        assert_eq!(parse_stat_start_time(line), Some(987654));
        assert_eq!(parse_stat_start_time("garbage"), None);
        let me = std::process::id();
        let start = proc_start_time(me);
        assert!(start.is_some());
        assert!(pid_alive(me, start));
        assert!(!pid_alive(me, start.map(|s| s + 1)));
        assert_eq!(project_name("/"), None);
        assert_eq!(project_name("/a/b"), Some("b".into()));
    }
}
