//! Small on-disk records under `RATION_STATE_DIR` (default
//! `~/.local/state/ration`). All of it is best effort: errors are ignored by
//! callers, and the daemon works without any of it.
//!
//! - `last_job_id`: the highest job id handed out, so ids keep increasing
//!   across restarts even when no scope survived.
//! - `jobs/<id>.json`: metadata of each admitted job (session, command,
//!   lane, ...), so a restarted daemon can re-adopt a surviving
//!   `job-<id>.scope` with its details. Removed when the job finishes.
//! - `sessions/<hex id>.json`: each registered Claude Code session with its
//!   `claude_pid` and that process's start time, so a restarted daemon can
//!   still clean up after a Claude process that dies without `SessionEnd`.
//!   Removed when the session ends.
//! - `history.jsonl`: one [`JobInfo`] line per finished job. Rotated to
//!   `history.jsonl.1` past [`HISTORY_ROTATE_BYTES`].

use std::io::Write;
use std::path::{Path, PathBuf};

use ration_proto::{JobId, JobInfo, SessionInfo};
use serde::{Deserialize, Serialize};

/// A persisted session registration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedSession {
    pub info: SessionInfo,
    /// Start time of `info.claude_pid`, guarding against pid reuse.
    pub pid_start: Option<u64>,
}

/// Size at which `history.jsonl` is rotated.
pub const HISTORY_ROTATE_BYTES: u64 = 10 << 20;

/// Handle on the state directory.
#[derive(Debug, Clone)]
pub struct StateDir {
    dir: PathBuf,
}

impl StateDir {
    pub fn new(dir: PathBuf) -> Self {
        StateDir { dir }
    }

    fn jobs_dir(&self) -> PathBuf {
        self.dir.join("jobs")
    }

    fn job_file(&self, id: JobId) -> PathBuf {
        self.jobs_dir().join(format!("{id}.json"))
    }

    fn sessions_dir(&self) -> PathBuf {
        self.dir.join("sessions")
    }

    /// Session ids come from Claude Code; hex-encode them so any id is a
    /// safe, collision-free file name.
    fn session_file(&self, session_id: &str) -> PathBuf {
        let hex: String = session_id.bytes().map(|b| format!("{b:02x}")).collect();
        self.sessions_dir().join(format!("{hex}.json"))
    }

    pub fn write_session(&self, s: &SavedSession) -> std::io::Result<()> {
        std::fs::create_dir_all(self.sessions_dir())?;
        let json = serde_json::to_vec(s).map_err(std::io::Error::other)?;
        write_atomic(&self.session_file(&s.info.session_id), &json)
    }

    pub fn remove_session(&self, session_id: &str) {
        let _ = std::fs::remove_file(self.session_file(session_id));
    }

    /// Every readable persisted session (unreadable files are skipped).
    pub fn read_sessions(&self) -> Vec<SavedSession> {
        let Ok(rd) = std::fs::read_dir(self.sessions_dir()) else { return Vec::new() };
        rd.flatten()
            .filter(|e| e.path().extension().is_some_and(|x| x == "json"))
            .filter_map(|e| serde_json::from_slice(&std::fs::read(e.path()).ok()?).ok())
            .collect()
    }

    pub fn history_file(&self) -> PathBuf {
        self.dir.join("history.jsonl")
    }

    pub fn read_last_id(&self) -> Option<JobId> {
        std::fs::read_to_string(self.dir.join("last_job_id")).ok()?.trim().parse().ok()
    }

    pub fn write_last_id(&self, id: JobId) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        write_atomic(&self.dir.join("last_job_id"), format!("{id}\n").as_bytes())
    }

    pub fn write_job(&self, job: &JobInfo) -> std::io::Result<()> {
        std::fs::create_dir_all(self.jobs_dir())?;
        let json = serde_json::to_vec(job).map_err(std::io::Error::other)?;
        write_atomic(&self.job_file(job.id), &json)
    }

    pub fn read_job(&self, id: JobId) -> Option<JobInfo> {
        let s = std::fs::read(self.job_file(id)).ok()?;
        serde_json::from_slice(&s).ok()
    }

    pub fn remove_job(&self, id: JobId) {
        let _ = std::fs::remove_file(self.job_file(id));
    }

    /// Drop metadata files of jobs that are not in `keep` (their scopes
    /// vanished while the daemon was down).
    pub fn prune_jobs(&self, keep: &[JobId]) {
        let Ok(rd) = std::fs::read_dir(self.jobs_dir()) else { return };
        for ent in rd.flatten() {
            let name = ent.file_name();
            let Some(id) = name.to_str().and_then(|n| n.strip_suffix(".json")).and_then(|n| n.parse().ok()) else {
                continue;
            };
            if !keep.contains(&id) {
                let _ = std::fs::remove_file(ent.path());
            }
        }
    }

    pub fn append_history(&self, job: &JobInfo) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.dir)?;
        let path = self.history_file();
        if std::fs::metadata(&path).map(|m| m.len() >= HISTORY_ROTATE_BYTES).unwrap_or(false) {
            let _ = std::fs::rename(&path, self.dir.join("history.jsonl.1"));
        }
        let mut line = serde_json::to_vec(job).map_err(std::io::Error::other)?;
        line.push(b'\n');
        let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&path)?;
        f.write_all(&line)
    }
}

fn write_atomic(path: &Path, data: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, data)?;
    std::fs::rename(&tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ration_proto::{JobState, Lane};

    #[test]
    fn round_trips() {
        let dir = std::env::temp_dir().join(format!("ration-persist-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let sd = StateDir::new(dir.clone());
        assert_eq!(sd.read_last_id(), None);
        sd.write_last_id(41).unwrap();
        assert_eq!(sd.read_last_id(), Some(41));

        let mut j = JobInfo::new(7, Lane::Service, JobState::Running);
        j.command = Some("npm run dev".into());
        sd.write_job(&j).unwrap();
        sd.write_job(&JobInfo::new(8, Lane::Job, JobState::Running)).unwrap();
        assert_eq!(sd.read_job(7), Some(j.clone()));
        assert_eq!(sd.read_job(9), None);
        sd.prune_jobs(&[7]);
        assert!(sd.read_job(8).is_none());
        sd.remove_job(7);
        assert!(sd.read_job(7).is_none());

        sd.append_history(&j).unwrap();
        sd.append_history(&j).unwrap();
        let h = std::fs::read_to_string(sd.history_file()).unwrap();
        assert_eq!(h.lines().count(), 2);

        assert!(sd.read_sessions().is_empty());
        let s = SavedSession {
            info: SessionInfo {
                session_id: "../odd/id".into(),
                cwd: Some("/p".into()),
                claude_pid: Some(42),
                started_at: 7,
                project: Some("p".into()),
            },
            pid_start: Some(99),
        };
        sd.write_session(&s).unwrap();
        assert_eq!(sd.read_sessions(), vec![s.clone()]);
        sd.remove_session("../odd/id");
        assert!(sd.read_sessions().is_empty());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
