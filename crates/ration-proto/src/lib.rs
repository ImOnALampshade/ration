//! IPC protocol between `ration` clients (`enter`, `hook`, `status`, the TUI)
//! and the `ration daemon`.
//!
//! # Wire format
//!
//! Newline-delimited JSON over a Unix stream socket. Every line is one JSON
//! object that carries a top-level `"proto": <u32>` field next to the
//! message's own fields, and a `"type"` tag naming the variant:
//!
//! ```text
//! {"proto":1,"type":"status"}
//! {"proto":1,"type":"queued","position":3}
//! ```
//!
//! Use [`encode`] / [`decode`] (or the typed wrappers) rather than calling
//! `serde_json` directly, so the `proto` check is never forgotten. A version
//! mismatch decodes to [`ProtoError::VersionMismatch`]; clients must fail open
//! on it (run the command unconfined, print one warning).
//!
//! # Conversations
//!
//! | Request | Responses |
//! |---|---|
//! | [`Request::Enter`] | zero or more [`Response::Queued`], then exactly one of [`Response::Admitted`] / [`Response::Rejected`] / [`Response::Error`]. The client keeps the connection open while queued; disconnecting cancels the request. |
//! | [`Request::RegisterJob`] | [`Response::Ok`] (clients may ignore it) |
//! | [`Request::SessionStart`] / [`Request::SessionEnd`] | [`Response::Ok`] |
//! | [`Request::QueryJob`] | [`Response::Job`] |
//! | [`Request::Subscribe`] | one [`Response::Snapshot`], then a stream of [`Response::Update`] until either side closes |
//! | [`Request::Kill`] / [`Request::Pause`] / [`Request::Resume`] / [`Request::PauseAll`] / [`Request::ResumeAll`] | [`Response::Ok`] or [`Response::Error`] |
//! | [`Request::Status`] | [`Response::Status`] |
//!
//! Any request may be answered with [`Response::Error`].

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Protocol version. Bump on any incompatible change to the types below.
pub const PROTO_VERSION: u32 = 1;

/// Upper bound on one encoded line. Decoders may reject longer lines.
pub const MAX_LINE_BYTES: usize = 1 << 20;

/// Daemon-assigned job id. Unique for the daemon's lifetime and never reused
/// for an id that still has a surviving `job-<id>.scope` after a restart.
pub type JobId = u64;

/// Milliseconds since the Unix epoch.
pub type UnixMillis = u64;

// ---------------------------------------------------------------------------
// Shared enums / structs
// ---------------------------------------------------------------------------

/// Which admission lane a job uses (DESIGN.md §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum Lane {
    /// Matches the `fast_lane` allowlist. Never queued, takes no slot.
    Fast,
    /// Default. Queued, counts toward `max_jobs`.
    #[default]
    Job,
    /// `run_in_background=true`. Never queued, takes no slot.
    Service,
}

impl Lane {
    /// Lowercase name as used on the command line and on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Lane::Fast => "fast",
            Lane::Job => "job",
            Lane::Service => "service",
        }
    }

    /// Whether jobs in this lane wait in the queue and take a `max_jobs` slot.
    pub fn is_queued(self) -> bool {
        matches!(self, Lane::Job)
    }
}

impl std::fmt::Display for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for Lane {
    type Err = ProtoError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "fast" => Ok(Lane::Fast),
            "job" => Ok(Lane::Job),
            "service" => Ok(Lane::Service),
            other => Err(ProtoError::Invalid(format!("unknown lane {other:?}"))),
        }
    }
}

/// Lifecycle state of a job as tracked by the daemon.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    /// Metadata registered by the pre-tool-use hook; `enter` not seen yet.
    Registered,
    /// Waiting in the queue.
    Queued,
    /// Admitted; its scope is populated.
    Running,
    /// Admitted and frozen via `cgroup.freeze`.
    Paused,
    /// The scope emptied (`populated 0`). Limit events are final.
    Finished,
    /// Stopped by the user (TUI kill) or by session cleanup.
    Killed,
    /// The `enter` client disconnected while queued.
    Cancelled,
}

impl JobState {
    /// True for states after which nothing about the job changes any more.
    pub fn is_terminal(self) -> bool {
        matches!(self, JobState::Finished | JobState::Killed | JobState::Cancelled)
    }
}

/// Resource-limit events recorded for a job's scope before it disappeared.
///
/// Counts are deltas observed for the job's own scope (`memory.events`,
/// `cpu.stat`). `slice_*` fields record what happened to the shared slice
/// while the job ran, since the slice limit is the only memory limit (§A3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct LimitEvents {
    /// `memory.events oom_kill`: processes OOM-killed.
    pub oom_kill: u64,
    /// `memory.events oom`: times the OOM killer was invoked.
    pub oom: u64,
    /// `memory.events max`: times usage hit `memory.max`.
    pub max: u64,
    /// `memory.events high`: times usage was throttled at `memory.high`.
    pub high: u64,
    /// `cpu.stat nr_throttled`: CPU-quota throttle periods.
    pub nr_throttled: u64,
}

impl LimitEvents {
    /// True if any limit was hit at all.
    pub fn any(&self) -> bool {
        self.oom_kill + self.oom + self.max + self.high + self.nr_throttled > 0
    }

    /// True if the job was (partly) OOM-killed.
    pub fn oom_killed(&self) -> bool {
        self.oom_kill > 0
    }
}

/// Everything the daemon knows about one job.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobInfo {
    pub id: JobId,
    pub lane: Lane,
    pub state: JobState,
    /// Claude Code session id.
    pub session: Option<String>,
    /// Subagent id, `None` for the main agent.
    pub agent: Option<String>,
    /// Subagent type (shown as "agent" in the TUI); `None` → "main".
    pub agent_type: Option<String>,
    pub tool_use_id: Option<String>,
    pub cwd: Option<String>,
    /// Full command text if the hook registered it, else a preview.
    pub command: Option<String>,
    /// PID of the shell that was adopted into the scope.
    pub shell_pid: Option<u32>,
    /// Scope unit name, e.g. `job-41.scope`, once admitted.
    pub scope: Option<String>,
    /// Priority (V1: always 0). Higher runs first.
    #[serde(default)]
    pub priority: i32,
    pub queued_at: Option<UnixMillis>,
    pub started_at: Option<UnixMillis>,
    pub finished_at: Option<UnixMillis>,
    #[serde(default)]
    pub limits: LimitEvents,
    /// The adopted shell exited but processes it left behind (daemons,
    /// `cmd &`, `nohup`) keep the scope populated. A lingering job no longer
    /// holds a `max_jobs` slot; its scope is still watched and cleaned up.
    #[serde(default)]
    pub lingering: bool,
}

impl JobInfo {
    /// A fresh job record with only the identity fields set.
    pub fn new(id: JobId, lane: Lane, state: JobState) -> Self {
        JobInfo {
            id,
            lane,
            state,
            session: None,
            agent: None,
            agent_type: None,
            tool_use_id: None,
            cwd: None,
            command: None,
            shell_pid: None,
            scope: None,
            priority: 0,
            queued_at: None,
            started_at: None,
            finished_at: None,
            limits: LimitEvents::default(),
            lingering: false,
        }
    }
}

/// A Claude Code session (from the session-start hook).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionInfo {
    pub session_id: String,
    pub cwd: Option<String>,
    /// PID of the Claude Code process (the hook's parent).
    pub claude_pid: Option<u32>,
    pub started_at: UnixMillis,
    /// Basename of `cwd`.
    pub project: Option<String>,
}

/// Summary returned by [`Request::Status`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StatusInfo {
    /// Daemon crate version (`CARGO_PKG_VERSION`).
    pub version: String,
    /// The daemon's [`PROTO_VERSION`]. (Not named `proto`: that key is
    /// reserved for the envelope.)
    pub daemon_proto: u32,
    pub daemon_pid: u32,
    pub uptime_secs: u64,
    /// Slice unit name, e.g. `ration.slice`.
    pub slice: String,
    pub max_jobs: u32,
    pub running_jobs: u32,
    pub queued_jobs: u32,
    pub service_jobs: u32,
    pub fast_jobs: u32,
    pub sessions: u32,
    pub paused_all: bool,
}

/// Full state pushed to a subscriber first.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Snapshot {
    pub status: StatusInfo,
    /// Queued jobs in admission order (head first).
    pub queue: Vec<JobInfo>,
    /// Running and paused jobs, all lanes.
    pub running: Vec<JobInfo>,
    /// Recently finished jobs, newest first (bounded by `history_size`).
    pub recent: Vec<JobInfo>,
    pub sessions: Vec<SessionInfo>,
}

/// Incremental change pushed to subscribers after the snapshot.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Update {
    /// A job was added or changed (state, scope, limits, ...).
    Job { job: JobInfo },
    /// The queue order changed; ids head first.
    QueueOrder { ids: Vec<JobId> },
    /// A job record was dropped from history.
    JobRemoved { id: JobId },
    /// A session started or changed.
    Session { session: SessionInfo },
    /// A session ended.
    SessionEnded { session_id: String },
    /// Fresh status counters.
    Status { status: StatusInfo },
}

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

/// Admission request sent by `ration enter`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EnterRequest {
    pub session: Option<String>,
    pub agent: Option<String>,
    pub agent_type: Option<String>,
    pub tool_use_id: Option<String>,
    pub lane: Lane,
    pub cwd: Option<String>,
    /// `getppid()` of `ration enter`: the shell to adopt into the scope.
    pub shell_pid: u32,
    /// Short preview of the command (from `/proc/<ppid>/cmdline`), used if
    /// the hook did not register the full text.
    pub command: Option<String>,
}

/// Job metadata registered by the pre-tool-use hook, matched to the later
/// [`EnterRequest`] by `tool_use_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterJob {
    pub session: Option<String>,
    pub agent: Option<String>,
    pub agent_type: Option<String>,
    pub tool_use_id: String,
    pub lane: Lane,
    pub cwd: Option<String>,
    /// The full original command text.
    pub command: String,
    #[serde(default)]
    pub run_in_background: bool,
}

/// Session registration from the session-start hook.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionStart {
    pub session_id: String,
    pub cwd: Option<String>,
    pub claude_pid: Option<u32>,
    pub started_at: UnixMillis,
}

/// A client → daemon message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Enter(EnterRequest),
    RegisterJob(RegisterJob),
    SessionStart(SessionStart),
    SessionEnd {
        session_id: String,
    },
    /// Look up a job by tool-use id (post-tool-use hook). If the job is not
    /// finalized yet, the daemon waits up to `wait_ms` for it to be.
    QueryJob {
        tool_use_id: String,
        #[serde(default)]
        wait_ms: u64,
    },
    /// Start a snapshot + update stream (TUI).
    Subscribe,
    Kill {
        id: JobId,
    },
    Pause {
        id: JobId,
    },
    Resume {
        id: JobId,
    },
    /// Freeze the whole slice.
    PauseAll,
    /// Thaw the whole slice.
    ResumeAll,
    Status,
}

// ---------------------------------------------------------------------------
// Responses
// ---------------------------------------------------------------------------

/// A daemon → client message.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    /// The enter request is waiting; `position` is 1-based.
    Queued { position: u32 },
    /// The enter request may start.
    Admitted {
        id: JobId,
        /// Scope unit name, e.g. `job-41.scope`.
        scope: String,
        /// True if the daemon already created the scope and adopted the
        /// shell. If false, `enter` must create it itself.
        scope_created: bool,
        /// CPU list for `sched_setaffinity`, e.g. `"0-15"`. `None` → skip.
        cpus: Option<String>,
        /// How long the request waited in the queue.
        waited_ms: u64,
    },
    /// The daemon refuses to confine this command; `enter` fails open.
    Rejected { reason: String },
    /// Generic success.
    Ok,
    /// Generic failure.
    Error { message: String },
    /// Answer to [`Request::QueryJob`]; `None` if no job has that id.
    Job { job: Option<JobInfo> },
    Snapshot(Snapshot),
    Update(Update),
    Status(StatusInfo),
}

// ---------------------------------------------------------------------------
// Framing
// ---------------------------------------------------------------------------

/// Errors from encoding / decoding protocol lines.
#[derive(Debug, thiserror::Error)]
pub enum ProtoError {
    #[error("protocol version mismatch: ours {ours}, theirs {theirs}")]
    VersionMismatch { ours: u32, theirs: u32 },
    #[error("message has no proto field")]
    MissingVersion,
    #[error("line too long ({0} bytes)")]
    TooLong(usize),
    #[error("invalid message: {0}")]
    Invalid(String),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Serialize)]
struct EnvelopeOut<'a, T> {
    proto: u32,
    #[serde(flatten)]
    msg: &'a T,
}

/// Encode a message as one line: JSON object with `proto` added, plus `\n`.
pub fn encode<T: Serialize>(msg: &T) -> Result<String, ProtoError> {
    let mut s = serde_json::to_string(&EnvelopeOut {
        proto: PROTO_VERSION,
        msg,
    })?;
    s.push('\n');
    Ok(s)
}

/// Decode one line (trailing newline optional). Checks `proto` before
/// interpreting anything else.
pub fn decode<T: DeserializeOwned>(line: &str) -> Result<T, ProtoError> {
    let line = line.trim_end_matches(['\n', '\r']);
    if line.len() > MAX_LINE_BYTES {
        return Err(ProtoError::TooLong(line.len()));
    }
    let mut value: serde_json::Value = serde_json::from_str(line)?;
    let obj = value
        .as_object_mut()
        .ok_or_else(|| ProtoError::Invalid("not a JSON object".into()))?;
    let proto = obj.remove("proto").ok_or(ProtoError::MissingVersion)?;
    let theirs = proto
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .ok_or_else(|| ProtoError::Invalid("proto is not a u32".into()))?;
    if theirs != PROTO_VERSION {
        return Err(ProtoError::VersionMismatch {
            ours: PROTO_VERSION,
            theirs,
        });
    }
    Ok(serde_json::from_value(value)?)
}

/// [`encode`] for a [`Request`].
pub fn encode_request(req: &Request) -> Result<String, ProtoError> {
    encode(req)
}

/// [`decode`] for a [`Request`].
pub fn decode_request(line: &str) -> Result<Request, ProtoError> {
    decode(line)
}

/// [`encode`] for a [`Response`].
pub fn encode_response(resp: &Response) -> Result<String, ProtoError> {
    encode(resp)
}

/// [`decode`] for a [`Response`].
pub fn decode_response(line: &str) -> Result<Response, ProtoError> {
    decode(line)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job() -> JobInfo {
        let mut j = JobInfo::new(41, Lane::Job, JobState::Running);
        j.session = Some("sess".into());
        j.agent_type = Some("Explore".into());
        j.tool_use_id = Some("toolu_1".into());
        j.command = Some("cargo build -j8".into());
        j.scope = Some("job-41.scope".into());
        j.shell_pid = Some(1234);
        j.started_at = Some(1_700_000_000_000);
        j.limits.oom_kill = 1;
        j
    }

    fn status() -> StatusInfo {
        StatusInfo {
            version: "0.1.0".into(),
            daemon_proto: PROTO_VERSION,
            daemon_pid: 1,
            uptime_secs: 5,
            slice: "ration.slice".into(),
            max_jobs: 4,
            running_jobs: 1,
            queued_jobs: 0,
            service_jobs: 0,
            fast_jobs: 0,
            sessions: 1,
            paused_all: false,
        }
    }

    fn rt_req(r: Request) {
        let line = encode_request(&r).unwrap();
        assert!(line.ends_with('\n'));
        assert_eq!(line.matches('\n').count(), 1, "one line: {line}");
        assert!(line.contains(&format!("\"proto\":{PROTO_VERSION}")));
        assert_eq!(decode_request(&line).unwrap(), r);
    }

    fn rt_resp(r: Response) {
        let line = encode_response(&r).unwrap();
        assert!(line.ends_with('\n'));
        assert_eq!(line.matches('\n').count(), 1, "one line: {line}");
        assert_eq!(decode_response(&line).unwrap(), r);
    }

    #[test]
    fn requests_round_trip() {
        rt_req(Request::Enter(EnterRequest {
            session: Some("s".into()),
            agent: None,
            agent_type: Some("general-purpose".into()),
            tool_use_id: Some("toolu_1".into()),
            lane: Lane::Job,
            cwd: Some("/tmp".into()),
            shell_pid: 42,
            command: Some("make\n-j4".into()),
        }));
        rt_req(Request::RegisterJob(RegisterJob {
            session: Some("s".into()),
            agent: Some("a1".into()),
            agent_type: None,
            tool_use_id: "toolu_1".into(),
            lane: Lane::Service,
            cwd: None,
            command: "npm run dev".into(),
            run_in_background: true,
        }));
        rt_req(Request::SessionStart(SessionStart {
            session_id: "s".into(),
            cwd: Some("/home/x/proj".into()),
            claude_pid: Some(7),
            started_at: 9,
        }));
        rt_req(Request::SessionEnd {
            session_id: "s".into(),
        });
        rt_req(Request::QueryJob {
            tool_use_id: "toolu_1".into(),
            wait_ms: 300,
        });
        rt_req(Request::Subscribe);
        rt_req(Request::Kill { id: 1 });
        rt_req(Request::Pause { id: 2 });
        rt_req(Request::Resume { id: 3 });
        rt_req(Request::PauseAll);
        rt_req(Request::ResumeAll);
        rt_req(Request::Status);
    }

    #[test]
    fn responses_round_trip() {
        rt_resp(Response::Queued { position: 3 });
        rt_resp(Response::Admitted {
            id: 41,
            scope: "job-41.scope".into(),
            scope_created: true,
            cpus: Some("0-15".into()),
            waited_ms: 0,
        });
        rt_resp(Response::Rejected {
            reason: "persistent shell".into(),
        });
        rt_resp(Response::Ok);
        rt_resp(Response::Error {
            message: "no such job".into(),
        });
        rt_resp(Response::Job { job: Some(job()) });
        rt_resp(Response::Job { job: None });
        rt_resp(Response::Status(status()));
        rt_resp(Response::Snapshot(Snapshot {
            status: status(),
            queue: vec![JobInfo::new(42, Lane::Job, JobState::Queued)],
            running: vec![job()],
            recent: vec![],
            sessions: vec![SessionInfo {
                session_id: "s".into(),
                cwd: Some("/p".into()),
                claude_pid: Some(5),
                started_at: 1,
                project: Some("p".into()),
            }],
        }));
        for u in [
            Update::Job { job: job() },
            Update::QueueOrder { ids: vec![3, 1, 2] },
            Update::JobRemoved { id: 1 },
            Update::Session {
                session: SessionInfo {
                    session_id: "s".into(),
                    cwd: None,
                    claude_pid: None,
                    started_at: 2,
                    project: None,
                },
            },
            Update::SessionEnded {
                session_id: "s".into(),
            },
            Update::Status { status: status() },
        ] {
            rt_resp(Response::Update(u));
        }
    }

    #[test]
    fn wire_shape_is_stable() {
        assert_eq!(
            encode_request(&Request::Status).unwrap(),
            "{\"proto\":1,\"type\":\"status\"}\n"
        );
        assert_eq!(
            encode_response(&Response::Queued { position: 2 }).unwrap(),
            "{\"proto\":1,\"type\":\"queued\",\"position\":2}\n"
        );
        let r: Request =
            decode("{\"type\":\"kill\",\"id\":9,\"proto\":1}").unwrap();
        assert_eq!(r, Request::Kill { id: 9 });
    }

    #[test]
    fn version_mismatch_is_detected() {
        let err = decode_request("{\"proto\":999,\"type\":\"status\"}").unwrap_err();
        assert!(matches!(
            err,
            ProtoError::VersionMismatch { ours: PROTO_VERSION, theirs: 999 }
        ));
        // Mismatch wins even if the body would not parse under our schema.
        let err = decode_request("{\"proto\":2,\"type\":\"brand_new\"}").unwrap_err();
        assert!(matches!(err, ProtoError::VersionMismatch { .. }));
    }

    #[test]
    fn missing_or_bad_proto() {
        assert!(matches!(
            decode_request("{\"type\":\"status\"}"),
            Err(ProtoError::MissingVersion)
        ));
        assert!(matches!(
            decode_request("{\"proto\":\"1\",\"type\":\"status\"}"),
            Err(ProtoError::Invalid(_))
        ));
        assert!(matches!(decode_request("[1]"), Err(ProtoError::Invalid(_))));
        assert!(matches!(decode_request("not json"), Err(ProtoError::Json(_))));
    }

    #[test]
    fn lane_helpers() {
        for l in [Lane::Fast, Lane::Job, Lane::Service] {
            assert_eq!(l.as_str().parse::<Lane>().unwrap(), l);
        }
        assert!("bogus".parse::<Lane>().is_err());
        assert!(Lane::Job.is_queued());
        assert!(!Lane::Fast.is_queued());
        assert!(JobState::Finished.is_terminal());
        assert!(!JobState::Running.is_terminal());
    }

    #[test]
    fn limit_events_defaults_and_any() {
        let l: LimitEvents = serde_json::from_str("{}").unwrap();
        assert!(!l.any());
        let l: LimitEvents = serde_json::from_str("{\"high\":2}").unwrap();
        assert!(l.any());
        assert!(!l.oom_killed());
    }
}
