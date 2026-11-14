//! The daemon's in-memory state and every state transition, kept
//! synchronous and free of I/O so it can be unit tested.
//!
//! The async shell in [`super`] reads cgroup files and talks to systemd
//! outside the lock, then feeds the results in here. Every change that
//! subscribers should see is pushed to an outbox ([`Core::take_outbox`])
//! which the shell broadcasts after releasing the lock.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;

use ration_cgroup::CgroupStats;
use ration_proto::{
    EnterRequest, JobId, JobInfo, JobState, Lane, LimitEvents, RegisterJob, SessionInfo, SessionStart,
    Snapshot, StatusInfo, UnixMillis, Update, PROTO_VERSION,
};
use tokio::sync::mpsc::UnboundedSender;

use super::admission::{decide, Thresholds};
use super::queue::JobQueue;
use super::sessions::Sessions;
use crate::config::Config;

/// Max hook-registered job records kept while waiting for their `enter`.
const MAX_REGISTERED: usize = 1024;
/// Registered records older than this are dropped (the command never ran
/// through `enter`, e.g. it was denied).
const REGISTERED_TTL_MS: u64 = 60 * 60 * 1000;
/// Max characters of command text kept per job.
const MAX_COMMAND_CHARS: usize = 16 * 1024;

/// Message to a queued `enter` connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueueMsg {
    /// The 1-based queue position changed.
    Position(u32),
    /// The job was admitted (its slot is taken); create the scope and reply.
    Admitted,
}

/// Outcome of [`Core::enter`].
#[derive(Debug, Clone, PartialEq)]
pub enum EnterOutcome {
    /// Admitted immediately; the caller creates the scope.
    Admitted(JobId),
    /// Waiting; the caller relays [`QueueMsg`]s.
    Queued { id: JobId, position: u32 },
    /// Fail open: run unconfined.
    Rejected(String),
}

/// The limit-relevant counters of one cgroup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Counters {
    pub high: u64,
    pub max: u64,
    pub oom: u64,
    pub oom_kill: u64,
    pub nr_throttled: u64,
}

impl Counters {
    pub fn from_stats(s: &CgroupStats) -> Self {
        Counters {
            high: s.memory_events.high,
            max: s.memory_events.max,
            oom: s.memory_events.oom,
            oom_kill: s.memory_events.oom_kill,
            nr_throttled: s.cpu.nr_throttled,
        }
    }

    /// Field-wise maximum. Every counter only grows over a cgroup's life,
    /// so a lower reading is a torn or partial one and must not erase what
    /// an earlier reading saw (above all an `oom_kill`).
    fn max_with(self, o: Counters) -> Counters {
        Counters {
            high: self.high.max(o.high),
            max: self.max.max(o.max),
            oom: self.oom.max(o.oom),
            oom_kill: self.oom_kill.max(o.oom_kill),
            nr_throttled: self.nr_throttled.max(o.nr_throttled),
        }
    }

    fn delta_since(self, base: Counters) -> Counters {
        Counters {
            high: self.high.saturating_sub(base.high),
            max: self.max.saturating_sub(base.max),
            oom: self.oom.saturating_sub(base.oom),
            oom_kill: self.oom_kill.saturating_sub(base.oom_kill),
            nr_throttled: self.nr_throttled.saturating_sub(base.nr_throttled),
        }
    }
}

/// One reading of a job's scope.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Observation {
    Sample {
        counters: Counters,
        populated: Option<bool>,
        /// The scope's peak memory so far (`memory.peak`, else
        /// `memory.current`), bytes.
        peak: u64,
        /// Whether the adopted shell is still alive and in the scope;
        /// `None` if unknown (no shell pid, or already lingering).
        shell_alive: Option<bool>,
    },
    /// The scope directory no longer exists.
    Gone,
}

/// What [`Core::observe`] changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Observed {
    /// Nothing that affects admission.
    Unchanged,
    /// The shell exited but the scope is still populated: the job stopped
    /// holding a slot and is now lingering.
    Lingering,
    /// The scope emptied or vanished: the job is finished.
    Finished,
}

impl Observed {
    /// Whether a slot may have been freed (admission should re-run).
    pub fn frees_slot(self) -> bool {
        self != Observed::Unchanged
    }
}

/// Limit events for a job. OOM kills are always the scope's own. `high`,
/// `max`, `oom` and `nr_throttled` are the scope's own counters, raised to
/// what happened to the shared slice while the job ran only when
/// `attribute_slice` is set, i.e. when the job itself used a meaningful
/// share of the slice's memory (see [`Core::observe`]). The slice holds the
/// only limits (§A3), so the scope's own counters are normally zero, but
/// blaming every overlapping command for another job's pressure would steer
/// Claude wrongly.
pub fn limit_events(scope: Counters, slice_delta: Option<Counters>, attribute_slice: bool) -> LimitEvents {
    let d = if attribute_slice { slice_delta.unwrap_or_default() } else { Counters::default() };
    LimitEvents {
        oom_kill: scope.oom_kill,
        oom: scope.oom.max(d.oom),
        max: scope.max.max(d.max),
        high: scope.high.max(d.high),
        nr_throttled: scope.nr_throttled.max(d.nr_throttled),
    }
}

/// The first job id to hand out after a (re)start: above every surviving
/// scope and every id persisted by a previous run.
pub fn next_job_id(surviving: &[JobId], persisted_last: Option<JobId>) -> JobId {
    let hi = surviving.iter().copied().chain(persisted_last).max().unwrap_or(0);
    hi.saturating_add(1).max(1)
}

#[derive(Debug)]
struct Job {
    info: JobInfo,
    /// Set while queued.
    notify: Option<UnboundedSender<QueueMsg>>,
    last_position: Option<u32>,
    /// Scope cgroup directory, once the scope exists.
    scope_dir: Option<PathBuf>,
    /// Slice counters when the scope was created.
    slice_base: Option<Counters>,
    /// Latest scope counters.
    scope_counters: Counters,
    /// Latest slice counters minus `slice_base` (kept when a later reading
    /// lacks slice data).
    slice_delta: Option<Counters>,
    /// Start time of the adopted shell (`/proc/<pid>/stat` field 22), to
    /// tell it apart from a reused pid.
    shell_start: Option<u64>,
    /// Highest memory use seen for the scope, bytes.
    peak: u64,
    kill_requested: bool,
    /// OOM kills attributed to this job from the slice's counter because the
    /// scope vanished before its own counter could be read (see
    /// [`Core::observe_round`]).
    inferred_oom_kill: u64,
}

impl Job {
    fn new(info: JobInfo) -> Job {
        Job {
            info,
            notify: None,
            last_position: None,
            scope_dir: None,
            slice_base: None,
            scope_counters: Counters::default(),
            slice_delta: None,
            shell_start: None,
            peak: 0,
            kill_requested: false,
            inferred_oom_kill: 0,
        }
    }

    fn is_admitted(&self) -> bool {
        matches!(self.info.state, JobState::Running | JobState::Paused)
    }

    /// Admitted and still holding a `max_jobs` slot.
    fn holds_slot(&self) -> bool {
        self.info.lane == Lane::Job && self.is_admitted() && !self.info.lingering
    }
}

/// A scope for the watcher to read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchedScope {
    pub id: JobId,
    pub dir: PathBuf,
    /// Scope unit name, e.g. `job-41.scope`.
    pub unit: String,
    /// `(shell_pid, shell start time)` while the shell's liveness matters
    /// (not yet lingering).
    pub shell: Option<(u32, Option<u64>)>,
}

#[derive(Debug)]
struct Registered {
    reg: RegisterJob,
    at: UnixMillis,
}

/// Things to publish after a state change.
#[derive(Debug, Default)]
pub struct Outbox {
    pub updates: Vec<Update>,
    /// Jobs that just reached a terminal state.
    pub finished: Vec<JobInfo>,
}

/// All daemon state.
#[derive(Debug)]
pub struct Core {
    thresholds: Thresholds,
    cpus: String,
    history_size: usize,
    slice: String,
    started_at: UnixMillis,
    daemon_pid: u32,
    next_id: JobId,
    jobs: HashMap<JobId, Job>,
    queue: JobQueue,
    /// Finished jobs, newest first.
    recent: VecDeque<JobInfo>,
    by_tool_use: HashMap<String, JobId>,
    registered: HashMap<String, Registered>,
    sessions: Sessions,
    paused_all: bool,
    /// The slice's `memory.high`, from the latest reading (for limit-event
    /// attribution).
    slice_memory_high: Option<u64>,
    oom_ledger: OomLedger,
    /// When the last job-lane job was admitted (for [`ADMIT_SETTLE_MS`]).
    last_job_admit: Option<UnixMillis>,
    outbox: Outbox,
}

/// After admitting a job-lane job while the slice is at least half way to
/// the memory admission limit, wait this long before admitting the next:
/// a job that was just admitted hasn't allocated yet, so the slice's memory
/// reading doesn't show it. Without this, one freed slot's worth of headroom
/// let several queued jobs in at once (seen in a stress test: three OOM
/// kills).
pub const ADMIT_SETTLE_MS: u64 = 1000;

/// Running totals for reconciling the slice's OOM-kill counter with the
/// kills seen in individual scopes.
///
/// When the kernel OOM-kills a job, systemd stops the scope and removes its
/// cgroup within milliseconds, and inotify on `memory.events` is
/// rate-limited, so the scope's own `oom_kill` is often never read. The
/// slice's (hierarchical) counter survives. Kills the slice counted that no
/// scope reading explains are attributed to jobs whose scope vanished
/// before a final reading. A job whose final reading shows it empty with no
/// kill was provably not OOM-killed, so it is never blamed.
#[derive(Debug, Default)]
struct OomLedger {
    /// Slice `oom_kill` at the first reading.
    slice_base: Option<u64>,
    /// Slice kills since `slice_base`.
    slice_seen: u64,
    /// Kills seen in scopes' own counters.
    scope_seen: u64,
    /// Kills attributed by inference.
    inferred: u64,
}

/// What to stop for a kill / session cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StopTarget {
    pub id: JobId,
    pub unit: String,
    pub dir: PathBuf,
}

impl Core {
    pub fn new(config: &Config, slice: &str, next_id: JobId, now: UnixMillis) -> Self {
        Core {
            thresholds: Thresholds::from(config),
            cpus: config.cpus.clone(),
            history_size: config.history_size,
            slice: slice.to_string(),
            started_at: now,
            daemon_pid: std::process::id(),
            next_id: next_id.max(1),
            jobs: HashMap::new(),
            queue: JobQueue::new(),
            recent: VecDeque::new(),
            by_tool_use: HashMap::new(),
            registered: HashMap::new(),
            sessions: Sessions::new(),
            paused_all: false,
            slice_memory_high: None,
            oom_ledger: OomLedger::default(),
            last_job_admit: None,
            outbox: Outbox::default(),
        }
    }

    pub fn take_outbox(&mut self) -> Outbox {
        std::mem::take(&mut self.outbox)
    }

    pub fn cpus(&self) -> &str {
        &self.cpus
    }

    /// The id the next new job will get.
    #[allow(dead_code)] // used by tests / kept as API
    pub fn peek_next_id(&self) -> JobId {
        self.next_id
    }

    fn alloc_id(&mut self) -> JobId {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    fn emit_job(&mut self, id: JobId) {
        if let Some(j) = self.jobs.get(&id) {
            self.outbox.updates.push(Update::Job { job: j.info.clone() });
        }
    }

    fn emit_status(&mut self, now: UnixMillis) {
        let status = self.status(now);
        self.outbox.updates.push(Update::Status { status });
    }

    fn emit_queue_order(&mut self) {
        self.outbox.updates.push(Update::QueueOrder { ids: self.queue.ids() });
    }

    // -- restart ----------------------------------------------------------

    /// Re-adopt a `job-<id>.scope` that survived a daemon restart. `meta` is
    /// the record persisted when the job was admitted, if any; without it
    /// the job is assumed to be `job`-lane (it takes a slot).
    pub fn restore(&mut self, id: JobId, dir: PathBuf, meta: Option<JobInfo>, slice_now: Option<Counters>) {
        let mut info = meta.filter(|m| m.id == id).unwrap_or_else(|| JobInfo::new(id, Lane::Job, JobState::Running));
        if info.state != JobState::Paused {
            info.state = JobState::Running;
        }
        info.scope = Some(ration_cgroup::scope_unit_name(id));
        info.finished_at = None;
        if let Some(t) = &info.tool_use_id {
            self.by_tool_use.insert(t.clone(), id);
        }
        self.next_id = self.next_id.max(id + 1);
        let mut job = Job::new(info);
        job.scope_dir = Some(dir);
        job.slice_base = slice_now;
        self.jobs.insert(id, job);
        self.emit_job(id);
    }

    /// Re-register a session persisted by a previous run.
    pub fn restore_session(&mut self, info: SessionInfo, pid_start: Option<u64>) {
        self.sessions.start(
            SessionStart {
                session_id: info.session_id,
                cwd: info.cwd,
                claude_pid: info.claude_pid,
                started_at: info.started_at,
            },
            pid_start,
        );
    }

    // -- hook registration -------------------------------------------------

    pub fn register(&mut self, r: RegisterJob, now: UnixMillis) {
        self.registered.retain(|_, v| now.saturating_sub(v.at) < REGISTERED_TTL_MS);
        if self.registered.len() >= MAX_REGISTERED {
            if let Some(oldest) = self.registered.iter().min_by_key(|(_, v)| v.at).map(|(k, _)| k.clone()) {
                self.registered.remove(&oldest);
            }
        }
        // A job already running under this id (enter beat the hook): fill in.
        if let Some(&id) = self.by_tool_use.get(&r.tool_use_id) {
            if let Some(j) = self.jobs.get_mut(&id) {
                j.info.command = Some(truncate(&r.command));
                j.info.cwd = j.info.cwd.take().or(r.cwd);
                j.info.agent_type = j.info.agent_type.take().or(r.agent_type);
                // The hook's raw ids win over `enter`'s sanitized copies.
                j.info.session = r.session.or(j.info.session.take());
                j.info.agent = r.agent.or(j.info.agent.take());
                self.emit_job(id);
                return;
            }
        }
        self.registered.insert(r.tool_use_id.clone(), Registered { reg: r, at: now });
    }

    // -- enter / queue -----------------------------------------------------

    /// Number of `job`-lane jobs holding a slot (running or paused, not
    /// lingering).
    pub fn running_job_lane(&self) -> u32 {
        self.jobs.values().filter(|j| j.holds_slot()).count() as u32
    }

    /// Handle an `enter` request. `slice` is the slice's current stats.
    pub fn enter(
        &mut self,
        req: EnterRequest,
        now: UnixMillis,
        slice: Option<&CgroupStats>,
        notify: UnboundedSender<QueueMsg>,
    ) -> EnterOutcome {
        // §A4: a persistent shell would be adopted twice. Fail open.
        if req.shell_pid != 0
            && self
                .jobs
                .values()
                .any(|j| j.info.shell_pid == Some(req.shell_pid) && !j.info.state.is_terminal() && !j.info.lingering)
        {
            return EnterOutcome::Rejected(format!(
                "shell {} already belongs to a running job (persistent shell?)",
                req.shell_pid
            ));
        }

        // "Pause all" froze the slice, and a new scope under a frozen slice
        // is frozen too: the fast and service lanes must not wait, so they
        // run unconfined instead. (The job lane queues until resume.)
        if self.paused_all && !req.lane.is_queued() {
            return EnterOutcome::Rejected("all agent jobs are paused in ration".to_string());
        }

        let id = self.alloc_id();
        let mut info = JobInfo::new(id, req.lane, JobState::Queued);
        info.session = req.session;
        info.agent = req.agent;
        info.agent_type = req.agent_type;
        info.cwd = req.cwd;
        info.command = req.command.map(|c| truncate(&c));
        info.shell_pid = Some(req.shell_pid).filter(|p| *p != 0);
        info.queued_at = Some(now);
        if let Some(t) = req.tool_use_id {
            if let Some(r) = self.registered.remove(&t) {
                let r = r.reg;
                info.command = Some(truncate(&r.command));
                info.cwd = info.cwd.or(r.cwd);
                // The registration carries the hook's raw ids; `enter`'s
                // command-line copies are sanitized and capped at 64
                // characters (§A1), so they may not match `SessionEnd`.
                info.session = r.session.or(info.session);
                info.agent = r.agent.or(info.agent);
                info.agent_type = info.agent_type.or(r.agent_type);
            }
            self.by_tool_use.insert(t.clone(), id);
            info.tool_use_id = Some(t);
        }
        let lane = info.lane;
        self.jobs.insert(id, Job::new(info));

        // Fast/service lanes never wait; the job lane is admitted at once
        // only if nobody is ahead of it.
        let admit_now = !lane.is_queued()
            || (self.queue.is_empty()
                && !self.settling(slice, now)
                && decide(&self.thresholds, lane, self.running_job_lane(), slice, self.paused_all).is_admit());
        if admit_now {
            self.mark_admitted(id, now);
            self.emit_status(now);
            return EnterOutcome::Admitted(id);
        }
        let job = self.jobs.get_mut(&id).expect("just inserted");
        job.notify = Some(notify);
        self.queue.push(id, job.info.priority);
        let position = self.queue.position(id).unwrap_or(1);
        job.last_position = Some(position);
        self.emit_job(id);
        self.emit_queue_order();
        self.emit_status(now);
        EnterOutcome::Queued { id, position }
    }

    /// Whether a job-lane admission must wait for the previous one to show
    /// up in the slice's memory (see [`ADMIT_SETTLE_MS`]). Never applies
    /// with no job-lane job running (the starvation guard).
    fn settling(&self, slice: Option<&CgroupStats>, now: UnixMillis) -> bool {
        let Some(last) = self.last_job_admit else { return false };
        if now.saturating_sub(last) >= ADMIT_SETTLE_MS || self.running_job_lane() == 0 {
            return false;
        }
        let Some(s) = slice else { return false };
        let Some(high) = s.memory_high else { return false };
        let half_limit = (high as f64 * self.thresholds.admit_mem_fraction / 2.0) as u64;
        s.memory_in_use() >= half_limit
    }

    fn mark_admitted(&mut self, id: JobId, now: UnixMillis) {
        if self.jobs.get(&id).is_some_and(|j| j.info.lane.is_queued()) {
            self.last_job_admit = Some(now);
        }
        if let Some(j) = self.jobs.get_mut(&id) {
            j.info.state = JobState::Running;
            j.info.started_at = Some(now);
            j.notify = None;
            j.last_position = None;
        }
        self.emit_job(id);
    }

    /// Admit queued jobs while the head may start. Returns the admitted ids
    /// (their connections were sent [`QueueMsg::Admitted`]); heads whose
    /// connection is gone are cancelled instead.
    pub fn admission_pass(&mut self, slice: Option<&CgroupStats>, now: UnixMillis) -> Vec<JobId> {
        let mut admitted = Vec::new();
        let mut changed = false;
        while let Some(head) = self.queue.peek() {
            let Some(lane) = self.jobs.get(&head).map(|j| j.info.lane) else {
                self.queue.pop();
                changed = true;
                continue;
            };
            if lane.is_queued() && self.settling(slice, now) {
                break;
            }
            if !decide(&self.thresholds, lane, self.running_job_lane(), slice, self.paused_all).is_admit() {
                break;
            }
            self.queue.pop();
            changed = true;
            let delivered = self
                .jobs
                .get(&head)
                .and_then(|j| j.notify.as_ref())
                .is_some_and(|tx| tx.send(QueueMsg::Admitted).is_ok());
            if delivered {
                self.mark_admitted(head, now);
                admitted.push(head);
            } else {
                self.finish(head, JobState::Cancelled, now);
            }
        }
        if changed {
            self.send_positions();
            self.emit_queue_order();
            self.emit_status(now);
        }
        admitted
    }

    /// Tell every queued connection whose position changed. A closed
    /// channel is ignored here: its connection task cancels the job, and
    /// [`Core::admission_pass`] cancels it if it reaches the head first.
    fn send_positions(&mut self) {
        for (i, id) in self.queue.ids().into_iter().enumerate() {
            let pos = i as u32 + 1;
            if let Some(j) = self.jobs.get_mut(&id) {
                if j.last_position != Some(pos) {
                    j.last_position = Some(pos);
                    if let Some(tx) = &j.notify {
                        let _ = tx.send(QueueMsg::Position(pos));
                    }
                }
            }
        }
    }

    /// The `enter` client disconnected (or the reply failed) while queued.
    /// Returns whether a queued job was cancelled.
    pub fn cancel(&mut self, id: JobId, now: UnixMillis) -> bool {
        if !self.queue.remove(id) {
            return false;
        }
        self.finish(id, JobState::Cancelled, now);
        self.send_positions();
        self.emit_queue_order();
        self.emit_status(now);
        true
    }

    pub fn queue_len(&self) -> usize {
        self.queue.len()
    }

    // -- scopes ------------------------------------------------------------

    /// The scope for an admitted job now exists at `dir`. `shell_start` is
    /// the adopted shell's start time, for its liveness check.
    pub fn scope_ready(
        &mut self,
        id: JobId,
        dir: PathBuf,
        slice_now: Option<Counters>,
        shell_start: Option<u64>,
    ) -> bool {
        let Some(j) = self.jobs.get_mut(&id) else { return false };
        j.info.scope = Some(ration_cgroup::scope_unit_name(id));
        j.scope_dir = Some(dir);
        j.slice_base = slice_now;
        j.shell_start = shell_start;
        self.emit_job(id);
        true
    }

    /// Scope creation failed: the command runs unconfined, so release the
    /// slot. The job is recorded as finished without a scope.
    pub fn scope_failed(&mut self, id: JobId, now: UnixMillis) {
        if self.jobs.contains_key(&id) {
            self.finish(id, JobState::Finished, now);
            self.emit_status(now);
        }
    }

    /// Safety net for an `enter` connection that ended without resolving
    /// its job: cancel it if queued, or release it if admitted but still
    /// without a scope. Returns whether anything changed.
    pub fn release_unresolved(&mut self, id: JobId, now: UnixMillis) -> bool {
        if self.cancel(id, now) {
            return true;
        }
        match self.jobs.get(&id) {
            Some(j) if j.scope_dir.is_none() => {
                self.finish(id, JobState::Finished, now);
                self.emit_status(now);
                true
            }
            _ => false,
        }
    }

    /// Admitted jobs whose scope exists, for the watcher.
    pub fn watched(&self) -> Vec<WatchedScope> {
        let mut v: Vec<WatchedScope> = self
            .jobs
            .iter()
            .filter_map(|(id, j)| {
                let dir = j.scope_dir.clone()?;
                let shell = match (j.info.lingering, j.info.shell_pid) {
                    (false, Some(pid)) => Some((pid, j.shell_start)),
                    _ => None,
                };
                Some(WatchedScope { id: *id, dir, unit: ration_cgroup::scope_unit_name(*id), shell })
            })
            .collect();
        v.sort_by_key(|w| w.id);
        v
    }

    /// The slice's current `memory.high` (from the watcher's reading).
    pub fn set_slice_memory_high(&mut self, high: Option<u64>) {
        self.slice_memory_high = high;
    }

    /// Whether a job with peak memory `peak` used enough of the slice to
    /// share the blame for the slice's memory events: at least half of an
    /// even split of `MemoryHigh` between `max_jobs` jobs.
    fn contributed(&self, lane: Lane, peak: u64) -> bool {
        let Some(high) = self.slice_memory_high else { return false };
        let share = high / (2 * u64::from(self.thresholds.max_jobs.max(1)));
        lane != Lane::Fast && peak > 0 && peak >= share
    }

    /// Apply one watcher round: every watched scope's reading plus the
    /// slice's counters read *after* them, so any kill whose scope already
    /// vanished is included in `slice_now`. Reconciles OOM kills (see
    /// [`OomLedger`]) before applying the readings, so a job is finished
    /// (and its `QueryJob` waiters woken) with its kill already recorded.
    pub fn observe_round(
        &mut self,
        readings: Vec<(JobId, Observation)>,
        slice_now: Option<Counters>,
        now: UnixMillis,
    ) -> Vec<(JobId, Observed)> {
        for (id, obs) in &readings {
            if let (Observation::Sample { counters, .. }, Some(j)) = (obs, self.jobs.get(id)) {
                self.oom_ledger.scope_seen += counters.oom_kill.saturating_sub(j.scope_counters.oom_kill);
            }
        }
        if let Some(n) = slice_now {
            let base = *self.oom_ledger.slice_base.get_or_insert(n.oom_kill);
            self.oom_ledger.slice_seen = n.oom_kill.saturating_sub(base);
        }
        let l = &self.oom_ledger;
        let mut unexplained = l.slice_seen.saturating_sub(l.scope_seen + l.inferred);
        if unexplained > 0 {
            let mut gone: Vec<(u64, JobId)> = readings
                .iter()
                .filter(|(_, o)| *o == Observation::Gone)
                .filter_map(|(id, _)| self.jobs.get(id).map(|j| (j, *id)))
                .filter(|(j, _)| j.scope_dir.is_some() && j.scope_counters.oom_kill == 0 && j.inferred_oom_kill == 0)
                .map(|(j, id)| (j.peak, id))
                .collect();
            gone.sort_by_key(|g| std::cmp::Reverse(g.0));
            for (_, id) in gone {
                if unexplained == 0 {
                    break;
                }
                if let Some(j) = self.jobs.get_mut(&id) {
                    j.inferred_oom_kill = 1;
                    self.oom_ledger.inferred += 1;
                    unexplained -= 1;
                }
            }
        }
        readings
            .into_iter()
            .map(|(id, obs)| (id, self.observe(id, obs, slice_now, now)))
            .collect()
    }

    /// Apply a reading of a job's scope.
    pub fn observe(&mut self, id: JobId, obs: Observation, slice_now: Option<Counters>, now: UnixMillis) -> Observed {
        let Some(j) = self.jobs.get(&id) else { return Observed::Unchanged };
        if j.scope_dir.is_none() {
            return Observed::Unchanged;
        }
        let peak = match obs {
            Observation::Sample { peak, .. } => j.peak.max(peak),
            Observation::Gone => j.peak,
        };
        let attribute = self.contributed(j.info.lane, peak);
        let Some(j) = self.jobs.get_mut(&id) else { return Observed::Unchanged };
        j.peak = peak;
        let (done, shell_gone) = match obs {
            Observation::Sample { counters, populated, shell_alive, .. } => {
                j.scope_counters = j.scope_counters.max_with(counters);
                (populated == Some(false), shell_alive == Some(false))
            }
            Observation::Gone => (true, false),
        };
        if let (Some(n), Some(b)) = (slice_now, j.slice_base) {
            j.slice_delta = Some(n.delta_since(b));
        }
        let mut own = j.scope_counters;
        own.oom_kill += j.inferred_oom_kill;
        let limits = limit_events(own, j.slice_delta, attribute);
        let mut changed = limits != j.info.limits;
        j.info.limits = limits;
        if done {
            let state = if j.kill_requested { JobState::Killed } else { JobState::Finished };
            self.finish(id, state, now);
            self.emit_status(now);
            return Observed::Finished;
        }
        let mut result = Observed::Unchanged;
        if shell_gone && !j.info.lingering {
            // The command's shell is done but something it started lives
            // on in the scope: stop counting it toward max_jobs (§5 says the
            // queue can never wedge), keep watching it for cleanup.
            j.info.lingering = true;
            changed = true;
            result = Observed::Lingering;
        }
        if changed {
            self.emit_job(id);
        }
        if result == Observed::Lingering {
            self.emit_status(now);
        }
        result
    }

    /// Move a job to its terminal state and into the history ring.
    fn finish(&mut self, id: JobId, state: JobState, now: UnixMillis) {
        let Some(mut j) = self.jobs.remove(&id) else { return };
        self.queue.remove(id);
        j.info.state = state;
        j.info.finished_at = Some(now);
        let info = j.info;
        self.outbox.updates.push(Update::Job { job: info.clone() });
        self.outbox.finished.push(info.clone());
        self.recent.push_front(info);
        while self.recent.len() > self.history_size.max(1) {
            if let Some(old) = self.recent.pop_back() {
                if let Some(t) = &old.tool_use_id {
                    if self.by_tool_use.get(t) == Some(&old.id) {
                        self.by_tool_use.remove(t);
                    }
                }
                self.outbox.updates.push(Update::JobRemoved { id: old.id });
            }
        }
    }

    // -- control -----------------------------------------------------------

    /// Prepare to kill a job: queued jobs are removed from the queue and
    /// recorded as killed (returns `Ok(None)`; their connection task sees the
    /// channel close and ends the waiting shell); admitted ones are marked
    /// and returned for stopping.
    pub fn request_kill(&mut self, id: JobId, now: UnixMillis) -> Result<Option<StopTarget>, String> {
        if self.queue.remove(id) {
            self.finish(id, JobState::Killed, now);
            self.send_positions();
            self.emit_queue_order();
            self.emit_status(now);
            return Ok(None);
        }
        let j = self.jobs.get_mut(&id).ok_or_else(|| format!("no running job {id}"))?;
        let Some(dir) = j.scope_dir.clone() else {
            return Err(format!("job {id} has no scope yet"));
        };
        j.kill_requested = true;
        Ok(Some(StopTarget { id, unit: ration_cgroup::scope_unit_name(id), dir }))
    }

    /// The scope directory of an admitted job, for pause/resume.
    pub fn scope_dir(&self, id: JobId) -> Result<PathBuf, String> {
        let j = self.jobs.get(&id).ok_or_else(|| format!("no running job {id}"))?;
        j.scope_dir.clone().ok_or_else(|| format!("job {id} has no scope yet"))
    }

    pub fn set_paused(&mut self, id: JobId, paused: bool) {
        if let Some(j) = self.jobs.get_mut(&id) {
            if j.is_admitted() {
                j.info.state = if paused { JobState::Paused } else { JobState::Running };
                self.emit_job(id);
            }
        }
    }

    pub fn set_paused_all(&mut self, paused: bool, now: UnixMillis) {
        self.paused_all = paused;
        self.emit_status(now);
    }

    #[allow(dead_code)] // used by tests / kept as API
    pub fn paused_all(&self) -> bool {
        self.paused_all
    }

    // -- sessions ----------------------------------------------------------

    pub fn session_start(&mut self, s: SessionStart, pid_start: Option<u64>, now: UnixMillis) {
        let info = self.sessions.start(s, pid_start);
        self.outbox.updates.push(Update::Session { session: info });
        self.emit_status(now);
    }

    /// End a session: returns its admitted jobs to stop (marked as killed).
    pub fn session_end(&mut self, session_id: &str, now: UnixMillis) -> Vec<StopTarget> {
        if self.sessions.end(session_id) {
            self.outbox.updates.push(Update::SessionEnded { session_id: session_id.to_string() });
            self.emit_status(now);
        }
        // A job whose `enter` was never matched to a registration only has
        // the sanitized, length-capped id from the command line (§A1).
        let sanitized = crate::hook::sanitize_arg(session_id);
        let mut targets = Vec::new();
        for (id, j) in self.jobs.iter_mut() {
            let ours = j.info.session.as_deref().is_some_and(|s| s == session_id || s == sanitized);
            if ours && j.is_admitted() {
                if let Some(dir) = j.scope_dir.clone() {
                    j.kill_requested = true;
                    targets.push(StopTarget { id: *id, unit: ration_cgroup::scope_unit_name(*id), dir });
                }
            }
        }
        targets.sort_by_key(|t| t.id);
        targets
    }

    pub fn sessions(&self) -> &Sessions {
        &self.sessions
    }

    /// Restore "pause all" found in effect at startup (the slice is still
    /// frozen from before a restart).
    pub fn restore_paused_all(&mut self, paused: bool) {
        self.paused_all = paused;
    }

    // -- queries -----------------------------------------------------------

    pub fn job(&self, id: JobId) -> Option<JobInfo> {
        self.jobs
            .get(&id)
            .map(|j| j.info.clone())
            .or_else(|| self.recent.iter().find(|j| j.id == id).cloned())
    }

    /// Look up by tool-use id: live jobs first, then history.
    pub fn job_by_tool_use(&self, tool_use_id: &str) -> Option<JobInfo> {
        let id = *self.by_tool_use.get(tool_use_id)?;
        self.job(id)
    }

    pub fn status(&self, now: UnixMillis) -> StatusInfo {
        let mut running = 0;
        let mut service = 0;
        let mut fast = 0;
        for j in self.jobs.values().filter(|j| j.is_admitted()) {
            match j.info.lane {
                Lane::Job if j.info.lingering => {}
                Lane::Job => running += 1,
                Lane::Service => service += 1,
                Lane::Fast => fast += 1,
            }
        }
        StatusInfo {
            version: env!("CARGO_PKG_VERSION").to_string(),
            daemon_proto: PROTO_VERSION,
            daemon_pid: self.daemon_pid,
            uptime_secs: now.saturating_sub(self.started_at) / 1000,
            slice: self.slice.clone(),
            max_jobs: self.thresholds.max_jobs,
            running_jobs: running,
            queued_jobs: self.queue.len() as u32,
            service_jobs: service,
            fast_jobs: fast,
            sessions: self.sessions.len() as u32,
            paused_all: self.paused_all,
        }
    }

    pub fn snapshot(&self, now: UnixMillis) -> Snapshot {
        let queue = self.queue.ids().iter().filter_map(|id| self.jobs.get(id)).map(|j| j.info.clone()).collect();
        let mut running: Vec<JobInfo> =
            self.jobs.values().filter(|j| j.is_admitted()).map(|j| j.info.clone()).collect();
        running.sort_by_key(|j| j.id);
        Snapshot {
            status: self.status(now),
            queue,
            running,
            recent: self.recent.iter().cloned().collect(),
            sessions: self.sessions.list(),
        }
    }

    #[allow(dead_code)] // used by tests / kept as API
    pub fn session_list(&self) -> Vec<SessionInfo> {
        self.sessions.list()
    }
}

fn truncate(s: &str) -> String {
    match s.char_indices().nth(MAX_COMMAND_CHARS) {
        Some((i, _)) => format!("{}…", &s[..i]),
        None => s.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};

    fn cfg(max_jobs: u32) -> Config {
        Config { max_jobs, history_size: 3, cpus: "0-1".into(), ..Config::default() }
    }

    fn req(pid: u32, lane: Lane, tuid: Option<&str>) -> EnterRequest {
        EnterRequest {
            session: Some("s1".into()),
            agent: None,
            agent_type: None,
            tool_use_id: tuid.map(Into::into),
            lane,
            cwd: Some("/p".into()),
            shell_pid: pid,
            command: Some("preview".into()),
        }
    }

    fn enter(c: &mut Core, pid: u32, lane: Lane) -> (EnterOutcome, UnboundedReceiver<QueueMsg>) {
        let (tx, rx) = unbounded_channel();
        (c.enter(req(pid, lane, None), 0, None, tx), rx)
    }

    fn admit_with_scope(c: &mut Core, id: JobId) {
        assert!(c.scope_ready(id, PathBuf::from(format!("/fake/job-{id}.scope")), None, None));
    }

    fn sample(counters: Counters, populated: bool, peak: u64, shell_alive: Option<bool>) -> Observation {
        Observation::Sample { counters, populated: Some(populated), peak, shell_alive }
    }

    fn exit(c: &mut Core, id: JobId) -> bool {
        c.observe(id, sample(Counters::default(), false, 0, None), None, 5) == Observed::Finished
    }

    #[test]
    fn slots_queue_and_free() {
        let mut c = Core::new(&cfg(2), "rationdev.slice", 1, 0);
        let (a, _) = enter(&mut c, 100, Lane::Job);
        let (b, _) = enter(&mut c, 101, Lane::Job);
        assert_eq!(a, EnterOutcome::Admitted(1));
        assert_eq!(b, EnterOutcome::Admitted(2));
        let (q1, mut rx1) = enter(&mut c, 102, Lane::Job);
        let (q2, mut rx2) = enter(&mut c, 103, Lane::Job);
        assert_eq!(q1, EnterOutcome::Queued { id: 3, position: 1 });
        assert_eq!(q2, EnterOutcome::Queued { id: 4, position: 2 });
        // Fast and service lanes bypass the full queue and take no slot.
        assert_eq!(enter(&mut c, 104, Lane::Fast).0, EnterOutcome::Admitted(5));
        assert_eq!(enter(&mut c, 105, Lane::Service).0, EnterOutcome::Admitted(6));
        assert_eq!(c.running_job_lane(), 2);
        let st = c.status(0);
        assert_eq!((st.running_jobs, st.queued_jobs, st.fast_jobs, st.service_jobs), (2, 2, 1, 1));

        // Nothing frees up: pass admits nobody.
        assert!(c.admission_pass(None, 1).is_empty());
        admit_with_scope(&mut c, 1);
        assert!(exit(&mut c, 1));
        assert_eq!(c.admission_pass(None, 6), vec![3]);
        assert_eq!(rx1.try_recv().unwrap(), QueueMsg::Admitted);
        assert_eq!(rx2.try_recv().unwrap(), QueueMsg::Position(1));
        assert_eq!(c.job(3).unwrap().state, JobState::Running);
        assert_eq!(c.job(1).unwrap().state, JobState::Finished);
        assert_eq!(c.queue_len(), 1);
    }

    #[test]
    fn newcomer_does_not_jump_the_queue() {
        let mut c = Core::new(&cfg(1), "s.slice", 1, 0);
        enter(&mut c, 1, Lane::Job);
        let (_q, _rx) = enter(&mut c, 2, Lane::Job);
        admit_with_scope(&mut c, 1);
        exit(&mut c, 1);
        // A slot is free but job 2 is waiting: job 3 must queue behind it.
        let (o, _rx3) = enter(&mut c, 3, Lane::Job);
        assert_eq!(o, EnterOutcome::Queued { id: 3, position: 2 });
        assert_eq!(c.admission_pass(None, 1), vec![2]);
    }

    #[test]
    fn cancellation_on_disconnect() {
        let mut c = Core::new(&cfg(1), "s.slice", 1, 0);
        enter(&mut c, 1, Lane::Job);
        let (o2, rx2) = enter(&mut c, 2, Lane::Job);
        let (o3, mut rx3) = enter(&mut c, 3, Lane::Job);
        assert!(matches!(o2, EnterOutcome::Queued { id: 2, .. }));
        assert!(matches!(o3, EnterOutcome::Queued { id: 3, position: 2 }));

        // Explicit cancel (connection task saw EOF) of a queued job.
        let (_o4, _rx4) = enter(&mut c, 4, Lane::Job);
        assert!(c.cancel(4, 1));
        assert!(!c.cancel(4, 1));
        assert_eq!(c.job(4).unwrap().state, JobState::Cancelled);

        // Job 2's receiver is dropped: when the slot frees, it is cancelled
        // and job 3 is admitted instead.
        drop(rx2);
        admit_with_scope(&mut c, 1);
        exit(&mut c, 1);
        assert_eq!(c.admission_pass(None, 2), vec![3]);
        assert_eq!(rx3.try_recv().unwrap(), QueueMsg::Admitted);
        assert_eq!(c.job(2).unwrap().state, JobState::Cancelled);
        assert_eq!(c.queue_len(), 0);
        let out = c.take_outbox();
        let finished: Vec<(JobId, JobState)> = out.finished.iter().map(|j| (j.id, j.state)).collect();
        assert_eq!(finished, vec![(4, JobState::Cancelled), (1, JobState::Finished), (2, JobState::Cancelled)]);
    }

    #[test]
    fn kill_of_queued_job_cancels_it() {
        let mut c = Core::new(&cfg(1), "s.slice", 1, 0);
        enter(&mut c, 1, Lane::Job);
        let (_o, _rx) = enter(&mut c, 2, Lane::Job);
        assert_eq!(c.request_kill(2, 0), Ok(None));
        assert_eq!(c.job(2).unwrap().state, JobState::Killed);
        assert_eq!(c.queue_len(), 0);
        // Job 1 has no scope yet.
        assert!(c.request_kill(1, 0).is_err());
        admit_with_scope(&mut c, 1);
        let t = c.request_kill(1, 0).unwrap().unwrap();
        assert_eq!(t.unit, "job-1.scope");
        assert_eq!(c.observe(1, Observation::Gone, None, 3), Observed::Finished);
        assert_eq!(c.job(1).unwrap().state, JobState::Killed);
    }

    #[test]
    fn persistent_shell_is_rejected() {
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        enter(&mut c, 77, Lane::Job);
        assert!(matches!(enter(&mut c, 77, Lane::Fast).0, EnterOutcome::Rejected(_)));
    }

    #[test]
    fn registration_merges_by_tool_use_id() {
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        c.register(
            RegisterJob {
                session: Some("s1".into()),
                agent: Some("a".into()),
                agent_type: Some("Explore".into()),
                tool_use_id: "toolu_1".into(),
                lane: Lane::Job,
                cwd: Some("/x".into()),
                command: "cargo build --release".into(),
                run_in_background: false,
            },
            0,
        );
        let (tx, _rx) = unbounded_channel();
        let o = c.enter(req(9, Lane::Job, Some("toolu_1")), 1, None, tx);
        assert_eq!(o, EnterOutcome::Admitted(1));
        let j = c.job_by_tool_use("toolu_1").unwrap();
        assert_eq!(j.command.as_deref(), Some("cargo build --release"));
        assert_eq!(j.agent_type.as_deref(), Some("Explore"));
        assert_eq!(j.cwd.as_deref(), Some("/p"));
        assert!(c.job_by_tool_use("toolu_x").is_none());
    }

    #[test]
    fn long_session_ids_are_matched_at_session_end() {
        let long = format!("{}.agent/x", "s".repeat(70));
        let reg = |tuid: &str| RegisterJob {
            session: Some(long.clone()),
            agent: None,
            agent_type: None,
            tool_use_id: tuid.into(),
            lane: Lane::Job,
            cwd: None,
            command: "sleep 100".into(),
            run_in_background: false,
        };
        let short = crate::hook::sanitize_arg(&long);
        assert_ne!(short, long);
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        let enter_as = |c: &mut Core, pid: u32, tuid: &str| {
            let (tx, _rx) = unbounded_channel();
            let mut r = req(pid, Lane::Job, Some(tuid));
            r.session = Some(short.clone());
            let EnterOutcome::Admitted(id) = c.enter(r, 0, None, tx) else { panic!() };
            c.scope_ready(id, PathBuf::from(format!("/fake/{id}")), None, None);
            id
        };
        // Registered before enter, after enter, and never registered.
        c.register(reg("t1"), 0);
        let a = enter_as(&mut c, 1, "t1");
        let b = enter_as(&mut c, 2, "t2");
        c.register(reg("t2"), 0);
        let d = enter_as(&mut c, 3, "t3");
        assert_eq!(c.job(a).unwrap().session.as_deref(), Some(long.as_str()));
        assert_eq!(c.job(b).unwrap().session.as_deref(), Some(long.as_str()));
        assert_eq!(c.job(d).unwrap().session.as_deref(), Some(short.as_str()));
        let ids: Vec<_> = c.session_end(&long, 1).into_iter().map(|t| t.id).collect();
        assert_eq!(ids, vec![a, b, d]);
    }

    /// Once the slice is half way to the memory limit, a freed slot lets in
    /// one queued job per settle period, not every queued job at once.
    #[test]
    fn admission_settles_between_jobs_under_memory_load() {
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        const M: u64 = 1 << 20;
        let stats = |in_use: u64| CgroupStats { memory_current: in_use, memory_high: Some(1024 * M), ..Default::default() };
        let light = stats(100 * M);
        let busy = stats(500 * M); // above half of 0.8 × 1G
        // Light load: back-to-back admissions.
        let (tx, _r1) = unbounded_channel();
        assert!(matches!(c.enter(req(1, Lane::Job, None), 0, Some(&light), tx), EnterOutcome::Admitted(_)));
        let (tx, _r2) = unbounded_channel();
        assert!(matches!(c.enter(req(2, Lane::Job, None), 10, Some(&light), tx), EnterOutcome::Admitted(_)));
        // Busy: the next one queues until the settle period has passed...
        let (tx, _r3) = unbounded_channel();
        assert!(matches!(c.enter(req(3, Lane::Job, None), 20, Some(&busy), tx), EnterOutcome::Queued { .. }));
        let (tx, _r4) = unbounded_channel();
        assert!(matches!(c.enter(req(4, Lane::Job, None), 30, Some(&busy), tx), EnterOutcome::Queued { .. }));
        assert!(c.admission_pass(Some(&busy), 500).is_empty());
        // ...then admits exactly one per pass.
        assert_eq!(c.admission_pass(Some(&busy), 1010).len(), 1);
        assert!(c.admission_pass(Some(&busy), 1500).is_empty());
        assert_eq!(c.admission_pass(Some(&busy), 2020).len(), 1);
        // Fast lane never settles.
        let (tx, _r5) = unbounded_channel();
        assert!(matches!(c.enter(req(5, Lane::Fast, None), 2030, Some(&busy), tx), EnterOutcome::Admitted(_)));
    }

    /// The slice counted an OOM kill but the victim's scope vanished before
    /// its own counter was read: the kill goes to the job whose scope
    /// vanished (largest first), never to a job whose final reading was
    /// clean, and a kill already seen in a scope is not counted twice.
    #[test]
    fn oom_kill_missed_in_a_vanished_scope_is_attributed_from_the_slice() {
        let mut c = Core::new(&Config { history_size: 10, ..cfg(4) }, "s.slice", 1, 0);
        let mut ids = Vec::new();
        for pid in 1..=3 {
            let (tx, _rx) = unbounded_channel();
            match c.enter(req(pid, Lane::Job, Some(&format!("t{pid}"))), 0, None, tx) {
                EnterOutcome::Admitted(id) => ids.push(id),
                o => panic!("{o:?}"),
            }
        }
        const M: u64 = 1 << 20;
        let zero = Counters::default();
        let kills = |n| Counters { oom_kill: n, ..Default::default() };
        for &id in &ids {
            c.scope_ready(id, PathBuf::from(format!("/fake/{id}")), Some(zero), None);
        }
        // Round 1: everyone running, slice clean (sets the baseline).
        let r: Vec<_> = vec![
            (ids[0], sample(zero, true, 900 * M, Some(true))),
            (ids[1], sample(zero, true, 250 * M, Some(true))),
            (ids[2], sample(zero, true, 300 * M, Some(true))),
        ];
        c.observe_round(r, Some(zero), 1);

        // Round 2: the slice counted 2 kills. Job 0 vanished without a
        // final reading; job 1 finished cleanly; job 2 shows one kill in its
        // own counter.
        let r = vec![
            (ids[0], Observation::Gone),
            (ids[1], sample(zero, false, 250 * M, None)),
            (ids[2], sample(kills(1), false, 300 * M, None)),
        ];
        c.observe_round(r, Some(kills(2)), 2);
        // A later vanished job gets nothing: both kills are accounted for.
        let (tx, _rx) = unbounded_channel();
        let EnterOutcome::Admitted(late) = c.enter(req(9, Lane::Job, Some("t9")), 3, None, tx) else { panic!() };
        c.scope_ready(late, PathBuf::from("/fake/late"), Some(zero), None);
        c.observe_round(vec![(late, Observation::Gone)], Some(kills(2)), 4);
        assert_eq!(c.job_by_tool_use("t9").unwrap().limits.oom_kill, 0, "no unexplained kills left");
        let oom = |t: &str| c.job_by_tool_use(t).unwrap().limits.oom_kill;
        assert_eq!(oom("t1"), 1, "the vanished, biggest job gets the unexplained kill");
        assert_eq!(oom("t2"), 0, "a clean final reading is never blamed");
        assert_eq!(oom("t3"), 1, "its own kill");
    }

    #[test]
    fn torn_reading_does_not_erase_a_seen_oom_kill() {
        // Stress-test regression: a scope removed part way through a read
        // came back with zeroed counters, overwriting the kill an earlier
        // reading saw; the ledger had already counted it, so nothing
        // re-inferred it and Claude was told "reached the limit" instead.
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        let (tx, _rx) = unbounded_channel();
        let EnterOutcome::Admitted(id) = c.enter(req(7, Lane::Job, Some("t7")), 0, None, tx) else { panic!() };
        let zero = Counters::default();
        let killed = Counters { oom: 1, oom_kill: 1, max: 37, ..Default::default() };
        c.scope_ready(id, PathBuf::from("/fake/7"), Some(zero), None);
        c.observe_round(vec![(id, sample(zero, true, 1 << 20, Some(true)))], Some(zero), 1);
        c.observe_round(vec![(id, sample(killed, true, 1 << 30, Some(true)))], Some(killed), 2);
        let torn = Observation::Sample { counters: zero, populated: None, peak: 0, shell_alive: Some(true) };
        c.observe_round(vec![(id, torn)], Some(killed), 3);
        c.observe_round(vec![(id, Observation::Gone)], Some(killed), 4);
        let j = c.job_by_tool_use("t7").unwrap();
        assert!(j.state.is_terminal());
        assert_eq!(j.limits.oom_kill, 1, "{:?}", j.limits);
        assert!(j.limits.oom_killed());
    }

    #[test]
    fn limit_events_and_history_ring() {
        let mut c = Core::new(&cfg(5), "s.slice", 1, 0);
        let mut ids = Vec::new();
        for pid in 1..=5 {
            let (tx, _rx) = unbounded_channel();
            let tuid = format!("t{pid}");
            match c.enter(req(pid, Lane::Job, Some(&tuid)), 0, None, tx) {
                EnterOutcome::Admitted(id) => ids.push(id),
                o => panic!("{o:?}"),
            }
        }
        const G: u64 = 1 << 30;
        c.set_slice_memory_high(Some(16 * G));
        let base = Counters { high: 10, max: 2, oom: 0, oom_kill: 0, nr_throttled: 100 };
        let slice_now = Counters { high: 15, max: 3, oom: 1, oom_kill: 1, nr_throttled: 160 };
        let own = Counters { oom_kill: 1, oom: 1, ..Default::default() };
        // Job 1 used 6G of a 16G slice (share threshold 16G/(2×5) = 1.6G):
        // it shares the blame for the slice's events.
        c.scope_ready(1, PathBuf::from("/fake/1"), Some(base), None);
        assert_eq!(c.observe(1, sample(own, true, 6 * G, None), Some(slice_now), 1), Observed::Unchanged);
        // Scope vanished: limits from the last sample are kept.
        assert_eq!(c.observe(1, Observation::Gone, None, 2), Observed::Finished);
        let j = c.job_by_tool_use("t1").unwrap();
        assert_eq!(j.state, JobState::Finished);
        assert_eq!(j.limits, LimitEvents { oom_kill: 1, oom: 1, max: 1, high: 5, nr_throttled: 60 });
        assert!(j.limits.oom_killed());

        // Job 2 used 50M while the slice hit its limits: only its own
        // counters count, so no misleading "you hit the limit" message.
        c.scope_ready(2, PathBuf::from("/fake/2"), Some(base), None);
        c.observe(2, sample(Counters::default(), true, 50 << 20, None), Some(slice_now), 3);
        assert_eq!(c.job(2).unwrap().limits, LimitEvents::default());
        exit(&mut c, 2);

        for id in 3..=5 {
            c.scope_ready(id, PathBuf::from("/fake"), None, None);
            exit(&mut c, id);
        }
        // history_size = 3: job 1 dropped from the ring (and its index).
        let snap = c.snapshot(9);
        assert_eq!(snap.recent.iter().map(|j| j.id).collect::<Vec<_>>(), vec![5, 4, 3]);
        assert!(c.job_by_tool_use("t1").is_none());
        let removed: Vec<_> = c
            .take_outbox()
            .updates
            .into_iter()
            .filter_map(|u| match u {
                Update::JobRemoved { id } => Some(id),
                _ => None,
            })
            .collect();
        assert_eq!(removed, vec![1, 2]);
    }

    #[test]
    fn unresolved_connection_is_released() {
        let mut c = Core::new(&cfg(1), "s.slice", 1, 0);
        enter(&mut c, 1, Lane::Job);
        let (_o, _rx) = enter(&mut c, 2, Lane::Job);
        // Admitted, no scope: released.
        assert!(c.release_unresolved(1, 1));
        assert_eq!(c.running_job_lane(), 0);
        // Queued: cancelled.
        assert!(c.release_unresolved(2, 1));
        assert_eq!(c.job(2).unwrap().state, JobState::Cancelled);
        // Scoped jobs are left to the watcher.
        enter(&mut c, 3, Lane::Job);
        admit_with_scope(&mut c, 3);
        assert!(!c.release_unresolved(3, 1));
        assert_eq!(c.running_job_lane(), 1);
    }

    #[test]
    fn scope_failure_frees_the_slot() {
        let mut c = Core::new(&cfg(1), "s.slice", 1, 0);
        enter(&mut c, 1, Lane::Job);
        let (_o, mut rx) = enter(&mut c, 2, Lane::Job);
        c.scope_failed(1, 1);
        assert_eq!(c.running_job_lane(), 0);
        assert_eq!(c.admission_pass(None, 1), vec![2]);
        assert_eq!(rx.try_recv().unwrap(), QueueMsg::Admitted);
    }

    #[test]
    fn restart_ids_continue_above_survivors() {
        assert_eq!(next_job_id(&[], None), 1);
        assert_eq!(next_job_id(&[3, 41, 7], None), 42);
        assert_eq!(next_job_id(&[3], Some(100)), 101);
        assert_eq!(next_job_id(&[500], Some(100)), 501);
        assert_eq!(next_job_id(&[], Some(0)), 1);

        let mut c = Core::new(&cfg(1), "s.slice", next_job_id(&[41, 7], None), 0);
        let mut meta = JobInfo::new(41, Lane::Service, JobState::Running);
        meta.tool_use_id = Some("tu41".into());
        c.restore(7, PathBuf::from("/fake/job-7.scope"), None, None);
        c.restore(41, PathBuf::from("/fake/job-41.scope"), Some(meta), None);
        assert_eq!(c.peek_next_id(), 42);
        // job 7 has no metadata: assumed job lane, so the one slot is taken.
        assert_eq!(c.running_job_lane(), 1);
        assert_eq!(c.job_by_tool_use("tu41").unwrap().lane, Lane::Service);
        let (o, _rx) = enter(&mut c, 9, Lane::Job);
        assert_eq!(o, EnterOutcome::Queued { id: 42, position: 1 });
        assert_eq!(c.watched().len(), 2);
    }

    #[test]
    fn pause_all_holds_queue_and_sessions_cleanup() {
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        c.session_start(
            SessionStart { session_id: "s1".into(), cwd: Some("/a/proj".into()), claude_pid: None, started_at: 0 },
            None,
            0,
        );
        enter(&mut c, 1, Lane::Job);
        admit_with_scope(&mut c, 1);
        c.set_paused_all(true, 0);
        let (o, mut rx) = enter(&mut c, 2, Lane::Job);
        assert!(matches!(o, EnterOutcome::Queued { .. }));
        assert!(c.admission_pass(None, 0).is_empty());
        c.set_paused_all(false, 0);
        assert_eq!(c.admission_pass(None, 0), vec![2]);
        assert_eq!(rx.try_recv().unwrap(), QueueMsg::Admitted);

        // Session end stops job 1 (scope exists), not job 2 (no scope yet).
        let t = c.session_end("s1", 1);
        assert_eq!(t.iter().map(|t| t.id).collect::<Vec<_>>(), vec![1]);
        assert_eq!(c.sessions().len(), 0);
        c.observe(1, Observation::Gone, None, 2);
        assert_eq!(c.job(1).unwrap().state, JobState::Killed);
    }

    #[test]
    fn pause_all_rejects_fast_and_service_lanes() {
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        c.restore_paused_all(true);
        assert!(c.paused_all());
        assert!(matches!(enter(&mut c, 1, Lane::Fast).0, EnterOutcome::Rejected(_)));
        assert!(matches!(enter(&mut c, 2, Lane::Service).0, EnterOutcome::Rejected(_)));
        assert!(matches!(enter(&mut c, 3, Lane::Job).0, EnterOutcome::Queued { .. }));
        c.set_paused_all(false, 0);
        assert!(matches!(enter(&mut c, 4, Lane::Fast).0, EnterOutcome::Admitted(_)));
    }

    #[test]
    fn exited_shell_with_leftovers_frees_the_slot() {
        let mut c = Core::new(&cfg(1), "s.slice", 1, 0);
        enter(&mut c, 10, Lane::Job);
        c.scope_ready(1, PathBuf::from("/fake/job-1.scope"), None, Some(777));
        let (o, mut rx) = enter(&mut c, 11, Lane::Job);
        assert!(matches!(o, EnterOutcome::Queued { id: 2, .. }));
        assert_eq!(c.watched()[0].shell, Some((10, Some(777))));

        // Shell alive: nothing changes.
        assert_eq!(c.observe(1, sample(Counters::default(), true, 0, Some(true)), None, 1), Observed::Unchanged);
        assert_eq!(c.running_job_lane(), 1);
        // Shell gone, a daemon it started keeps the scope populated.
        assert_eq!(c.observe(1, sample(Counters::default(), true, 0, Some(false)), None, 2), Observed::Lingering);
        assert_eq!(c.running_job_lane(), 0);
        assert!(c.job(1).unwrap().lingering);
        assert_eq!(c.status(2).running_jobs, 0);
        assert_eq!(c.watched()[0].shell, None);
        assert_eq!(c.admission_pass(None, 3), vec![2]);
        assert_eq!(rx.try_recv().unwrap(), QueueMsg::Admitted);
        // A new shell reusing pid 10 is not mistaken for a persistent shell.
        assert!(matches!(enter(&mut c, 10, Lane::Fast).0, EnterOutcome::Admitted(_)));
        // The lingering scope is still watched and finishes when it empties.
        assert_eq!(c.observe(1, sample(Counters::default(), true, 0, Some(false)), None, 4), Observed::Unchanged);
        assert!(exit(&mut c, 1));
        assert_eq!(c.job(1).unwrap().state, JobState::Finished);
    }

    #[test]
    fn slice_events_are_not_blamed_on_fast_lane_or_without_a_limit() {
        let mut c = Core::new(&cfg(4), "s.slice", 1, 0);
        let slice_now = Counters { high: 40, max: 3, ..Default::default() };
        enter(&mut c, 1, Lane::Fast);
        c.scope_ready(1, PathBuf::from("/fake/1"), Some(Counters::default()), None);
        c.set_slice_memory_high(Some(1 << 30));
        c.observe(1, sample(Counters::default(), true, 1 << 30, None), Some(slice_now), 1);
        assert_eq!(c.job(1).unwrap().limits, LimitEvents::default());
        // Unknown slice MemoryHigh: no attribution either.
        enter(&mut c, 2, Lane::Job);
        c.scope_ready(2, PathBuf::from("/fake/2"), Some(Counters::default()), None);
        c.set_slice_memory_high(None);
        c.observe(2, sample(Counters { high: 2, ..Default::default() }, true, 1 << 30, None), Some(slice_now), 1);
        assert_eq!(c.job(2).unwrap().limits, LimitEvents { high: 2, ..Default::default() });
    }
}
