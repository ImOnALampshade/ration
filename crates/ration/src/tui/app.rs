//! TUI application state and input handling (DESIGN.md §6).
//!
//! Tabs Running / Queued / Services / Recent / All; detail view on `Enter`; keys
//! `k` kill (confirm), `p`/`r` pause/resume, `P` pause/resume all, `L` edit
//! slice limits live, `/` filter, `Tab` switch tab, `q` quit.
//!
//! Everything here is pure: key handling returns an [`Action`] for the event
//! loop to execute, and data arrives through [`App::apply_snapshot`],
//! [`App::apply_update`] and [`App::apply_sample`].

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use ration_cgroup::{CgroupStats, UnitProperty};
use ration_proto::{JobId, JobInfo, JobState, Lane, SessionInfo, Snapshot, StatusInfo, Update};

use super::fmt;

/// Number of samples kept for the detail sparklines.
pub const HISTORY_LEN: usize = 120;

/// The job tabs. `All` lists every job, in the order of the other tabs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tab {
    Running,
    Queued,
    Services,
    Recent,
    All,
}

impl Tab {
    pub const ALL: [Tab; 5] = [Tab::Running, Tab::Queued, Tab::Services, Tab::Recent, Tab::All];

    pub fn title(self) -> &'static str {
        match self {
            Tab::Running => "Running",
            Tab::Queued => "Queued",
            Tab::Services => "Services",
            Tab::Recent => "Recent",
            Tab::All => "All",
        }
    }

    pub fn index(self) -> usize {
        Tab::ALL.iter().position(|t| *t == self).unwrap_or(0)
    }

    pub fn next(self) -> Tab {
        Tab::ALL[(self.index() + 1) % Tab::ALL.len()]
    }

    pub fn prev(self) -> Tab {
        Tab::ALL[(self.index() + Tab::ALL.len() - 1) % Tab::ALL.len()]
    }
}

/// One cgroup sample (slice plus every job scope), taken by the event loop.
#[derive(Debug, Clone, Default)]
pub struct Sample {
    /// Monotonic microseconds, used for CPU deltas.
    pub at_us: u64,
    pub slice: Option<CgroupStats>,
    /// CPU quota of the slice in cores (`cpu.max`), or the online CPU count.
    pub quota_cores: Option<f64>,
    pub scopes: Vec<(JobId, CgroupStats)>,
}

/// Live stats of one job scope.
#[derive(Debug, Clone, Default)]
pub struct Live {
    pub mem: u64,
    pub pids: u64,
    /// 100 = one core fully used.
    pub cpu_pct: f64,
    pub frozen: bool,
    pub stats: CgroupStats,
    pub mem_hist: VecDeque<u64>,
    /// CPU percent history (rounded).
    pub cpu_hist: VecDeque<u64>,
    prev_usage: Option<(u64, u64)>,
}

/// Something the event loop must do on behalf of the user.
#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    Kill(JobId),
    Pause(JobId),
    Resume(JobId),
    PauseAll,
    ResumeAll,
    /// Apply limits to the slice via `SetUnitProperties` (runtime).
    ApplyLimits(Vec<UnitProperty>),
    /// Write limits to the slice drop-in.
    PersistLimits(Vec<UnitProperty>),
}

/// Modal state. The detail view is orthogonal (see [`App::detail`]).
#[derive(Debug, Clone, PartialEq)]
pub enum Mode {
    Normal,
    /// Editing [`App::filter`].
    Filter,
    ConfirmKill(JobId),
    Limits(LimitsForm),
    /// Limits were applied; ask whether to persist them.
    PersistPrompt(Vec<UnitProperty>),
}

pub const LIMIT_LABELS: [&str; 4] = ["MemoryHigh", "MemoryMax", "CPUQuota", "TasksMax"];

/// The `L` form: four text fields.
#[derive(Debug, Clone, PartialEq)]
pub struct LimitsForm {
    pub fields: [String; 4],
    pub initial: [String; 4],
    pub focus: usize,
    pub error: Option<String>,
}

impl LimitsForm {
    /// Pre-fill from the slice's current limits.
    pub fn from_stats(stats: Option<&CgroupStats>, quota_cores: Option<f64>) -> LimitsForm {
        let inf = "infinity".to_string();
        let (high, max, tasks) = match stats {
            Some(s) => (
                s.memory_high.map(fmt::bytes).unwrap_or_else(|| inf.clone()),
                s.memory_max.map(fmt::bytes).unwrap_or_else(|| inf.clone()),
                s.pids_max.map(|n| n.to_string()).unwrap_or_else(|| inf.clone()),
            ),
            None => (inf.clone(), inf.clone(), inf.clone()),
        };
        let cpu = quota_cores.map(|c| format!("{:.0}%", c * 100.0)).unwrap_or(inf);
        let initial = [high, max, cpu, tasks];
        LimitsForm { fields: initial.clone(), initial, focus: 0, error: None }
    }

    /// Parse the fields that changed into properties.
    pub fn build(&self) -> Result<Vec<UnitProperty>, String> {
        let mut props = Vec::new();
        for (i, label) in LIMIT_LABELS.iter().enumerate() {
            let f = &self.fields[i];
            if *f == self.initial[i] {
                continue;
            }
            let wrap = |e: String| format!("{label}: {e}");
            props.push(match i {
                0 => UnitProperty::MemoryHigh(fmt::parse_bytes(f).map_err(wrap)?),
                1 => UnitProperty::MemoryMax(fmt::parse_bytes(f).map_err(wrap)?),
                2 => UnitProperty::CpuQuotaPerSecUsec(fmt::parse_cpu_quota(f).map_err(wrap)?),
                _ => UnitProperty::TasksMax(fmt::parse_tasks(f).map_err(wrap)?),
            });
        }
        Ok(props)
    }
}

/// All TUI state.
#[derive(Debug)]
pub struct App {
    pub should_quit: bool,
    pub tab: Tab,
    /// Index of the highlighted row in the current tab.
    pub sel: usize,
    sel_id: Option<JobId>,
    pub filter: String,
    pub mode: Mode,
    /// Job shown in the detail view.
    pub detail: Option<JobId>,
    /// Transient one-line message (errors, results).
    pub message: Option<String>,

    pub daemon_online: bool,
    pub status: Option<StatusInfo>,
    pub queue: Vec<JobInfo>,
    pub running: Vec<JobInfo>,
    pub recent: Vec<JobInfo>,
    pub sessions: Vec<SessionInfo>,

    pub slice_name: String,
    pub slice_dir: Option<PathBuf>,
    pub slice: Option<CgroupStats>,
    pub quota_cores: Option<f64>,
    pub slice_cpu_pct: f64,
    slice_prev: Option<(u64, u64)>,
    pub live: HashMap<JobId, Live>,
    /// Wall clock, ms since the epoch, refreshed by the event loop.
    pub now_ms: u64,
}

impl App {
    pub fn new(slice_name: String, slice_dir: Option<PathBuf>) -> App {
        App {
            should_quit: false,
            tab: Tab::Running,
            sel: 0,
            sel_id: None,
            filter: String::new(),
            mode: Mode::Normal,
            detail: None,
            message: None,
            daemon_online: false,
            status: None,
            queue: Vec::new(),
            running: Vec::new(),
            recent: Vec::new(),
            sessions: Vec::new(),
            slice_name,
            slice_dir,
            slice: None,
            quota_cores: None,
            slice_cpu_pct: 0.0,
            slice_prev: None,
            live: HashMap::new(),
            now_ms: 0,
        }
    }

    // ----- data in -----

    pub fn apply_snapshot(&mut self, s: Snapshot) {
        self.daemon_online = true;
        self.status = Some(s.status);
        self.queue = s.queue;
        self.running = s.running;
        self.recent = s.recent;
        self.sessions = s.sessions;
        self.sync_selection();
    }

    pub fn apply_update(&mut self, u: Update) {
        match u {
            Update::Job { job } => {
                let id = job.id;
                self.queue.retain(|j| j.id != id);
                self.running.retain(|j| j.id != id);
                self.recent.retain(|j| j.id != id);
                match job.state {
                    JobState::Queued => self.queue.push(job),
                    JobState::Running | JobState::Paused => self.running.push(job),
                    s if s.is_terminal() => self.recent.insert(0, job),
                    _ => {}
                }
            }
            Update::QueueOrder { ids } => {
                let mut rest = std::mem::take(&mut self.queue);
                let mut ordered = Vec::with_capacity(rest.len());
                for id in ids {
                    if let Some(p) = rest.iter().position(|j| j.id == id) {
                        ordered.push(rest.remove(p));
                    }
                }
                ordered.extend(rest);
                self.queue = ordered;
            }
            Update::JobRemoved { id } => {
                self.queue.retain(|j| j.id != id);
                self.running.retain(|j| j.id != id);
                self.recent.retain(|j| j.id != id);
            }
            Update::Session { session } => {
                match self.sessions.iter_mut().find(|s| s.session_id == session.session_id) {
                    Some(s) => *s = session,
                    None => self.sessions.push(session),
                }
            }
            Update::SessionEnded { session_id } => self.sessions.retain(|s| s.session_id != session_id),
            Update::Status { status } => self.status = Some(status),
        }
        self.sync_selection();
    }

    /// The daemon connection dropped; fall back to the cgroup tree.
    pub fn set_offline(&mut self) {
        if self.daemon_online {
            self.daemon_online = false;
            self.status = None;
            self.queue.clear();
            self.running.clear();
            self.recent.clear();
            self.sessions.clear();
            self.sync_selection();
        }
    }

    /// Fold in a cgroup sample: live stats, sparkline history, and (when the
    /// daemon is offline) the job list itself.
    pub fn apply_sample(&mut self, s: Sample) {
        if let Some(st) = &s.slice {
            let usage = st.cpu.usage_usec;
            if let Some((pu, pt)) = self.slice_prev {
                let dt = s.at_us.saturating_sub(pt);
                if dt > 0 {
                    self.slice_cpu_pct = usage.saturating_sub(pu) as f64 * 100.0 / dt as f64;
                }
            }
            self.slice_prev = Some((usage, s.at_us));
        }
        self.slice = s.slice;
        self.quota_cores = s.quota_cores;

        let mut seen = Vec::new();
        for (id, st) in s.scopes {
            seen.push(id);
            let l = self.live.entry(id).or_default();
            let usage = st.cpu.usage_usec;
            if let Some((pu, pt)) = l.prev_usage {
                let dt = s.at_us.saturating_sub(pt);
                if dt > 0 {
                    l.cpu_pct = usage.saturating_sub(pu) as f64 * 100.0 / dt as f64;
                }
            }
            l.prev_usage = Some((usage, s.at_us));
            l.mem = st.memory_current;
            l.pids = st.pids_current;
            l.frozen = st.frozen.unwrap_or(false);
            push_hist(&mut l.mem_hist, st.memory_current);
            push_hist(&mut l.cpu_hist, l.cpu_pct.round().max(0.0) as u64);
            l.stats = st;
        }
        self.live.retain(|id, _| seen.contains(id));

        if !self.daemon_online {
            self.running = seen
                .iter()
                .map(|&id| {
                    let frozen = self.live.get(&id).map(|l| l.frozen).unwrap_or(false);
                    let state = if frozen { JobState::Paused } else { JobState::Running };
                    let mut j = JobInfo::new(id, Lane::Job, state);
                    j.scope = Some(ration_cgroup::scope_unit_name(id));
                    j
                })
                .collect();
            self.sync_selection();
        }
    }

    // ----- derived views -----

    /// Jobs of a tab, unfiltered.
    pub fn tab_jobs(&self, tab: Tab) -> Vec<&JobInfo> {
        match tab {
            Tab::Running => self.running.iter().filter(|j| j.lane != Lane::Service).collect(),
            Tab::Queued => self.queue.iter().collect(),
            Tab::Services => self.running.iter().filter(|j| j.lane == Lane::Service).collect(),
            Tab::Recent => self.recent.iter().collect(),
            Tab::All => [Tab::Running, Tab::Queued, Tab::Services, Tab::Recent]
                .into_iter()
                .flat_map(|t| self.tab_jobs(t))
                .collect(),
        }
    }

    /// Jobs of the current tab that pass the filter.
    pub fn rows(&self) -> Vec<&JobInfo> {
        let f = self.filter.to_lowercase();
        self.tab_jobs(self.tab)
            .into_iter()
            .filter(|j| f.is_empty() || self.haystack(j).contains(&f))
            .collect()
    }

    fn haystack(&self, j: &JobInfo) -> String {
        format!(
            "{} {} {} {} {} {} {}",
            j.id,
            self.project_of(j),
            j.session.as_deref().unwrap_or(""),
            self.agent_of(j),
            j.command.as_deref().unwrap_or(""),
            j.cwd.as_deref().unwrap_or(""),
            j.lane
        )
        .to_lowercase()
    }

    pub fn find_job(&self, id: JobId) -> Option<&JobInfo> {
        self.running
            .iter()
            .chain(self.queue.iter())
            .chain(self.recent.iter())
            .find(|j| j.id == id)
    }

    pub fn selected_job(&self) -> Option<&JobInfo> {
        let id = self.detail.or(self.sel_id)?;
        self.find_job(id)
    }

    /// Project name: from the session, else the cwd's basename.
    pub fn project_of(&self, j: &JobInfo) -> String {
        if let Some(sid) = &j.session {
            if let Some(p) = self
                .sessions
                .iter()
                .find(|s| &s.session_id == sid)
                .and_then(|s| s.project.clone())
            {
                return p;
            }
        }
        j.cwd
            .as_deref()
            .and_then(|c| c.trim_end_matches('/').rsplit('/').next())
            .filter(|s| !s.is_empty())
            .unwrap_or("-")
            .to_string()
    }

    /// `main`, or the subagent type.
    pub fn agent_of(&self, j: &JobInfo) -> String {
        match (&j.agent_type, &j.agent) {
            (Some(t), _) => t.clone(),
            (None, Some(a)) => fmt::truncate(a, 8),
            (None, None) => "main".to_string(),
        }
    }

    pub fn slice_frozen(&self) -> bool {
        self.slice.as_ref().and_then(|s| s.frozen).unwrap_or(false)
    }

    /// Keep the highlighted row valid and attached to the same job.
    pub fn sync_selection(&mut self) {
        let (found, len, id_at_sel) = {
            let rows = self.rows();
            let found = self.sel_id.and_then(|id| rows.iter().position(|j| j.id == id));
            let len = rows.len();
            let idx = found.unwrap_or_else(|| self.sel.min(len.saturating_sub(1)));
            (found, len, rows.get(idx).map(|j| j.id))
        };
        self.sel = match found {
            Some(i) => i,
            None => self.sel.min(len.saturating_sub(1)),
        };
        self.sel_id = id_at_sel;
    }

    fn move_sel(&mut self, delta: isize) {
        let len = self.rows().len();
        if len == 0 {
            return;
        }
        let n = (self.sel as isize + delta).clamp(0, len as isize - 1) as usize;
        self.sel = n;
        self.sel_id = self.rows().get(n).map(|j| j.id);
    }

    fn set_tab(&mut self, tab: Tab) {
        self.tab = tab;
        self.sel = 0;
        self.sel_id = None;
        self.sync_selection();
    }

    // ----- input -----

    /// Handle one key press. Returns work for the event loop, if any.
    pub fn handle_key(&mut self, key: KeyEvent) -> Option<Action> {
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            self.should_quit = true;
            return None;
        }
        self.message = None;
        match self.mode.clone() {
            Mode::Normal => self.key_normal(key),
            Mode::Filter => {
                self.key_filter(key);
                None
            }
            Mode::ConfirmKill(id) => {
                self.mode = Mode::Normal;
                match key.code {
                    KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Enter => Some(Action::Kill(id)),
                    _ => None,
                }
            }
            Mode::Limits(form) => self.key_limits(key, form),
            Mode::PersistPrompt(props) => {
                self.mode = Mode::Normal;
                match key.code {
                    KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Enter => Some(Action::PersistLimits(props)),
                    _ => {
                        self.message = Some("limits applied until reboot (not saved)".into());
                        None
                    }
                }
            }
        }
    }

    fn key_normal(&mut self, key: KeyEvent) -> Option<Action> {
        match key.code {
            KeyCode::Char('q') => self.should_quit = true,
            KeyCode::Esc => {
                if self.detail.is_some() {
                    self.detail = None;
                } else if !self.filter.is_empty() {
                    self.filter.clear();
                    self.sync_selection();
                } else {
                    self.should_quit = true;
                }
            }
            KeyCode::Tab | KeyCode::Right => self.set_tab(self.tab.next()),
            KeyCode::BackTab | KeyCode::Left => self.set_tab(self.tab.prev()),
            KeyCode::Up => self.move_sel(-1),
            KeyCode::Down => self.move_sel(1),
            KeyCode::PageUp => self.move_sel(-10),
            KeyCode::PageDown => self.move_sel(10),
            KeyCode::Home => self.move_sel(-(self.sel as isize)),
            KeyCode::End => self.move_sel(isize::MAX / 2),
            KeyCode::Enter => {
                if self.detail.is_none() {
                    self.detail = self.sel_id;
                }
            }
            KeyCode::Char('/') => self.mode = Mode::Filter,
            KeyCode::Char('L') => {
                self.mode = Mode::Limits(LimitsForm::from_stats(self.slice.as_ref(), self.quota_cores));
            }
            KeyCode::Char('P') => {
                return Some(if self.slice_frozen() { Action::ResumeAll } else { Action::PauseAll });
            }
            KeyCode::Char('k') => match self.selected_job().map(|j| (j.id, j.state)) {
                Some((id, s)) if !s.is_terminal() => self.mode = Mode::ConfirmKill(id),
                Some(_) => self.message = Some("job already finished".into()),
                None => {}
            },
            KeyCode::Char('p') => {
                if let Some((id, s)) = self.selected_job().map(|j| (j.id, j.state)) {
                    if s == JobState::Running {
                        return Some(Action::Pause(id));
                    }
                    self.message = Some("only running jobs can be paused".into());
                }
            }
            KeyCode::Char('r') => {
                if let Some((id, s)) = self.selected_job().map(|j| (j.id, j.state)) {
                    if s == JobState::Paused {
                        return Some(Action::Resume(id));
                    }
                    self.message = Some("job is not paused".into());
                }
            }
            _ => {}
        }
        None
    }

    fn key_filter(&mut self, key: KeyEvent) {
        match key.code {
            KeyCode::Enter => self.mode = Mode::Normal,
            KeyCode::Esc => {
                self.filter.clear();
                self.mode = Mode::Normal;
            }
            KeyCode::Backspace => {
                self.filter.pop();
            }
            KeyCode::Char(c) => self.filter.push(c),
            _ => {}
        }
        self.sync_selection();
    }

    fn key_limits(&mut self, key: KeyEvent, mut form: LimitsForm) -> Option<Action> {
        let mut action = None;
        match key.code {
            KeyCode::Esc => {
                self.mode = Mode::Normal;
                return None;
            }
            KeyCode::Tab | KeyCode::Down => form.focus = (form.focus + 1) % 4,
            KeyCode::BackTab | KeyCode::Up => form.focus = (form.focus + 3) % 4,
            KeyCode::Backspace => {
                form.fields[form.focus].pop();
            }
            KeyCode::Char(c) => form.fields[form.focus].push(c),
            KeyCode::Enter => match form.build() {
                Err(e) => form.error = Some(e),
                Ok(props) if props.is_empty() => {
                    self.message = Some("no limits changed".into());
                    self.mode = Mode::Normal;
                    return None;
                }
                Ok(props) => {
                    self.mode = Mode::Normal;
                    action = Some(Action::ApplyLimits(props));
                    return action;
                }
            },
            _ => {}
        }
        if key.code != KeyCode::Enter {
            form.error = None;
        }
        self.mode = Mode::Limits(form);
        action
    }

    /// Called after `ApplyLimits` succeeded: offer to persist.
    pub fn limits_applied(&mut self, props: Vec<UnitProperty>) {
        self.mode = Mode::PersistPrompt(props);
    }
}

fn push_hist(h: &mut VecDeque<u64>, v: u64) {
    if h.len() >= HISTORY_LEN {
        h.pop_front();
    }
    h.push_back(v);
}

#[cfg(test)]
pub(crate) mod testutil {
    use super::*;
    use ration_cgroup::{CpuStat, MemoryEvents};
    use ration_proto::LimitEvents;

    pub fn key(c: KeyCode) -> KeyEvent {
        KeyEvent::new(c, KeyModifiers::NONE)
    }

    pub fn ch(c: char) -> KeyEvent {
        key(KeyCode::Char(c))
    }

    pub fn job(id: u64, lane: Lane, state: JobState, cmd: &str) -> JobInfo {
        let mut j = JobInfo::new(id, lane, state);
        j.session = Some("abcdef123456".into());
        j.cwd = Some("/home/u/proj/ration".into());
        j.command = Some(cmd.into());
        j.scope = Some(format!("job-{id}.scope"));
        j.queued_at = Some(1_000_000);
        j.started_at = Some(1_005_000);
        j.limits = LimitEvents::default();
        j
    }

    pub fn status() -> StatusInfo {
        StatusInfo {
            version: "0.1.0".into(),
            daemon_proto: 1,
            daemon_pid: 42,
            uptime_secs: 100,
            slice: "ration.slice".into(),
            max_jobs: 4,
            running_jobs: 2,
            queued_jobs: 1,
            service_jobs: 1,
            fast_jobs: 0,
            sessions: 1,
            paused_all: false,
        }
    }

    pub fn stats(mem: u64, usage_usec: u64) -> CgroupStats {
        CgroupStats {
            memory_current: mem,
            memory_high: Some(16 << 30),
            memory_max: Some(20 << 30),
            memory_events: MemoryEvents::default(),
            cpu: CpuStat { usage_usec, ..Default::default() },
            pids_current: 37,
            pids_max: Some(4096),
            memory_pressure_some_avg10: Some(1.5),
            cpu_pressure_some_avg10: Some(12.25),
            populated: Some(true),
            frozen: Some(false),
            ..Default::default()
        }
    }

    /// A daemon-connected app with two running jobs, one queued, one
    /// service and one recent job.
    pub fn sample_app() -> App {
        let mut app = App::new("ration.slice".into(), None);
        app.now_ms = 1_065_000;
        let mut recent = job(5, Lane::Job, JobState::Finished, "cargo test");
        recent.finished_at = Some(1_030_000);
        recent.limits.oom_kill = 1;
        let mut queued = job(3, Lane::Job, JobState::Queued, "make -j32");
        queued.started_at = None;
        let mut sub = job(2, Lane::Job, JobState::Running, "npm run build");
        sub.agent = Some("ag1".into());
        sub.agent_type = Some("reviewer".into());
        app.apply_snapshot(Snapshot {
            status: status(),
            queue: vec![queued],
            running: vec![
                job(1, Lane::Job, JobState::Running, "cargo build --release"),
                sub,
                job(4, Lane::Service, JobState::Running, "python -m http.server 8000"),
            ],
            recent: vec![recent],
            sessions: vec![SessionInfo {
                session_id: "abcdef123456".into(),
                cwd: Some("/home/u/proj/ration".into()),
                claude_pid: Some(7),
                started_at: 1,
                project: Some("ration".into()),
            }],
        });
        app.apply_sample(Sample {
            at_us: 1_000_000,
            slice: Some(stats(9 << 30, 0)),
            quota_cores: Some(16.0),
            scopes: vec![(1, stats(5 << 30, 0)), (2, stats(3 << 30, 0)), (4, stats(100 << 20, 0))],
        });
        app.apply_sample(Sample {
            at_us: 2_000_000,
            slice: Some(stats(9 << 30, 8_000_000)),
            quota_cores: Some(16.0),
            scopes: vec![
                (1, stats(5 << 30, 4_000_000)),
                (2, stats(3 << 30, 2_000_000)),
                (4, stats(100 << 20, 10_000)),
            ],
        });
        app
    }
}

#[cfg(test)]
mod tests {
    use super::testutil::*;
    use super::*;

    #[test]
    fn tabs_partition_jobs() {
        let app = sample_app();
        assert_eq!(app.tab_jobs(Tab::Running).len(), 2);
        assert_eq!(app.tab_jobs(Tab::Queued).len(), 1);
        assert_eq!(app.tab_jobs(Tab::Services).len(), 1);
        assert_eq!(app.tab_jobs(Tab::Recent).len(), 1);
        let all: Vec<_> = app.tab_jobs(Tab::All).iter().map(|j| j.id).collect();
        let parts: Vec<_> = [Tab::Running, Tab::Queued, Tab::Services, Tab::Recent]
            .into_iter()
            .flat_map(|t| app.tab_jobs(t))
            .map(|j| j.id)
            .collect();
        assert_eq!(all, parts, "All is every tab, in tab order");
    }

    #[test]
    fn cpu_percent_from_deltas() {
        let app = sample_app();
        assert!((app.live[&1].cpu_pct - 400.0).abs() < 1e-6);
        assert!((app.slice_cpu_pct - 800.0).abs() < 1e-6);
        assert_eq!(app.live[&1].mem_hist.len(), 2);
    }

    #[test]
    fn tab_and_selection_keys() {
        let mut app = sample_app();
        assert_eq!(app.sel, 0);
        app.handle_key(key(KeyCode::Down));
        assert_eq!(app.sel, 1);
        app.handle_key(key(KeyCode::Down));
        assert_eq!(app.sel, 1, "clamped");
        app.handle_key(key(KeyCode::Tab));
        assert_eq!(app.tab, Tab::Queued);
        assert_eq!(app.sel, 0);
        app.handle_key(key(KeyCode::BackTab));
        assert_eq!(app.tab, Tab::Running);
        app.handle_key(key(KeyCode::BackTab));
        assert_eq!(app.tab, Tab::All, "wraps backwards");
        app.handle_key(key(KeyCode::Tab));
        assert_eq!(app.tab, Tab::Running, "wraps forwards");
    }

    #[test]
    fn kill_needs_confirmation() {
        let mut app = sample_app();
        assert_eq!(app.handle_key(ch('k')), None);
        assert_eq!(app.mode, Mode::ConfirmKill(1));
        assert_eq!(app.handle_key(ch('n')), None);
        assert_eq!(app.mode, Mode::Normal);
        app.handle_key(ch('k'));
        assert_eq!(app.handle_key(ch('y')), Some(Action::Kill(1)));
        assert_eq!(app.mode, Mode::Normal);
    }

    #[test]
    fn pause_resume_and_all() {
        let mut app = sample_app();
        assert_eq!(app.handle_key(ch('p')), Some(Action::Pause(1)));
        assert_eq!(app.handle_key(ch('r')), None, "not paused");
        assert!(app.message.is_some());
        assert_eq!(app.handle_key(ch('P')), Some(Action::PauseAll));
        app.slice.as_mut().unwrap().frozen = Some(true);
        assert_eq!(app.handle_key(ch('P')), Some(Action::ResumeAll));
    }

    #[test]
    fn filter_narrows_rows() {
        let mut app = sample_app();
        app.handle_key(ch('/'));
        assert_eq!(app.mode, Mode::Filter);
        for c in "npm".chars() {
            app.handle_key(ch(c));
        }
        assert_eq!(app.rows().len(), 1);
        assert_eq!(app.rows()[0].id, 2);
        app.handle_key(key(KeyCode::Enter));
        assert_eq!(app.mode, Mode::Normal);
        assert_eq!(app.sel_id, Some(2));
        app.handle_key(key(KeyCode::Esc));
        assert!(app.filter.is_empty());
        assert_eq!(app.rows().len(), 2);
    }

    #[test]
    fn detail_enter_and_esc() {
        let mut app = sample_app();
        app.handle_key(key(KeyCode::Enter));
        assert_eq!(app.detail, Some(1));
        app.handle_key(key(KeyCode::Esc));
        assert_eq!(app.detail, None);
        assert!(!app.should_quit);
        app.handle_key(key(KeyCode::Esc));
        assert!(app.should_quit);
    }

    #[test]
    fn quit_keys() {
        let mut app = sample_app();
        app.handle_key(ch('q'));
        assert!(app.should_quit);
        let mut app = sample_app();
        app.handle_key(KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL));
        assert!(app.should_quit);
    }

    #[test]
    fn updates_move_jobs_between_lists() {
        let mut app = sample_app();
        let mut j = app.running[0].clone();
        j.state = JobState::Finished;
        app.apply_update(Update::Job { job: j });
        assert_eq!(app.tab_jobs(Tab::Running).len(), 1);
        assert_eq!(app.recent[0].id, 1);
        app.apply_update(Update::JobRemoved { id: 1 });
        assert_eq!(app.recent.len(), 1);
        app.apply_update(Update::Job { job: job(9, Lane::Job, JobState::Queued, "x") });
        app.apply_update(Update::QueueOrder { ids: vec![9, 3] });
        assert_eq!(app.queue.iter().map(|j| j.id).collect::<Vec<_>>(), vec![9, 3]);
    }

    #[test]
    fn selection_follows_job() {
        let mut app = sample_app();
        app.handle_key(key(KeyCode::Down));
        assert_eq!(app.sel_id, Some(2));
        // Job 1 finishes; job 2 moves up to index 0.
        let mut j = app.running[0].clone();
        j.state = JobState::Finished;
        app.apply_update(Update::Job { job: j });
        assert_eq!(app.sel, 0);
        assert_eq!(app.sel_id, Some(2));
    }

    #[test]
    fn offline_shows_scopes_from_cgroup_tree() {
        let mut app = sample_app();
        app.set_offline();
        assert!(!app.daemon_online);
        assert!(app.running.is_empty());
        let mut frozen = stats(1 << 20, 0);
        frozen.frozen = Some(true);
        app.apply_sample(Sample {
            at_us: 3_000_000,
            slice: None,
            quota_cores: None,
            scopes: vec![(11, stats(1 << 20, 0)), (12, frozen)],
        });
        assert_eq!(app.running.len(), 2);
        assert_eq!(app.running[1].state, JobState::Paused);
        assert_eq!(app.running[0].scope.as_deref(), Some("job-11.scope"));
    }

    #[test]
    fn limits_form_flow() {
        let mut app = sample_app();
        app.handle_key(ch('L'));
        let Mode::Limits(f) = app.mode.clone() else { panic!("not in limits mode") };
        assert_eq!(f.fields[0], "16G");
        assert_eq!(f.fields[1], "20G");
        assert_eq!(f.fields[2], "1600%");
        assert_eq!(f.fields[3], "4096");
        // No change: closes with a message.
        app.handle_key(key(KeyCode::Enter));
        assert_eq!(app.mode, Mode::Normal);
        assert!(app.message.is_some());

        app.handle_key(ch('L'));
        for _ in 0..3 {
            app.handle_key(key(KeyCode::Backspace));
        }
        for c in "12G".chars() {
            app.handle_key(ch(c));
        }
        // Bad value shows an error and stays in the form.
        app.handle_key(key(KeyCode::Tab));
        app.handle_key(ch('x'));
        assert_eq!(app.handle_key(key(KeyCode::Enter)), None);
        let Mode::Limits(f) = app.mode.clone() else { panic!() };
        assert!(f.error.is_some());
        app.handle_key(key(KeyCode::Backspace));
        let act = app.handle_key(key(KeyCode::Enter));
        assert_eq!(act, Some(Action::ApplyLimits(vec![UnitProperty::MemoryHigh(Some(12 << 30))])));

        app.limits_applied(vec![UnitProperty::MemoryHigh(Some(12 << 30))]);
        assert!(matches!(app.mode, Mode::PersistPrompt(_)));
        let act = app.handle_key(ch('y'));
        assert_eq!(act, Some(Action::PersistLimits(vec![UnitProperty::MemoryHigh(Some(12 << 30))])));
    }

    #[test]
    fn persist_prompt_decline() {
        let mut app = sample_app();
        app.limits_applied(vec![UnitProperty::TasksMax(Some(10))]);
        assert_eq!(app.handle_key(ch('n')), None);
        assert_eq!(app.mode, Mode::Normal);
    }
}
