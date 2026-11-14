//! `ration status`: non-interactive summary for scripts and debugging.
//!
//! Sends [`ration_proto::Request::Subscribe`] via [`crate::client`] and reads
//! only the first message (the [`ration_proto::Snapshot`]). If the daemon is
//! down, says so and lists any `job-*.scope` found in the slice
//! ([`ration_cgroup::list_job_scopes`]). Slice stats come straight from the
//! cgroup files ([`ration_cgroup::read_stats`]) either way.

use std::fmt::Write as _;
use std::path::PathBuf;
use std::time::Duration;

use clap::Args;
use ration_cgroup::CgroupStats;
use ration_proto::{JobInfo, JobState, Request, Response, Snapshot};
use serde_json::{json, Value};

use crate::client::{Client, CONNECT_TIMEOUT};
use crate::config::Paths;
use crate::hook::human_bytes;

/// `ration status [--json]`.
#[derive(Debug, Clone, Args)]
pub struct StatusArgs {
    /// Print machine-readable JSON instead of text.
    #[arg(long)]
    pub json: bool,
}

/// Read timeout for the snapshot (it can be large with a full history).
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(2);
/// Width of the command column in text output.
const CMD_WIDTH: usize = 60;

/// What `status` gathered.
#[derive(Debug, Clone)]
pub struct Gathered {
    pub slice: String,
    pub slice_dir: Option<PathBuf>,
    pub slice_stats: Option<CgroupStats>,
    /// `Ok(snapshot)` or the reason the daemon could not be asked.
    pub daemon: Result<Snapshot, String>,
    /// Job scopes found in the cgroup tree: (id, stats).
    pub scopes: Vec<(u64, Option<CgroupStats>)>,
}

/// Entry point called by `main`.
pub fn run(args: StatusArgs) -> anyhow::Result<()> {
    let paths = Paths::from_env();
    let g = gather(&paths);
    let now = now_ms();
    if args.json {
        println!("{}", serde_json::to_string_pretty(&to_json(&g))?);
    } else {
        print!("{}", render_text(&g, now));
    }
    Ok(())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn gather(paths: &Paths) -> Gathered {
    let slice_dir = ration_cgroup::user_service_cgroup()
        .and_then(|base| ration_cgroup::slice_path(&base, &paths.slice))
        .ok();
    let slice_stats = slice_dir.as_deref().and_then(|d| ration_cgroup::read_stats(d).ok());
    let scopes = slice_dir
        .as_deref()
        .and_then(|d| ration_cgroup::list_job_scopes(d).ok())
        .unwrap_or_default()
        .into_iter()
        .map(|(id, dir)| (id, ration_cgroup::read_stats(&dir).ok()))
        .collect();
    Gathered {
        slice: paths.slice.clone(),
        slice_dir,
        slice_stats,
        daemon: snapshot(paths),
        scopes,
    }
}

fn snapshot(paths: &Paths) -> Result<Snapshot, String> {
    let mut c = Client::connect_with(&paths.socket, CONNECT_TIMEOUT, Some(SNAPSHOT_TIMEOUT))
        .map_err(|e| e.to_string())?;
    match c.request(&Request::Subscribe).map_err(|e| e.to_string())? {
        Response::Snapshot(s) => Ok(s),
        Response::Error { message } => Err(format!("daemon error: {message}")),
        other => Err(format!("unexpected reply {other:?}")),
    }
}

fn opt_bytes(v: Option<u64>) -> String {
    v.map(human_bytes).unwrap_or_else(|| "max".into())
}

/// `3h12m`, `4m05s`, `12s`.
fn fmt_dur(ms: u64) -> String {
    let s = ms / 1000;
    match (s / 3600, (s / 60) % 60, s % 60) {
        (0, 0, s) => format!("{s}s"),
        (0, m, s) => format!("{m}m{s:02}s"),
        (h, m, _) => format!("{h}h{m:02}m"),
    }
}

fn truncate(s: &str, n: usize) -> String {
    let one: String = s.split_whitespace().collect::<Vec<_>>().join(" ");
    if one.chars().count() <= n {
        one
    } else {
        let mut t: String = one.chars().take(n.saturating_sub(1)).collect();
        t.push('…');
        t
    }
}

fn agent_label(j: &JobInfo) -> String {
    j.agent_type.clone().unwrap_or_else(|| if j.agent.is_some() { "subagent".into() } else { "main".into() })
}

fn project(j: &JobInfo) -> String {
    j.cwd
        .as_deref()
        .and_then(|c| std::path::Path::new(c).file_name())
        .map(|f| f.to_string_lossy().into_owned())
        .unwrap_or_else(|| "-".into())
}

/// Text rendering (pure, for tests).
pub fn render_text(g: &Gathered, now: u64) -> String {
    let mut o = String::new();
    match &g.daemon {
        Ok(s) => {
            let st = &s.status;
            let _ = writeln!(
                o,
                "ration daemon {} (pid {}, up {}), slice {}{}",
                st.version,
                st.daemon_pid,
                fmt_dur(st.uptime_secs * 1000),
                st.slice,
                if st.paused_all { "  [ALL PAUSED]" } else { "" }
            );
            let _ = writeln!(
                o,
                "jobs: {}/{} running, {} queued, {} service, {} fast; {} session(s)",
                st.running_jobs, st.max_jobs, st.queued_jobs, st.service_jobs, st.fast_jobs, st.sessions
            );
        }
        Err(e) => {
            let _ = writeln!(o, "ration daemon: offline ({e})");
        }
    }
    match &g.slice_stats {
        Some(s) => {
            let _ = writeln!(
                o,
                "{}: mem {} (high {}, max {}), tasks {}/{}, pressure mem {:.1} cpu {:.1}{}",
                g.slice,
                human_bytes(s.memory_current),
                opt_bytes(s.memory_high),
                opt_bytes(s.memory_max),
                s.pids_current,
                s.pids_max.map(|v| v.to_string()).unwrap_or_else(|| "max".into()),
                s.memory_pressure_some_avg10.unwrap_or(0.0),
                s.cpu_pressure_some_avg10.unwrap_or(0.0),
                if s.frozen == Some(true) { " [frozen]" } else { "" }
            );
        }
        None => {
            let _ = writeln!(o, "{}: not active (no cgroup yet)", g.slice);
        }
    }

    match &g.daemon {
        Ok(s) => {
            job_table(&mut o, "running", &s.running, now, |j| j.started_at);
            job_table(&mut o, "queued", &s.queue, now, |j| j.queued_at);
        }
        Err(_) if !g.scopes.is_empty() => {
            let _ = writeln!(o, "\njob scopes in the slice (daemon offline, no metadata):");
            let _ = writeln!(o, "  {:>6}  {:>8}  {:>6}", "ID", "MEM", "PIDS");
            for (id, st) in &g.scopes {
                let (mem, pids) = st
                    .as_ref()
                    .map(|s| (human_bytes(s.memory_current), s.pids_current.to_string()))
                    .unwrap_or_else(|| ("?".into(), "?".into()));
                let _ = writeln!(o, "  {id:>6}  {mem:>8}  {pids:>6}");
            }
        }
        Err(_) => {}
    }
    o
}

fn job_table(o: &mut String, title: &str, jobs: &[JobInfo], now: u64, since: impl Fn(&JobInfo) -> Option<u64>) {
    if jobs.is_empty() {
        return;
    }
    let _ = writeln!(o, "\n{title}:");
    let _ = writeln!(
        o,
        "  {:>6}  {:<7}  {:<9}  {:<14}  {:<12}  {:>7}  COMMAND",
        "ID", "LANE", "STATE", "PROJECT", "AGENT", "TIME"
    );
    for j in jobs {
        let t = since(j).map(|t| fmt_dur(now.saturating_sub(t))).unwrap_or_else(|| "-".into());
        let state = if j.lingering && j.state == JobState::Running {
            "lingering".to_string()
        } else {
            serde_json::to_value(j.state).ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default()
        };
        let _ = writeln!(
            o,
            "  {:>6}  {:<7}  {:<9}  {:<14}  {:<12}  {:>7}  {}",
            j.id,
            j.lane.as_str(),
            state,
            truncate(&project(j), 14),
            truncate(&agent_label(j), 12),
            t,
            truncate(j.command.as_deref().unwrap_or("-"), CMD_WIDTH)
        );
    }
}

fn stats_json(s: &CgroupStats) -> Value {
    json!({
        "memory_current": s.memory_current,
        "memory_high": s.memory_high,
        "memory_max": s.memory_max,
        "memory_events": {
            "low": s.memory_events.low,
            "high": s.memory_events.high,
            "max": s.memory_events.max,
            "oom": s.memory_events.oom,
            "oom_kill": s.memory_events.oom_kill,
            "oom_group_kill": s.memory_events.oom_group_kill,
        },
        "cpu": {
            "usage_usec": s.cpu.usage_usec,
            "user_usec": s.cpu.user_usec,
            "system_usec": s.cpu.system_usec,
            "nr_periods": s.cpu.nr_periods,
            "nr_throttled": s.cpu.nr_throttled,
            "throttled_usec": s.cpu.throttled_usec,
        },
        "pids_current": s.pids_current,
        "pids_max": s.pids_max,
        "memory_pressure_some_avg10": s.memory_pressure_some_avg10,
        "cpu_pressure_some_avg10": s.cpu_pressure_some_avg10,
        "populated": s.populated,
        "frozen": s.frozen,
    })
}

/// JSON rendering (pure, for tests). Shape:
/// `{"daemon": {"online": bool, "error"?: str, "snapshot"?: Snapshot},
///   "slice": {"name", "path", "stats"}, "scopes": [{"id", "stats"}]}`.
pub fn to_json(g: &Gathered) -> Value {
    let daemon = match &g.daemon {
        Ok(s) => json!({"online": true, "snapshot": s}),
        Err(e) => json!({"online": false, "error": e}),
    };
    json!({
        "daemon": daemon,
        "slice": {
            "name": g.slice,
            "path": g.slice_dir.as_ref().map(|p| p.to_string_lossy().into_owned()),
            "stats": g.slice_stats.as_ref().map(stats_json),
        },
        "scopes": g.scopes.iter().map(|(id, st)| json!({
            "id": id,
            "scope": ration_cgroup::scope_unit_name(*id),
            "stats": st.as_ref().map(stats_json),
        })).collect::<Vec<_>>(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ration_proto::{JobState, Lane, StatusInfo, PROTO_VERSION};

    fn status() -> StatusInfo {
        StatusInfo {
            version: "0.1.0".into(),
            daemon_proto: PROTO_VERSION,
            daemon_pid: 42,
            uptime_secs: 3725,
            slice: "ration.slice".into(),
            max_jobs: 4,
            running_jobs: 1,
            queued_jobs: 1,
            service_jobs: 0,
            fast_jobs: 0,
            sessions: 2,
            paused_all: false,
        }
    }

    fn online() -> Gathered {
        let mut r = JobInfo::new(7, Lane::Job, JobState::Running);
        r.cwd = Some("/home/u/myproj".into());
        r.agent_type = Some("Explore".into());
        r.agent = Some("a1".into());
        r.command = Some("cargo build\n  --release".into());
        r.started_at = Some(1_000_000);
        let mut q = JobInfo::new(8, Lane::Job, JobState::Queued);
        q.queued_at = Some(1_050_000);
        q.command = Some("x".repeat(200));
        Gathered {
            slice: "ration.slice".into(),
            slice_dir: None,
            slice_stats: Some(CgroupStats {
                memory_current: 3 << 30,
                memory_high: Some(16 << 30),
                memory_max: Some(20 << 30),
                pids_current: 12,
                pids_max: Some(4096),
                ..Default::default()
            }),
            daemon: Ok(Snapshot {
                status: status(),
                queue: vec![q],
                running: vec![r],
                recent: vec![],
                sessions: vec![],
            }),
            scopes: vec![],
        }
    }

    #[test]
    fn text_online() {
        let t = render_text(&online(), 1_192_000);
        assert!(t.starts_with("ration daemon 0.1.0 (pid 42, up 1h02m), slice ration.slice\n"), "{t}");
        assert!(t.contains("jobs: 1/4 running, 1 queued, 0 service, 0 fast; 2 session(s)"));
        assert!(t.contains("ration.slice: mem 3G (high 16G, max 20G), tasks 12/4096"));
        assert!(t.contains("running:"));
        assert!(t.contains("myproj"));
        assert!(t.contains("Explore"));
        assert!(t.contains("3m12s"));
        assert!(t.contains("cargo build --release"), "{t}");
        assert!(t.contains('…'));
        assert!(t.contains("queued:"));
    }

    #[test]
    fn text_offline_lists_scopes() {
        let mut g = online();
        g.daemon = Err("daemon not running".into());
        g.slice_stats = None;
        g.scopes = vec![(3, Some(CgroupStats { memory_current: 1 << 20, pids_current: 2, ..Default::default() })), (4, None)];
        let t = render_text(&g, 0);
        assert!(t.starts_with("ration daemon: offline (daemon not running)\n"));
        assert!(t.contains("ration.slice: not active"));
        assert!(t.contains("daemon offline, no metadata"));
        assert!(t.contains("1M"));
    }

    #[test]
    fn json_shapes() {
        let v = to_json(&online());
        assert_eq!(v["daemon"]["online"], true);
        assert_eq!(v["daemon"]["snapshot"]["status"]["daemon_pid"], 42);
        assert_eq!(v["daemon"]["snapshot"]["running"][0]["id"], 7);
        assert_eq!(v["slice"]["stats"]["memory_max"], 20u64 << 30);
        assert_eq!(v["slice"]["stats"]["memory_events"]["oom_kill"], 0);
        let mut g = online();
        g.daemon = Err("nope".into());
        g.scopes = vec![(5, None)];
        let v = to_json(&g);
        assert_eq!(v["daemon"], json!({"online": false, "error": "nope"}));
        assert_eq!(v["scopes"][0]["scope"], "job-5.scope");
        assert!(v["scopes"][0]["stats"].is_null());
    }
}
