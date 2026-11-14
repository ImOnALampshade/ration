//! `ration enter`: the prefix of every rewritten Bash command (DESIGN.md §A1).
//!
//! 1. If already inside a `job-*.scope` of the slice (`/proc/self/cgroup`),
//!    do nothing.
//! 2. If the parent process is not a shell (bash/sh/zsh/dash), fail open: we
//!    would otherwise adopt something long-lived (§A4).
//! 3. Connect to the daemon ([`crate::client`]), send
//!    [`ration_proto::Request::Enter`] with session/agent/tool-use/lane, cwd,
//!    `getppid()` and a short command preview from `/proc/<ppid>/cmdline`.
//! 4. While [`ration_proto::Response::Queued`]: print
//!    `ration: queued (position N)` to stderr when the position changes, and
//!    keep waiting. The daemon repeats `Queued` every few seconds as a
//!    keepalive; if the first reply takes longer than [`FIRST_REPLY_TIMEOUT`]
//!    or no message arrives within [`QUEUED_TIMEOUT`], the daemon is
//!    considered hung and we fail open (the daemon dequeues on disconnect).
//!    Otherwise Claude Code's own Bash timeout bounds the wait.
//! 5. On [`ration_proto::Response::Admitted`]: if `scope_created` is false,
//!    create the scope itself ([`ration_cgroup::Systemd`]); set the parent
//!    shell's CPU affinity to `cpus`; print `ration: admitted after 3m12s`
//!    only if it was queued.
//!
//! **Always returns normally (exit 0).** Any failure → one line on stderr
//! and the command runs unconfined. stderr is shown to Claude, so it stays
//! silent in the normal case.

use std::time::Duration;

use clap::Args;
use ration_proto::{EnterRequest, Lane, Request, Response};

use crate::client::{Client, ClientError, CONNECT_TIMEOUT, READ_TIMEOUT};
use crate::config::Paths;
use crate::hook::{is_shell, proc_comm};

/// `ration enter --session <SID> --agent <AGENT> --tool-use <TUID> --lane <LANE>`.
/// Every flag is optional (the hook omits empty values).
#[derive(Debug, Clone, Args)]
pub struct EnterArgs {
    /// Claude Code session id.
    #[arg(long)]
    pub session: Option<String>,
    /// Subagent id (absent for the main agent).
    #[arg(long)]
    pub agent: Option<String>,
    /// Subagent type, e.g. `Explore`.
    #[arg(long = "agent-type")]
    pub agent_type: Option<String>,
    /// Tool-use id, used to match the hook-registered job record.
    #[arg(long = "tool-use")]
    pub tool_use: Option<String>,
    /// `fast`, `job` or `service`. Unknown values fall back to `job`.
    #[arg(long)]
    pub lane: Option<String>,
}

/// Max length of the command preview sent to the daemon.
const PREVIEW_CHARS: usize = 300;
/// Bound on creating the scope ourselves over D-Bus.
const SCOPE_TIMEOUT: Duration = Duration::from_secs(3);
/// Bound on the daemon's first reply. Covers its worst case before
/// answering an immediate admission: up to 5 s to connect to D-Bus, 5 s for
/// `StartTransientUnit`, and 1 s looking for a late-created scope.
pub const FIRST_REPLY_TIMEOUT: Duration = Duration::from_secs(15);
/// Bound on the gap between messages once queued: three missed keepalives
/// (`daemon::KEEPALIVE`, 5 s), which also covers creating the scope after
/// admission (see [`FIRST_REPLY_TIMEOUT`]).
pub const QUEUED_TIMEOUT: Duration = Duration::from_secs(20);

/// Entry point called by `main`. Must never panic past this point or exit
/// non-zero; `main` additionally guards with `catch_unwind`.
pub fn run(args: EnterArgs) {
    if std::env::var_os("RATION_DISABLE").is_some_and(|v| !v.is_empty() && v != "0") {
        return;
    }
    let paths = Paths::from_env();
    if let Err(msg) = enter(&args, &paths, &mut |line| eprintln!("{line}")) {
        eprintln!("{}", one_line(&format!("ration: {msg}; running unconfined")));
    }
}

/// Collapse a message onto one line.
fn one_line(s: &str) -> String {
    s.split(['\n', '\r']).map(str::trim).filter(|p| !p.is_empty()).collect::<Vec<_>>().join(" ")
}

/// The whole enter flow. `say` prints the informational queued/admitted
/// lines. `Err` is the one warning to print.
fn enter(args: &EnterArgs, paths: &Paths, say: &mut dyn FnMut(String)) -> Result<(), String> {
    // 1. Re-entry: already confined.
    if let Ok(cg) = ration_cgroup::current_cgroup() {
        if ration_cgroup::is_in_job_scope(&cg, &paths.slice) {
            return Ok(());
        }
    }

    // 2. The process to adopt.
    let ppid = rustix::process::getppid()
        .map(|p| p.as_raw_nonzero().get() as u32)
        .ok_or("no parent process")?;
    let comm = proc_comm(ppid).unwrap_or_default();
    if !is_shell(&comm) {
        return Err(format!("parent process is {comm:?}, not a shell"));
    }

    // 3. Ask the daemon.
    let lane = args
        .lane
        .as_deref()
        .and_then(|l| l.parse::<Lane>().ok())
        .unwrap_or(Lane::Job);
    let req = Request::Enter(EnterRequest {
        session: args.session.clone(),
        agent: args.agent.clone(),
        agent_type: args.agent_type.clone(),
        tool_use_id: args.tool_use.clone(),
        lane,
        cwd: std::env::current_dir().ok().map(|p| p.to_string_lossy().into_owned()),
        shell_pid: ppid,
        command: command_preview(ppid),
    });
    let mut client =
        Client::connect_with(&paths.socket, CONNECT_TIMEOUT, Some(READ_TIMEOUT)).map_err(client_msg)?;
    client.send(&req).map_err(client_msg)?;
    // Queueing can take minutes, but a daemon that never answers (hung,
    // wedged) must not block the command: bound every wait.
    client.set_read_timeout(Some(FIRST_REPLY_TIMEOUT)).map_err(client_msg)?;

    let mut last_pos = None;
    let mut queued = false;
    loop {
        let reply = client.recv().map_err(|e| match e {
            ClientError::Timeout => "the daemon stopped responding".to_string(),
            e => client_msg(e),
        })?;
        match reply {
            Response::Queued { position } => {
                if !queued {
                    client.set_read_timeout(Some(QUEUED_TIMEOUT)).map_err(client_msg)?;
                }
                queued = true;
                if last_pos != Some(position) {
                    say(format!("ration: queued (position {position})"));
                    last_pos = Some(position);
                }
            }
            Response::Admitted {
                id,
                scope,
                scope_created,
                cpus,
                waited_ms,
            } => {
                drop(client);
                let mut problems = Vec::new();
                if !scope_created {
                    if let Err(e) = create_scope(id, &scope, &paths.slice, ppid) {
                        problems.push(format!("could not create {scope} ({e:#})"));
                    }
                }
                if let Some(cpus) = cpus.as_deref().filter(|c| !c.trim().is_empty()) {
                    if let Err(e) = ration_cgroup::set_affinity_from_list(ppid, cpus) {
                        problems.push(format!("could not set CPU affinity ({e:#})"));
                    }
                }
                if queued {
                    say(format!("ration: admitted after {}", fmt_wait(waited_ms)));
                }
                if problems.is_empty() {
                    return Ok(());
                }
                // The scope may exist even if affinity failed; say exactly
                // what went wrong.
                return Err(problems.join("; "));
            }
            Response::Rejected { reason } => return Err(format!("daemon declined: {reason}")),
            Response::Error { message } => return Err(format!("daemon error: {message}")),
            other => return Err(format!("unexpected daemon reply {other:?}")),
        }
    }
}

fn client_msg(e: ClientError) -> String {
    match e {
        ClientError::NotRunning(_) => "daemon not running".to_string(),
        ClientError::ProtoMismatch { ours, theirs } => {
            format!("version mismatch with the daemon (ours {ours}, daemon {theirs}); restart ration.service")
        }
        other => format!("{other}"),
    }
}

/// Create `scope` under `slice` adopting `pid`, over D-Bus, bounded.
fn create_scope(id: u64, scope: &str, slice: &str, pid: u32) -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let spec = ration_cgroup::ScopeSpec {
        unit: scope.to_string(),
        slice: slice.to_string(),
        pids: vec![pid],
        description: Some(format!("ration job {id}")),
        properties: Vec::new(),
    };
    rt.block_on(async {
        tokio::time::timeout(SCOPE_TIMEOUT, async {
            let sd = ration_cgroup::Systemd::connect_user().await?;
            sd.start_transient_scope(&spec).await
        })
        .await
        .map_err(|_| anyhow::anyhow!("timed out"))?
    })
}

/// A short preview of the parent shell's command line, from
/// `/proc/<pid>/cmdline` (NUL-separated argv joined with spaces).
fn command_preview(pid: u32) -> Option<String> {
    let raw = std::fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    preview_from_cmdline(&raw)
}

/// [`command_preview`] on raw cmdline bytes.
pub fn preview_from_cmdline(raw: &[u8]) -> Option<String> {
    let text = raw
        .split(|&b| b == 0)
        .filter(|a| !a.is_empty())
        .map(String::from_utf8_lossy)
        .collect::<Vec<_>>()
        .join(" ");
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let mut out: String = text.chars().take(PREVIEW_CHARS).collect();
    if text.chars().nth(PREVIEW_CHARS).is_some() {
        out.push('…');
    }
    Some(out)
}

/// `3m12s`, `45s`, `1h02m`, `0s`.
pub fn fmt_wait(ms: u64) -> String {
    let s = ms / 1000;
    let (h, m, s) = (s / 3600, (s / 60) % 60, s % 60);
    if h > 0 {
        format!("{h}h{m:02}m")
    } else if m > 0 {
        format!("{m}m{s:02}s")
    } else {
        format!("{s}s")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;

    #[test]
    fn wait_formatting() {
        assert_eq!(fmt_wait(0), "0s");
        assert_eq!(fmt_wait(45_900), "45s");
        assert_eq!(fmt_wait(192_000), "3m12s");
        assert_eq!(fmt_wait(3_725_000), "1h02m");
    }

    #[test]
    fn preview() {
        assert_eq!(
            preview_from_cmdline(b"bash\0-c\0ration enter; make -j8\0").as_deref(),
            Some("bash -c ration enter; make -j8")
        );
        assert_eq!(preview_from_cmdline(b""), None);
        let long = format!("bash\0-c\0{}", "é".repeat(1000));
        let p = preview_from_cmdline(long.as_bytes()).unwrap();
        assert_eq!(p.chars().count(), PREVIEW_CHARS + 1);
        assert!(p.ends_with('…'));
    }

    #[test]
    fn one_line_collapses() {
        assert_eq!(one_line("a\nb\r\n c"), "a b c");
    }

    fn test_paths(socket: PathBuf) -> Paths {
        let mut p = Paths::resolve(|_| None);
        p.socket = socket;
        p.slice = "rationtest.slice".into();
        p
    }

    fn sock(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ration-enter-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(name);
        let _ = std::fs::remove_file(&p);
        p
    }

    fn args() -> EnterArgs {
        EnterArgs {
            session: Some("s".into()),
            agent: None,
            agent_type: None,
            tool_use: Some("toolu_1".into()),
            lane: Some("job".into()),
        }
    }

    /// Whether the test process's parent is a shell (cargo test usually runs
    /// directly under cargo, so the shell check fails first).
    fn parent_is_shell() -> bool {
        let pp = rustix::process::getppid().unwrap().as_raw_nonzero().get() as u32;
        is_shell(&proc_comm(pp).unwrap_or_default())
    }

    #[test]
    fn fails_open_without_daemon() {
        let p = test_paths(sock("none.sock"));
        let mut said = Vec::new();
        let err = enter(&args(), &p, &mut |l| said.push(l)).unwrap_err();
        assert!(said.is_empty());
        assert!(
            err.contains("daemon not running") || err.contains("not a shell"),
            "{err}"
        );
    }

    #[test]
    fn queued_then_admitted_conversation() {
        if !parent_is_shell() {
            // The shell check runs before any IPC; nothing else to test here.
            let p = test_paths(sock("unused.sock"));
            let err = enter(&args(), &p, &mut |_| {}).unwrap_err();
            assert!(err.contains("not a shell"), "{err}");
            return;
        }
        let path = sock("q.sock");
        let l = UnixListener::bind(&path).unwrap();
        let h = std::thread::spawn(move || {
            let (s, _) = l.accept().unwrap();
            let mut w = s.try_clone().unwrap();
            let mut r = BufReader::new(s);
            let mut line = String::new();
            r.read_line(&mut line).unwrap();
            let req = ration_proto::decode_request(&line).unwrap();
            assert!(matches!(req, Request::Enter(ref e) if e.lane == Lane::Job));
            for resp in [
                Response::Queued { position: 2 },
                Response::Queued { position: 2 },
                Response::Queued { position: 1 },
                Response::Admitted {
                    id: 9,
                    scope: "job-9.scope".into(),
                    scope_created: true,
                    cpus: None,
                    waited_ms: 61_000,
                },
            ] {
                w.write_all(ration_proto::encode_response(&resp).unwrap().as_bytes()).unwrap();
            }
        });
        let p = test_paths(path);
        let mut said = Vec::new();
        enter(&args(), &p, &mut |l| said.push(l)).unwrap();
        h.join().unwrap();
        assert_eq!(
            said,
            vec![
                "ration: queued (position 2)",
                "ration: queued (position 1)",
                "ration: admitted after 1m01s"
            ]
        );
    }
}
