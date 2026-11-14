//! `ration daemon`: the queue and admission service (DESIGN.md §4, §5).
//!
//! Responsibilities (this module and its children):
//! - Obtain the listening socket: from systemd socket activation
//!   (`LISTEN_FDS`/`LISTEN_PID`, fd 3) or bind [`crate::config::Paths::socket`]
//!   itself (removing a stale socket file first).
//! - Run a single-threaded tokio runtime; one task per connection speaking
//!   [`ration_proto`] newline-delimited JSON.
//! - Never spawn or run commands; only decide who may start.
//! - Create `job-<id>.scope` via [`ration_cgroup::Systemd`] on admission,
//!   adopting the `enter` request's `shell_pid`, and reply
//!   [`ration_proto::Response::Admitted`]. If the scope can't be created the
//!   reply is [`ration_proto::Response::Rejected`], so `enter` fails open
//!   and no slot stays taken.
//! - On startup rebuild running jobs from `job-*.scope` in the slice; pick
//!   job ids above every surviving scope id.
//! - Keep finished jobs in a ring buffer (`history_size`) and append them
//!   to `history.jsonl` (best effort).
//!
//! Submodules:
//! - [`queue`]: priority queue `(priority DESC, seq ASC)`.
//! - [`admission`]: the pure admission decision.
//! - [`state`]: all state transitions, synchronous and unit-tested.
//! - [`sessions`]: session registry and Claude process liveness.
//! - [`watch`]: per-scope limit-event recording and slot freeing.
//! - [`persist`]: best-effort files under the state directory.

pub mod admission;
pub mod persist;
pub mod queue;
pub mod sessions;
pub mod state;
pub mod watch;

#[cfg(test)]
mod itest;

use std::future::Future;
use std::os::fd::FromRawFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use clap::Args;
use ration_cgroup::{CgroupStats, ScopeSpec, Systemd};
use ration_proto::{
    decode_request, encode_response, EnterRequest, JobId, JobState, ProtoError, Request, Response, UnixMillis,
    Update, MAX_LINE_BYTES,
};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{broadcast, mpsc, Notify};

use crate::config::{Config, Paths};
use persist::StateDir;
use state::{next_job_id, Core, EnterOutcome, Outbox, QueueMsg, StopTarget};

/// Re-check interval while the queue is non-empty (§5).
const RECHECK: Duration = Duration::from_millis(500);
/// Claude process liveness check interval.
const LIVENESS: Duration = Duration::from_secs(2);
/// Bound on one D-Bus call.
const DBUS_TIMEOUT: Duration = Duration::from_secs(5);
/// Upper bound on a `QueryJob` wait, whatever the client asks for.
const MAX_QUERY_WAIT: Duration = Duration::from_secs(2);
/// While an `enter` is queued, repeat its `Queued` reply this often so the
/// client can tell a waiting daemon from a hung one (it fails open after
/// missing a few, see `crate::enter`).
pub(crate) const KEEPALIVE: Duration = Duration::from_secs(5);
/// After a failed or timed-out `StartTransientUnit`, how long to look for
/// the scope anyway (systemd may still have created it).
const SCOPE_GRACE: Duration = Duration::from_secs(1);
/// After `StopUnit` (SIGTERM), how long processes get to exit before the
/// daemon writes `cgroup.kill` (SIGKILL).
const STOP_GRACE: Duration = Duration::from_secs(5);

/// `ration daemon`.
#[derive(Debug, Clone, Args)]
pub struct DaemonArgs {}

/// Entry point called by `main`. Builds its own tokio runtime and runs until
/// SIGTERM/SIGINT.
pub fn run(args: DaemonArgs) -> Result<()> {
    let _ = args;
    let (paths, config, warning) = crate::config::load_from_env();
    if let Some(w) = warning {
        eprintln!("{w}");
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .context("starting the tokio runtime")?;
    rt.block_on(async move {
        let (listener, bound) = obtain_listener(&paths.socket)?;
        let r = serve(listener, paths.clone(), config, shutdown_signal()).await;
        if let Some(ours) = bound {
            remove_socket_if_ours(&paths.socket, ours);
        }
        // An error exits non-zero so systemd (Restart=on-failure) restarts
        // us; open connections are closed, so clients fail open.
        r
    })
}

pub(crate) fn now_ms() -> UnixMillis {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let (Ok(mut term), Ok(mut int)) = (signal(SignalKind::terminate()), signal(SignalKind::interrupt())) else {
        // Without signal handlers, run until killed.
        return std::future::pending().await;
    };
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
}

// ---------------------------------------------------------------------------
// Socket
// ---------------------------------------------------------------------------

/// Parse the socket-activation environment: `Some(n)` fds passed to us.
fn activation_fds(listen_pid: Option<&str>, listen_fds: Option<&str>, our_pid: u32) -> Option<u32> {
    let pid: u32 = listen_pid?.trim().parse().ok()?;
    if pid != our_pid {
        return None;
    }
    let n: u32 = listen_fds?.trim().parse().ok()?;
    (n >= 1).then_some(n)
}

/// `(device, inode)` of a socket file, to tell our socket from one a later
/// daemon bound at the same path.
type SocketId = (u64, u64);

fn socket_id(socket: &Path) -> Option<SocketId> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(socket).ok().map(|m| (m.dev(), m.ino()))
}

/// Remove the socket file on exit, but only if it is still the one we
/// bound. If it was deleted under us and another daemon has since bound a
/// fresh socket there, unlinking it would make that live daemon
/// unreachable (and every command would then run unconfined).
fn remove_socket_if_ours(socket: &Path, ours: SocketId) {
    if socket_id(socket) == Some(ours) {
        let _ = std::fs::remove_file(socket);
    }
}

/// The listening socket and, if we bound it ourselves (and so should remove
/// the file on exit), the identity of the file we bound.
fn obtain_listener(socket: &Path) -> Result<(UnixListener, Option<SocketId>)> {
    let lp = std::env::var("LISTEN_PID").ok();
    let lf = std::env::var("LISTEN_FDS").ok();
    if activation_fds(lp.as_deref(), lf.as_deref(), std::process::id()).is_some() {
        // SAFETY: systemd passes the first socket as fd 3 (SD_LISTEN_FDS_START)
        // and nothing else in this process owns it.
        let std_l = unsafe { std::os::unix::net::UnixListener::from_raw_fd(3) };
        if std_l.local_addr().is_ok() && std_l.set_nonblocking(true).is_ok() {
            if let Ok(l) = UnixListener::from_std(std_l) {
                return Ok((l, None));
            }
        } else {
            // Not a Unix listener after all: don't close fd 3 under anyone.
            std::mem::forget(std_l);
        }
    }
    let l = bind_socket(socket)?;
    // A missing identity only means we can't remove the file on exit.
    Ok((l, socket_id(socket)))
}

/// Bind `socket`, replacing a stale socket file but never a live daemon.
pub(crate) fn bind_socket(socket: &Path) -> Result<UnixListener> {
    if socket.exists() {
        if std::os::unix::net::UnixStream::connect(socket).is_ok() {
            bail!("another daemon is already listening on {}", socket.display());
        }
        std::fs::remove_file(socket).with_context(|| format!("removing stale {}", socket.display()))?;
    }
    if let Some(parent) = socket.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    let l = std::os::unix::net::UnixListener::bind(socket).with_context(|| format!("binding {}", socket.display()))?;
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600));
    l.set_nonblocking(true)?;
    Ok(UnixListener::from_std(l)?)
}

// ---------------------------------------------------------------------------
// Shared state
// ---------------------------------------------------------------------------

/// Everything the tasks share.
pub(crate) struct Shared {
    core: Mutex<Core>,
    paths: Paths,
    /// Absolute cgroup directory of the slice; `None` if the user manager's
    /// cgroup can't be found (then every `enter` fails open).
    pub(crate) slice_dir: Option<PathBuf>,
    updates: broadcast::Sender<Update>,
    finished: broadcast::Sender<JobId>,
    pub(crate) kick_admission: Notify,
    pub(crate) nudge_watch: Notify,
    new_scopes: mpsc::UnboundedSender<PathBuf>,
    systemd: tokio::sync::Mutex<Option<Systemd>>,
    state_dir: StateDir,
    /// Check an `enter`'s `shell_pid` against the connecting process
    /// (`SO_PEERCRED`). Off only in tests that use stand-in shells.
    verify_peer: bool,
}

impl Shared {
    /// Run `f` under the lock, then publish whatever it queued.
    pub(crate) fn with_core<R>(&self, f: impl FnOnce(&mut Core) -> R) -> R {
        let (r, out) = {
            let mut g = self.core.lock().unwrap_or_else(|e| e.into_inner());
            let r = f(&mut g);
            (r, g.take_outbox())
        };
        self.publish(out);
        r
    }

    fn publish(&self, out: Outbox) {
        for u in out.updates {
            let _ = self.updates.send(u);
        }
        for j in out.finished {
            let _ = self.finished.send(j.id);
            self.state_dir.remove_job(j.id);
            let _ = self.state_dir.append_history(&j);
        }
    }

    fn slice_stats(&self) -> Option<CgroupStats> {
        ration_cgroup::read_stats(self.slice_dir.as_deref()?).ok()
    }

    /// The systemd connection, (re)connecting if needed.
    async fn systemd(&self) -> Option<Systemd> {
        let mut g = self.systemd.lock().await;
        if g.is_none() {
            if let Ok(Ok(sd)) = tokio::time::timeout(DBUS_TIMEOUT, Systemd::connect_user()).await {
                *g = Some(sd);
            }
        }
        g.clone()
    }

    async fn drop_systemd(&self) {
        *self.systemd.lock().await = None;
    }

    fn run_admission(&self) {
        let stats = self.slice_stats();
        let now = now_ms();
        self.with_core(|c| c.admission_pass(stats.as_ref(), now));
    }
}

// ---------------------------------------------------------------------------
// Serving
// ---------------------------------------------------------------------------

/// Serve on `listener` until `shutdown` completes. Restores surviving jobs
/// first. Must run inside a tokio runtime with time and IO enabled. Returns
/// an error if one of the daemon's background tasks (admission, watcher,
/// liveness) ends, since the daemon can't work correctly without it.
pub(crate) async fn serve(
    listener: UnixListener,
    paths: Paths,
    config: Config,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    serve_with(listener, paths, config, shutdown, true).await
}

/// [`serve`] with the peer check configurable (tests use stand-in shells
/// that are not the connecting process's parent).
pub(crate) async fn serve_with(
    listener: UnixListener,
    paths: Paths,
    config: Config,
    shutdown: impl Future<Output = ()>,
    verify_peer: bool,
) -> Result<()> {
    let slice_dir = ration_cgroup::user_service_cgroup()
        .and_then(|base| ration_cgroup::slice_path(&base, &paths.slice))
        .ok();
    let state_dir = StateDir::new(paths.state_dir.clone());

    // Restart rebuild (§4).
    let surviving = slice_dir
        .as_deref()
        .and_then(|d| ration_cgroup::list_job_scopes(d).ok())
        .unwrap_or_default();
    let ids: Vec<JobId> = surviving.iter().map(|(id, _)| *id).collect();
    let next = next_job_id(&ids, state_dir.read_last_id());
    let mut core = Core::new(&config, &paths.slice, next, now_ms());
    let slice_now = watch::slice_counters(slice_dir.as_deref());
    for (id, dir) in &surviving {
        core.restore(*id, dir.clone(), state_dir.read_job(*id), slice_now);
    }
    state_dir.prune_jobs(&ids);
    // Sessions from before a restart, so liveness cleanup still covers them
    // (dead ones are cleaned up by the first liveness pass).
    for saved in state_dir.read_sessions() {
        core.restore_session(saved.info, saved.pid_start);
    }
    // "Pause all" survives a restart in the slice's cgroup.freeze.
    let frozen = slice_dir
        .as_deref()
        .and_then(|d| std::fs::read_to_string(d.join("cgroup.freeze")).ok())
        .is_some_and(|v| v.trim() == "1");
    core.restore_paused_all(frozen);
    let _ = core.take_outbox();

    let (updates, _) = broadcast::channel(1024);
    let (finished, _) = broadcast::channel(256);
    let (scope_tx, scope_rx) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        core: Mutex::new(core),
        paths,
        slice_dir,
        updates,
        finished,
        kick_admission: Notify::new(),
        nudge_watch: Notify::new(),
        new_scopes: scope_tx,
        systemd: tokio::sync::Mutex::new(None),
        state_dir,
        verify_peer,
    });
    for (_, dir) in surviving {
        let _ = shared.new_scopes.send(dir);
    }

    // Background tasks run forever; if one ends (a panic, a bug), the
    // daemon can no longer admit or free jobs, so it exits instead.
    let mut background = tokio::task::JoinSet::new();
    background.spawn(watch::run(shared.clone(), scope_rx));
    background.spawn(admission_loop(shared.clone()));
    background.spawn(liveness_loop(shared.clone()));
    let mut conns = tokio::task::JoinSet::new();

    tokio::pin!(shutdown);
    let result = loop {
        tokio::select! {
            _ = &mut shutdown => break Ok(()),
            r = listener.accept() => match r {
                Ok((stream, _)) => {
                    let sh = shared.clone();
                    conns.spawn(async move { handle_conn(sh, stream).await });
                }
                // EMFILE and friends: back off briefly instead of spinning.
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            },
            Some(r) = background.join_next() => {
                let why = match r {
                    Err(e) if e.is_panic() => "panicked",
                    _ => "stopped",
                };
                eprintln!("ration daemon: a background task {why}; exiting so systemd restarts the daemon");
                break Err(anyhow::anyhow!("background task {why}"));
            }
            // Reap finished connection tasks so the set doesn't grow.
            Some(_) = conns.join_next() => {}
        }
    };
    background.abort_all();
    conns.abort_all();
    result
}

async fn admission_loop(shared: Arc<Shared>) {
    loop {
        let queued = shared.with_core(|c| c.queue_len() > 0);
        if queued {
            tokio::select! {
                _ = shared.kick_admission.notified() => {}
                _ = tokio::time::sleep(RECHECK) => {}
            }
        } else {
            shared.kick_admission.notified().await;
        }
        shared.run_admission();
    }
}

async fn liveness_loop(shared: Arc<Shared>) {
    loop {
        tokio::time::sleep(LIVENESS).await;
        let dead = shared.with_core(|c| c.sessions().dead_sessions(sessions::pid_alive));
        for sid in dead {
            end_session(&shared, &sid).await;
        }
    }
}

/// End a session and stop its remaining scopes.
async fn end_session(shared: &Shared, session_id: &str) {
    shared.state_dir.remove_session(session_id);
    let targets = shared.with_core(|c| c.session_end(session_id, now_ms()));
    for t in &targets {
        stop_scope(shared, t).await;
    }
    if !targets.is_empty() {
        shared.nudge_watch.notify_one();
    }
}

/// Stop a job's scope: systemd `StopUnit` (SIGTERM), falling back to
/// `cgroup.kill`. `StopUnit` succeeds as soon as the stop job is queued, and
/// systemd then waits its default stop timeout (90 s) before SIGKILLing
/// processes that ignore SIGTERM, so if the scope is still populated
/// [`STOP_GRACE`] after the request, the daemon kills it itself (in the
/// background: callers such as `SessionEnd` must not wait that long).
async fn stop_scope(shared: &Shared, t: &StopTarget) {
    let asked = Instant::now();
    let stopped = match shared.systemd().await {
        Some(sd) => matches!(tokio::time::timeout(DBUS_TIMEOUT, sd.stop_unit(&t.unit)).await, Ok(Ok(()))),
        None => false,
    };
    if !stopped {
        let _ = std::fs::write(t.dir.join("cgroup.kill"), "1");
        return;
    }
    if scope_populated(&t.dir) {
        let dir = t.dir.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until((asked + STOP_GRACE).into()).await;
            if scope_populated(&dir) {
                let _ = std::fs::write(dir.join("cgroup.kill"), "1");
            }
        });
    }
}

/// Whether a scope's cgroup still exists and has processes in it.
fn scope_populated(dir: &Path) -> bool {
    std::fs::read_to_string(dir.join("cgroup.events"))
        .is_ok_and(|v| ration_cgroup::stats::parse_cgroup_events(&v).0 != Some(false))
}

// ---------------------------------------------------------------------------
// Connections
// ---------------------------------------------------------------------------

/// Read one `\n`-terminated line of at most [`MAX_LINE_BYTES`]. `Ok(None)`
/// on EOF.
async fn read_line<R: AsyncBufRead + Unpin>(r: &mut R) -> std::io::Result<Option<String>> {
    let mut buf = Vec::new();
    let n = (&mut *r).take(MAX_LINE_BYTES as u64 + 1).read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > MAX_LINE_BYTES {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "line too long"));
    }
    String::from_utf8(buf)
        .map(Some)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

async fn send(w: &mut OwnedWriteHalf, resp: &Response) -> std::io::Result<()> {
    let line = encode_response(resp).map_err(std::io::Error::other)?;
    w.write_all(line.as_bytes()).await
}

/// Wait until the peer closes its end (or errors). Data is ignored.
async fn peer_closed<R: AsyncRead + Unpin>(r: &mut R) {
    let mut buf = [0u8; 256];
    loop {
        match r.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
    }
}

async fn handle_conn(shared: Arc<Shared>, stream: UnixStream) {
    // The kernel translates the peer pid into our pid namespace.
    let peer_pid = stream.peer_cred().ok().and_then(|c| c.pid());
    let (rd, mut wr) = stream.into_split();
    let mut rd = BufReader::new(rd);
    loop {
        let line = match read_line(&mut rd).await {
            Ok(Some(l)) => l,
            _ => return,
        };
        if line.trim().is_empty() {
            continue;
        }
        let req = match decode_request(&line) {
            Ok(r) => r,
            Err(e) => {
                let fatal = matches!(e, ProtoError::VersionMismatch { .. });
                let _ = send(&mut wr, &Response::Error { message: e.to_string() }).await;
                if fatal {
                    return;
                }
                continue;
            }
        };
        match req {
            Request::Enter(r) => return handle_enter(&shared, r, peer_pid, rd, wr).await,
            Request::Subscribe => return handle_subscribe(&shared, rd, wr).await,
            other => {
                let resp = handle_simple(&shared, other).await;
                if send(&mut wr, &resp).await.is_err() {
                    return;
                }
            }
        }
    }
}

async fn handle_simple(shared: &Shared, req: Request) -> Response {
    let now = now_ms();
    match req {
        Request::RegisterJob(r) => {
            shared.with_core(|c| c.register(r, now));
            Response::Ok
        }
        Request::SessionStart(s) => {
            let pid_start = s.claude_pid.and_then(sessions::proc_start_time);
            let id = s.session_id.clone();
            let info = shared.with_core(|c| {
                c.session_start(s, pid_start, now);
                c.sessions().get(&id).cloned()
            });
            if let Some(info) = info {
                let _ = shared.state_dir.write_session(&persist::SavedSession { info, pid_start });
            }
            Response::Ok
        }
        Request::SessionEnd { session_id } => {
            end_session(shared, &session_id).await;
            Response::Ok
        }
        Request::QueryJob { tool_use_id, wait_ms } => query_job(shared, &tool_use_id, wait_ms).await,
        Request::Kill { id } => match shared.with_core(|c| c.request_kill(id, now)) {
            Ok(None) => Response::Ok,
            Ok(Some(t)) => {
                stop_scope(shared, &t).await;
                shared.nudge_watch.notify_one();
                Response::Ok
            }
            Err(message) => Response::Error { message },
        },
        Request::Pause { id } | Request::Resume { id } => {
            let pause = matches!(req, Request::Pause { .. });
            let dir = match shared.with_core(|c| c.scope_dir(id)) {
                Ok(d) => d,
                Err(message) => return Response::Error { message },
            };
            match ration_cgroup::set_frozen(&dir, pause) {
                Ok(()) => {
                    shared.with_core(|c| c.set_paused(id, pause));
                    Response::Ok
                }
                Err(e) => Response::Error { message: format!("{e:#}") },
            }
        }
        Request::PauseAll | Request::ResumeAll => {
            let pause = matches!(req, Request::PauseAll);
            let Some(dir) = shared.slice_dir.as_deref() else {
                return Response::Error { message: "slice cgroup not found".into() };
            };
            match ration_cgroup::set_frozen(dir, pause) {
                Ok(()) => {
                    shared.with_core(|c| c.set_paused_all(pause, now));
                    if !pause {
                        shared.kick_admission.notify_one();
                    }
                    Response::Ok
                }
                Err(e) => Response::Error { message: format!("{e:#}") },
            }
        }
        Request::Status => Response::Status(shared.with_core(|c| c.status(now))),
        Request::Enter(_) | Request::Subscribe => Response::Error { message: "unexpected request".into() },
    }
}

/// Answer `QueryJob`, waiting (bounded) for a live job to finalize.
async fn query_job(shared: &Shared, tool_use_id: &str, wait_ms: u64) -> Response {
    let deadline = Instant::now() + Duration::from_millis(wait_ms).min(MAX_QUERY_WAIT);
    let mut fin = shared.finished.subscribe();
    loop {
        let job = shared.with_core(|c| c.job_by_tool_use(tool_use_id));
        // A lingering job's command is done; its leftovers may run for hours.
        let pending = job.as_ref().is_some_and(|j| !j.state.is_terminal() && !j.lingering);
        if !pending || Instant::now() >= deadline {
            return Response::Job { job };
        }
        // Ask the watcher for a fresh look, then wait for any job to finish
        // (re-checking periodically in case the broadcast lagged).
        shared.nudge_watch.notify_one();
        tokio::select! {
            _ = fin.recv() => {}
            _ = tokio::time::sleep_until(deadline.into()) => {}
            _ = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
    }
}

async fn handle_subscribe(shared: &Shared, mut rd: BufReader<tokio::net::unix::OwnedReadHalf>, mut wr: OwnedWriteHalf) {
    // Subscribe before the snapshot so nothing falls in between.
    let mut rx = shared.updates.subscribe();
    let snap = shared.with_core(|c| c.snapshot(now_ms()));
    if send(&mut wr, &Response::Snapshot(snap)).await.is_err() {
        return;
    }
    loop {
        let resp = tokio::select! {
            u = rx.recv() => match u {
                Ok(u) => Response::Update(u),
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    Response::Snapshot(shared.with_core(|c| c.snapshot(now_ms())))
                }
                Err(broadcast::error::RecvError::Closed) => return,
            },
            _ = peer_closed(&mut rd) => return,
        };
        if send(&mut wr, &resp).await.is_err() {
            return;
        }
    }
}

/// Releases a job if its `enter` connection task ends (error, panic,
/// disconnect) before the job got a scope or was resolved.
struct EnterGuard<'a> {
    shared: &'a Shared,
    id: JobId,
    done: bool,
}

impl Drop for EnterGuard<'_> {
    fn drop(&mut self) {
        if !self.done && self.shared.with_core(|c| c.release_unresolved(self.id, now_ms())) {
            self.shared.kick_admission.notify_one();
        }
    }
}

/// Check that `shell_pid` (as reported by the client, in its own pid
/// namespace) is the parent of the connecting process `peer_pid` (as the
/// kernel reports it, in ours) and is a shell. A client in another pid
/// namespace (e.g. a sandbox) reports a pid that means something else here;
/// adopting, re-pinning or killing that would hit an unrelated process.
fn verify_shell_pid(peer_pid: Option<i32>, shell_pid: u32) -> Result<(), String> {
    let peer = peer_pid.filter(|p| *p > 0).ok_or("could not identify the connecting process")?;
    let stat = std::fs::read_to_string(format!("/proc/{peer}/stat"))
        .map_err(|_| "the connecting process is not visible to the daemon (different pid namespace?)")?;
    let ppid = parse_stat_ppid(&stat).ok_or("could not read the connecting process's parent")?;
    if ppid != shell_pid {
        return Err(format!(
            "reported shell pid {shell_pid} is not the caller's parent ({ppid}); different pid namespace?"
        ));
    }
    let comm = crate::hook::proc_comm(ppid).unwrap_or_default();
    if !crate::hook::is_shell(&comm) {
        return Err(format!("the caller's parent is {comm:?}, not a shell"));
    }
    Ok(())
}

/// Field 4 (ppid) of a `/proc/<pid>/stat` line.
fn parse_stat_ppid(stat: &str) -> Option<u32> {
    let rest = &stat[stat.rfind(')')? + 1..];
    rest.split_whitespace().nth(1)?.parse().ok()
}

async fn handle_enter(
    shared: &Shared,
    req: EnterRequest,
    peer_pid: Option<i32>,
    mut rd: BufReader<tokio::net::unix::OwnedReadHalf>,
    mut wr: OwnedWriteHalf,
) {
    if shared.slice_dir.is_none() {
        let reason = "the systemd user manager's cgroup was not found".to_string();
        let _ = send(&mut wr, &Response::Rejected { reason }).await;
        return;
    }
    if shared.verify_peer {
        if let Err(reason) = verify_shell_pid(peer_pid, req.shell_pid) {
            let _ = send(&mut wr, &Response::Rejected { reason }).await;
            return;
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let stats = shared.slice_stats();
    let now = now_ms();
    let outcome = shared.with_core(|c| c.enter(req, now, stats.as_ref(), tx));
    let (id, position) = match outcome {
        EnterOutcome::Rejected(reason) => {
            let _ = send(&mut wr, &Response::Rejected { reason }).await;
            return;
        }
        EnterOutcome::Admitted(id) => (id, None),
        EnterOutcome::Queued { id, position } => (id, Some(position)),
    };
    let _ = shared.state_dir.write_last_id(id);
    let mut guard = EnterGuard { shared, id, done: false };

    if let Some(mut position) = position {
        // Wake the admission loop: it sleeps without a timer while the
        // queue is empty, and must re-check every 500 ms from now on.
        shared.kick_admission.notify_one();
        let mut connected = send(&mut wr, &Response::Queued { position }).await.is_ok();
        let mut keepalive = tokio::time::interval_at(tokio::time::Instant::now() + KEEPALIVE, KEEPALIVE);
        while connected {
            tokio::select! {
                _ = keepalive.tick() => {
                    connected = send(&mut wr, &Response::Queued { position }).await.is_ok();
                }
                msg = rx.recv() => match msg {
                    Some(QueueMsg::Position(p)) => {
                        position = p;
                        connected = send(&mut wr, &Response::Queued { position }).await.is_ok();
                    }
                    Some(QueueMsg::Admitted) => break,
                    None => {
                        // Removed from the queue by someone else (kill).
                        guard.done = true;
                        let killed = shared.with_core(|c| c.job(id)).is_some_and(|j| j.state == JobState::Killed);
                        if killed {
                            kill_waiting_shell(shared, id);
                        }
                        let reason = if killed { "killed while queued" } else { "removed from the queue" };
                        let _ = send(&mut wr, &Response::Rejected { reason: reason.into() }).await;
                        return;
                    }
                },
                _ = peer_closed(&mut rd) => connected = false,
            }
        }
        if !connected {
            // Gone while queued: cancel. If it was admitted in the meantime,
            // fall through and create the scope anyway; the shell may still
            // run the command (enter was killed, not the shell).
            if shared.with_core(|c| c.cancel(id, now_ms())) {
                guard.done = true;
                return;
            }
        }
    }
    admit(shared, id, &mut wr).await;
    guard.done = true;
}

/// SIGKILL the shell of a job killed while queued, so its command never
/// starts. The shell is alive: its `ration enter` child was just talking to us.
fn kill_waiting_shell(shared: &Shared, id: JobId) {
    let pid = shared.with_core(|c| c.job(id)).and_then(|j| j.shell_pid);
    if let Some(pid) = pid.and_then(|p| rustix::process::Pid::from_raw(p as i32)) {
        let _ = rustix::process::kill_process(pid, rustix::process::Signal::KILL);
    }
}

/// The job has a slot: create its scope around the shell and reply.
async fn admit(shared: &Shared, id: JobId, wr: &mut OwnedWriteHalf) {
    let Some(info) = shared.with_core(|c| c.job(id)) else {
        let _ = send(wr, &Response::Rejected { reason: "job vanished".into() }).await;
        return;
    };
    let unit = ration_cgroup::scope_unit_name(id);
    let result: Result<()> = async {
        let pid = info.shell_pid.context("no shell pid")?;
        let sd = shared.systemd().await.context("no D-Bus connection to the systemd user manager")?;
        let spec = ScopeSpec {
            unit: unit.clone(),
            slice: shared.paths.slice.clone(),
            pids: vec![pid],
            description: Some(format!("ration {} job {id}", info.lane)),
            properties: Vec::new(),
        };
        match tokio::time::timeout(DBUS_TIMEOUT, sd.start_transient_scope(&spec)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => {
                shared.drop_systemd().await;
                Err(e)
            }
            Err(_) => {
                shared.drop_systemd().await;
                bail!("timed out creating {unit}")
            }
        }
    }
    .await;
    // The request may have reached systemd even though we saw an error or
    // a timeout (a slow manager): if the scope exists, the shell is
    // confined, so track it rather than report "unconfined".
    let result = match result {
        Err(e) if info.shell_pid.is_some() => match shared.slice_dir.as_deref() {
            Some(sd) if scope_appeared(&sd.join(&unit), SCOPE_GRACE).await => Ok(()),
            _ => Err(e),
        },
        r => r,
    };

    let now = now_ms();
    let waited_ms = info.started_at.unwrap_or(now).saturating_sub(info.queued_at.unwrap_or(now));
    match result {
        Ok(()) => {
            let dir = shared.slice_dir.as_deref().map(|d| d.join(&unit)).unwrap_or_default();
            let slice_now = watch::slice_counters(shared.slice_dir.as_deref());
            let shell_start = info.shell_pid.and_then(sessions::proc_start_time);
            let (job, cpus) = shared.with_core(|c| {
                c.scope_ready(id, dir.clone(), slice_now, shell_start);
                (c.job(id), c.cpus().to_string())
            });
            if let Some(j) = &job {
                let _ = shared.state_dir.write_job(j);
            }
            let _ = shared.new_scopes.send(dir);
            if let Some(pid) = info.shell_pid {
                // `enter` sets it too; doing it here keeps old clients right.
                let _ = ration_cgroup::set_affinity_from_list(pid, &cpus);
            }
            let resp = Response::Admitted { id, scope: unit, scope_created: true, cpus: Some(cpus), waited_ms };
            let _ = send(wr, &resp).await;
        }
        Err(e) => {
            shared.with_core(|c| c.scope_failed(id, now));
            shared.kick_admission.notify_one();
            let reason = format!("could not create the job scope: {e:#}");
            let _ = send(wr, &Response::Rejected { reason }).await;
        }
    }
}

/// Whether the scope's cgroup directory exists, waiting up to `grace`.
async fn scope_appeared(dir: &Path, grace: Duration) -> bool {
    let deadline = Instant::now() + grace;
    loop {
        if dir.is_dir() {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_ppid_and_peer_check() {
        assert_eq!(parse_stat_ppid("12 (a) b)) S 345 12 12 0"), Some(345));
        assert_eq!(parse_stat_ppid("garbage"), None);
        // Our own parent is (normally) cargo, not a shell; a wrong pid is
        // rejected either way.
        let me = std::process::id() as i32;
        let parent = rustix::process::getppid().unwrap().as_raw_nonzero().get() as u32;
        assert!(verify_shell_pid(Some(me), parent.wrapping_add(1)).is_err());
        assert!(verify_shell_pid(None, parent).is_err());
        let ok = verify_shell_pid(Some(me), parent);
        let parent_is_shell = crate::hook::is_shell(&crate::hook::proc_comm(parent).unwrap_or_default());
        assert_eq!(ok.is_ok(), parent_is_shell, "{ok:?}");
    }

    #[test]
    fn socket_activation_env() {
        assert_eq!(activation_fds(Some("42"), Some("1"), 42), Some(1));
        assert_eq!(activation_fds(Some("42"), Some("2"), 42), Some(2));
        assert_eq!(activation_fds(Some("41"), Some("1"), 42), None);
        assert_eq!(activation_fds(Some("42"), Some("0"), 42), None);
        assert_eq!(activation_fds(None, Some("1"), 42), None);
        assert_eq!(activation_fds(Some("x"), Some("1"), 42), None);
    }

    #[test]
    fn stale_socket_is_replaced_live_one_is_not() {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let dir = std::env::temp_dir().join(format!("ration-sock-test-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let sock = dir.join("sub/r.sock");
            let l = bind_socket(&sock).unwrap();
            // Live listener: refuse.
            assert!(bind_socket(&sock).is_err());
            drop(l);
            // Stale file left behind: replaced.
            assert!(sock.exists());
            let l2 = bind_socket(&sock).unwrap();
            // A daemon whose socket was deleted and re-bound by another one
            // must not remove the other daemon's socket on exit.
            let old_id = socket_id(&sock).unwrap();
            std::fs::remove_file(&sock).unwrap();
            drop(l2);
            let _l3 = bind_socket(&sock).unwrap();
            remove_socket_if_ours(&sock, old_id);
            assert!(sock.exists(), "removed another daemon's socket");
            assert!(std::os::unix::net::UnixStream::connect(&sock).is_ok());
            let new_id = socket_id(&sock).unwrap();
            remove_socket_if_ours(&sock, new_id);
            assert!(!sock.exists());
            std::fs::remove_dir_all(&dir).unwrap();
        });
    }
}
