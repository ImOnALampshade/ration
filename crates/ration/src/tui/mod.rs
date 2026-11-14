//! The TUI: `ration` with no arguments (DESIGN.md §6). ratatui + crossterm.
//!
//! - [`app`]: state (snapshot from the daemon's subscribe stream, live cgroup
//!   stats, selection, tab, filter) and key handling.
//! - [`ui`]: pure rendering of an [`app::App`] into a frame, testable with
//!   ratatui's `TestBackend`.
//! - [`actions`]: executing kill/pause/limit actions and sampling cgroups.
//!
//! Data: subscribe via [`crate::client::Client`] (in a background thread),
//! live stats read directly from cgroup files. If the daemon is down, still
//! show running scopes from the cgroup tree, labeled "daemon offline", and
//! retry connecting every few seconds.

pub mod actions;
pub mod app;
mod fmt;
pub mod ui;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crossterm::event::{self, Event, KeyEventKind};
use ration_proto::{Request, Response, Snapshot, Update};

use crate::client::{Client, ClientError};
use crate::config;

use app::{Action, App};

/// Time between cgroup samples.
const SAMPLE_EVERY: Duration = Duration::from_secs(1);
/// Time between daemon reconnect attempts.
const RETRY_EVERY: Duration = Duration::from_secs(1);

/// Messages from the socket reader thread.
#[derive(Debug)]
enum Msg {
    Snapshot(Box<Snapshot>),
    Update(Box<Update>),
    Disconnected,
}

/// Restores the terminal when dropped (normal exit, error, or unwinding).
/// ratatui's `init` also installs a panic hook that restores it first.
struct TerminalGuard;

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        ratatui::restore();
    }
}

/// Sleep up to `d`, waking early if `stop` is set.
fn nap(d: Duration, stop: &AtomicBool) {
    let end = Instant::now() + d;
    while Instant::now() < end && !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Connect, subscribe, forward everything; reconnect forever.
fn subscriber(socket: std::path::PathBuf, tx: Sender<Msg>, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::Relaxed) {
        if let Ok(mut c) = Client::connect(&socket) {
            if c.send(&Request::Subscribe).is_ok() && c.set_read_timeout(Some(Duration::from_millis(500))).is_ok() {
                loop {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let msg = match c.recv() {
                        Ok(Response::Snapshot(s)) => Msg::Snapshot(Box::new(s)),
                        Ok(Response::Update(u)) => Msg::Update(Box::new(u)),
                        Ok(_) => continue,
                        Err(ClientError::Timeout) => continue,
                        Err(_) => break,
                    };
                    if tx.send(msg).is_err() {
                        return;
                    }
                }
            }
            if tx.send(Msg::Disconnected).is_err() {
                return;
            }
        } else if tx.send(Msg::Disconnected).is_err() {
            return;
        }
        nap(RETRY_EVERY, &stop);
    }
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn drain(app: &mut App, rx: &Receiver<Msg>) {
    while let Ok(m) = rx.try_recv() {
        match m {
            Msg::Snapshot(s) => app.apply_snapshot(*s),
            Msg::Update(u) => app.apply_update(*u),
            Msg::Disconnected => app.set_offline(),
        }
    }
}

/// Entry point called by `main` when no subcommand is given. Sets up and
/// always restores the terminal.
pub fn run() -> anyhow::Result<()> {
    let (paths, _config, _warning) = config::load_from_env();
    let slice_dir = ration_cgroup::user_service_cgroup()
        .and_then(|base| ration_cgroup::slice_path(&base, &paths.slice))
        .ok();
    let mut app = App::new(paths.slice.clone(), slice_dir.clone());

    let stop = Arc::new(AtomicBool::new(false));
    let (tx, rx) = mpsc::channel();
    {
        let (socket, stop) = (paths.socket.clone(), stop.clone());
        std::thread::spawn(move || subscriber(socket, tx, stop));
    }

    let mut terminal = ratatui::try_init()?;
    let _guard = TerminalGuard;

    let start = Instant::now();
    let mut last_sample: Option<Instant> = None;
    let result = (|| -> anyhow::Result<()> {
        loop {
            if last_sample.map(|t| t.elapsed() >= SAMPLE_EVERY).unwrap_or(true) {
                last_sample = Some(Instant::now());
                app.now_ms = now_ms();
                app.apply_sample(actions::take_sample(slice_dir.as_deref(), start.elapsed().as_micros() as u64));
            }
            drain(&mut app, &rx);
            app.now_ms = now_ms();
            terminal.draw(|f| ui::draw(f, &app))?;

            if event::poll(Duration::from_millis(100))? {
                if let Event::Key(k) = event::read()? {
                    if k.kind == KeyEventKind::Press {
                        if let Some(action) = app.handle_key(k) {
                            run_action(&mut app, action, &paths);
                            last_sample = None; // refresh right away
                        }
                    }
                }
            }
            if app.should_quit {
                return Ok(());
            }
        }
    })();
    stop.store(true, Ordering::Relaxed);
    result
}

fn run_action(app: &mut App, action: Action, paths: &config::Paths) {
    let ctx = actions::Ctx {
        socket: paths.socket.clone(),
        slice: paths.slice.clone(),
        slice_dir: app.slice_dir.clone(),
        online: app.daemon_online,
        dropin: paths.limits_dropin(),
    };
    match actions::execute(&action, &ctx) {
        Ok(msg) => match action {
            Action::ApplyLimits(props) => app.limits_applied(props),
            _ => app.message = Some(msg),
        },
        Err(e) => app.message = Some(format!("error: {e}")),
    }
}
