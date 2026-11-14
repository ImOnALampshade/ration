//! Shared harness for ration's functional and stress tests: simulated Claude
//! Code agents against a real daemon and a real, small systemd slice.
//!
//! Each simulated agent does what Claude Code does for one Bash tool call:
//! pipe the PreToolUse JSON into `ration hook pre-tool-use`, run the rewritten
//! command in a fresh `bash -c` (its own process group, killed on timeout the
//! way Claude Code does), then pipe the PostToolUse JSON into
//! `ration hook post-tool-use` and keep any `additionalContext`.
//!
//! - **One rig at a time, machine-wide.** [`Rig::new`] takes an exclusive
//!   `flock` on `$XDG_RUNTIME_DIR/ration-ft.lock` for its whole life, so test
//!   binaries started in parallel (several `cargo test` processes, agents
//!   working at once) still run their rigs one after another. Memory on the
//!   test machine is limited.
//! - **Watch mode.** With `RATION_FT_WATCH=1`, every rig uses the fixed
//!   socket `$XDG_RUNTIME_DIR/ration-watch.sock` and slice
//!   `rationwatch.slice`, so a TUI started with
//!   `RATION_SOCKET=$XDG_RUNTIME_DIR/ration-watch.sock RATION_SLICE=rationwatch.slice ration`
//!   can follow every test as it runs. Sessions are named `<test>.<agent>`.
//!
//! Every rig creates its own slice and stops it afterwards; nothing touches
//! the live ration setup or Claude Code settings.

#![allow(dead_code)]

use std::fs::{self, File};
use std::io::Write;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

pub const BIN: &str = env!("CARGO_BIN_EXE_ration");
pub const GIB: u64 = 1 << 30;

/// Tests share the machine's memory: never run two rigs at once, even if the
/// caller forgot `--test-threads=1`.
static SERIAL: Mutex<()> = Mutex::new(());
static RIG_SEQ: AtomicU64 = AtomicU64::new(0);
static CALL_SEQ: AtomicU64 = AtomicU64::new(0);

// ---------------------------------------------------------------------------
// Rig: one daemon + one slice
// ---------------------------------------------------------------------------

pub struct Limits {
    pub memory_high: &'static str,
    pub memory_max: &'static str,
    /// `MemorySwapMax`: `"0"` for none.
    pub swap_max: &'static str,
}

/// 1 GiB of RAM, no swap: a job that needs more is OOM-killed.
pub const ONE_GIB: Limits = Limits { memory_high: "1G", memory_max: "1G", swap_max: "0" };
/// 1 GiB of RAM plus 2 GiB of swap (ration's default swap allowance).
pub const ONE_GIB_2G_SWAP: Limits = Limits { memory_high: "1G", memory_max: "1G", swap_max: "2G" };

#[derive(Default, Debug)]
pub struct Observed {
    pub peak_memory: u64,
    pub peak_running_jobs: u64,
    pub peak_queued: u64,
    pub samples: u64,
    /// Samples where `ration status` answered.
    pub status_samples: u64,
}

pub struct Rig {
    pub dir: PathBuf,
    pub socket: PathBuf,
    pub slice: String,
    pub cgroup: PathBuf,
    daemon: Mutex<Option<Child>>,
    stop: Arc<AtomicBool>,
    observed: Arc<Mutex<Observed>>,
    sampler: Option<thread::JoinHandle<()>>,
    /// The test's name (sessions are `<test>.<agent>`).
    pub test: String,
    _serial: std::sync::MutexGuard<'static, ()>,
    /// Held for the rig's life: one rig at a time across processes.
    _machine_lock: File,
}

impl Rig {
    /// A daemon plus a fresh slice with `limits`, configured by
    /// `config_toml`. Blocks until no other rig (in any process) is running.
    pub fn new(test: &str, config_toml: &str, limits: &Limits) -> Rig {
        let serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let machine_lock = machine_lock();
        let watch = watch_mode();
        let n = RIG_SEQ.fetch_add(1, Ordering::SeqCst);
        let pid = std::process::id();
        let dir = std::env::temp_dir().join(format!("ration-ft-{pid}-{n}"));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(dir.join("state")).unwrap();
        fs::create_dir_all(dir.join("systemd")).unwrap();
        fs::create_dir_all(dir.join("work")).unwrap();
        fs::write(dir.join("config.toml"), config_toml).unwrap();

        // Unix socket paths are limited to 108 bytes: keep it short.
        let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
        let socket = if watch {
            runtime.join("ration-watch.sock")
        } else {
            runtime.join(format!("rft{pid}-{n}.sock"))
        };
        let _ = fs::remove_file(&socket);

        // No dashes: a dash would nest the slice under another one.
        let slice = if watch { "rationwatch.slice".to_string() } else { format!("rationft{pid}x{n}.slice") };
        if watch {
            eprintln!("== ration watch: {test}");
        }
        let uid = rustix::process::getuid().as_raw();
        let cgroup = PathBuf::from(format!(
            "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/{slice}"
        ));

        let status = Command::new("systemctl")
            .args(["--user", "set-property", "--runtime", &slice])
            .arg(format!("MemoryHigh={}", limits.memory_high))
            .arg(format!("MemoryMax={}", limits.memory_max))
            .arg(format!("MemorySwapMax={}", limits.swap_max))
            // As ration's slice does (setup's drop-in, dist/systemd/ration.slice).
            .arg("MemoryZSwapMax=0")
            .args(["TasksMax=512", "CPUQuota=400%", "CPUWeight=20"])
            .status()
            .expect("systemctl");
        assert!(status.success(), "systemctl set-property {slice} failed");

        let mut rig = Rig {
            dir,
            socket,
            slice,
            cgroup,
            daemon: Mutex::new(None),
            stop: Arc::new(AtomicBool::new(false)),
            observed: Arc::new(Mutex::new(Observed::default())),
            sampler: None,
            test: test.to_string(),
            _serial: serial,
            _machine_lock: machine_lock,
        };
        rig.start_daemon();
        rig.start_sampler();
        rig
    }

    pub fn envs(&self) -> Vec<(String, String)> {
        let bin_dir = Path::new(BIN).parent().unwrap();
        let path = format!("{}:{}", bin_dir.display(), std::env::var("PATH").unwrap_or_default());
        vec![
            ("PATH".into(), path),
            ("RATION_SOCKET".into(), self.socket.display().to_string()),
            ("RATION_SLICE".into(), self.slice.clone()),
            ("RATION_CONFIG".into(), self.dir.join("config.toml").display().to_string()),
            ("RATION_STATE_DIR".into(), self.dir.join("state").display().to_string()),
            ("RATION_CLAUDE_SETTINGS".into(), self.dir.join("claude-settings.json").display().to_string()),
            ("RATION_SYSTEMD_USER_DIR".into(), self.dir.join("systemd").display().to_string()),
        ]
    }

    pub fn command(&self, program: &str) -> Command {
        let mut c = Command::new(program);
        c.env_remove("RATION_DISABLE").envs(self.envs()).current_dir(self.dir.join("work"));
        c
    }

    pub fn start_daemon(&self) {
        let log = File::options().create(true).append(true).open(self.dir.join("daemon.log")).unwrap();
        let child = self
            .command(BIN)
            .arg("daemon")
            .stdin(Stdio::null())
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .expect("spawn daemon");
        *self.daemon.lock().unwrap() = Some(child);
        let deadline = Instant::now() + Duration::from_secs(5);
        while !self.socket.exists() {
            assert!(Instant::now() < deadline, "daemon did not create its socket:\n{}", self.daemon_log());
            thread::sleep(Duration::from_millis(50));
        }
    }

    /// SIGKILL the daemon, leaving its socket file behind (a crash).
    pub fn crash_daemon(&self) {
        if let Some(mut d) = self.daemon.lock().unwrap().take() {
            let _ = d.kill();
            let _ = d.wait();
        }
    }

    pub fn stop_daemon(&self) {
        let d = self.daemon.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(mut d) = d {
            let _ = Command::new("kill").args(["-TERM", &d.id().to_string()]).status();
            let deadline = Instant::now() + Duration::from_secs(5);
            while d.try_wait().ok().flatten().is_none() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(50));
            }
            let _ = d.kill();
            let _ = d.wait();
        }
    }

    pub fn daemon_log(&self) -> String {
        fs::read_to_string(self.dir.join("daemon.log")).unwrap_or_default()
    }

    pub fn start_sampler(&mut self) {
        let stop = self.stop.clone();
        let observed = self.observed.clone();
        let cgroup = self.cgroup.clone();
        let mut status_cmd = self.command(BIN);
        status_cmd.args(["status", "--json"]).stderr(Stdio::null());
        self.sampler = Some(thread::spawn(move || {
            while !stop.load(Ordering::SeqCst) {
                let mem = read_u64(&cgroup.join("memory.current")).unwrap_or(0);
                let running_queued = status_cmd
                    .output()
                    .ok()
                    .and_then(|o| serde_json::from_slice::<Value>(&o.stdout).ok())
                    .and_then(|v| {
                        let s = &v["daemon"]["snapshot"]["status"];
                        Some((s["running_jobs"].as_u64()?, s["queued_jobs"].as_u64()?))
                    });
                {
                    let mut o = observed.lock().unwrap();
                    o.peak_memory = o.peak_memory.max(mem);
                    o.samples += 1;
                    if let Some((running, queued)) = running_queued {
                        o.peak_running_jobs = o.peak_running_jobs.max(running);
                        o.peak_queued = o.peak_queued.max(queued);
                        o.status_samples += 1;
                    }
                }
                thread::sleep(Duration::from_millis(200));
            }
        }));
    }

    pub fn observed(&self) -> Observed {
        let o = self.observed.lock().unwrap();
        Observed { ..*o }
    }

    pub fn status(&self) -> Value {
        let out = self.command(BIN).args(["status", "--json"]).output().expect("ration status");
        serde_json::from_slice(&out.stdout).unwrap_or(Value::Null)
    }

    /// The daemon's snapshot (`Null` when it is offline).
    pub fn snapshot(&self) -> Value {
        self.status()["daemon"]["snapshot"].clone()
    }

    /// Finished jobs the daemon wrote to its history file.
    pub fn history(&self) -> Vec<Value> {
        fs::read_to_string(self.dir.join("state/history.jsonl"))
            .unwrap_or_default()
            .lines()
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect()
    }

    pub fn agent(&self, name: &str) -> Agent<'_> {
        let session = format!("{}.{name}", self.test);
        let a = Agent { rig: self, session, background: Mutex::new(Vec::new()) };
        a.hook("session-start", &json!({
            "hook_event_name": "SessionStart",
            "session_id": a.session,
            "cwd": self.dir.join("work"),
            "source": "startup",
        }));
        a
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(s) = self.sampler.take() {
            let _ = s.join();
        }
        self.stop_daemon();
        let _ = Command::new("systemctl").args(["--user", "stop", &self.slice]).status();
        let _ = fs::remove_file(&self.socket);
        if !thread::panicking() {
            let _ = fs::remove_dir_all(&self.dir);
        } else {
            eprintln!("rig kept for inspection: {}\ndaemon log:\n{}", self.dir.display(), self.daemon_log());
        }
    }
}

/// `RATION_FT_WATCH=1`: use the fixed watch socket and slice.
pub fn watch_mode() -> bool {
    std::env::var("RATION_FT_WATCH").is_ok_and(|v| v == "1")
}

/// Exclusive `flock` on `$XDG_RUNTIME_DIR/ration-ft.lock` (blocking).
fn machine_lock() -> File {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from).unwrap_or_else(std::env::temp_dir);
    let f = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(runtime.join("ration-ft.lock"))
        .expect("open the rig lock file");
    rustix::fs::flock(&f, rustix::fs::FlockOperation::LockExclusive).expect("flock the rig lock file");
    f
}

pub fn read_u64(p: &Path) -> Option<u64> {
    fs::read_to_string(p).ok()?.trim().parse().ok()
}

// ---------------------------------------------------------------------------
// Agent: one simulated Claude Code session
// ---------------------------------------------------------------------------

pub struct Agent<'r> {
    pub rig: &'r Rig,
    pub session: String,
    pub background: Mutex<Vec<Child>>,
}

#[derive(Debug)]
pub struct Call {
    pub original: String,
    pub rewritten: bool,
    pub exit: i32,
    pub timed_out: bool,
    pub stdout: String,
    pub stderr: String,
    /// `additionalContext` from the post-tool-use hook.
    pub context: Option<String>,
    pub elapsed: Duration,
}

impl Call {
    pub fn queued(&self) -> bool {
        self.stderr.contains("ration: queued")
    }
    pub fn ration_lines(&self) -> Vec<&str> {
        self.stderr.lines().filter(|l| l.starts_with("ration:")).collect()
    }
}

impl Agent<'_> {
    pub fn hook(&self, event: &str, input: &Value) -> Option<Value> {
        let mut child = self
            .rig
            .command(BIN)
            .args(["hook", event])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn hook");
        child.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "hooks must always exit 0 ({event})");
        let text = String::from_utf8_lossy(&out.stdout);
        if text.trim().is_empty() {
            None
        } else {
            Some(serde_json::from_str(&text).unwrap_or_else(|e| panic!("hook {event} printed non-JSON ({e}): {text}")))
        }
    }

    pub fn tool_input(command: &str, background: bool) -> Value {
        json!({"command": command, "description": "functional test", "run_in_background": background})
    }

    /// The pre-tool-use step: returns (command to run, rewritten?).
    pub fn pre(&self, tool_use_id: &str, command: &str, background: bool) -> (String, bool) {
        let out = self.hook("pre-tool-use", &json!({
            "hook_event_name": "PreToolUse",
            "session_id": self.session,
            "cwd": self.rig.dir.join("work"),
            "tool_name": "Bash",
            "tool_use_id": tool_use_id,
            "tool_input": Self::tool_input(command, background),
        }));
        let Some(out) = out else { return (command.to_string(), false) };
        let hso = &out["hookSpecificOutput"];
        assert!(hso.get("permissionDecision").is_none(), "pre-tool-use must never decide permissions: {out}");
        let updated = &hso["updatedInput"];
        assert_eq!(updated["description"], "functional test", "other tool_input fields must survive");
        let new = updated["command"].as_str().expect("updatedInput.command").to_string();
        assert!(new.starts_with("ration enter "), "unexpected rewrite: {new}");
        assert!(new.ends_with(command), "original command must be preserved byte for byte: {new}");
        (new, true)
    }

    pub fn post(&self, tool_use_id: &str, command: &str) -> Option<String> {
        let out = self.hook("post-tool-use", &json!({
            "hook_event_name": "PostToolUse",
            "session_id": self.session,
            "cwd": self.rig.dir.join("work"),
            "tool_name": "Bash",
            "tool_use_id": tool_use_id,
            "tool_input": Self::tool_input(command, false),
            "tool_response": {},
        }))?;
        out["hookSpecificOutput"]["additionalContext"].as_str().map(str::to_string)
    }

    /// One foreground Bash tool call, killed after `timeout` like Claude Code.
    pub fn bash(&self, command: &str, timeout: Duration) -> Call {
        let id = format!("toolu_ft{}", CALL_SEQ.fetch_add(1, Ordering::SeqCst));
        let start = Instant::now();
        let (to_run, rewritten) = self.pre(&id, command, false);

        let out_path = self.rig.dir.join(format!("{id}.out"));
        let err_path = self.rig.dir.join(format!("{id}.err"));
        let mut child = self
            .rig
            .command("bash")
            .arg("-c")
            .arg(&to_run)
            .stdin(Stdio::null())
            .stdout(File::create(&out_path).unwrap())
            .stderr(File::create(&err_path).unwrap())
            .process_group(0)
            .spawn()
            .expect("spawn bash");

        let mut timed_out = false;
        let status = loop {
            if let Some(s) = child.try_wait().unwrap() {
                break s;
            }
            if start.elapsed() > timeout && !timed_out {
                timed_out = true;
                kill_group(child.id(), "TERM");
                let grace = Instant::now();
                while child.try_wait().unwrap().is_none() && grace.elapsed() < Duration::from_secs(2) {
                    thread::sleep(Duration::from_millis(50));
                }
                kill_group(child.id(), "KILL");
            }
            thread::sleep(Duration::from_millis(20));
        };
        let exit = status.code().unwrap_or_else(|| {
            use std::os::unix::process::ExitStatusExt;
            128 + status.signal().unwrap_or(0)
        });
        let context = self.post(&id, command);
        Call {
            original: command.to_string(),
            rewritten,
            exit,
            timed_out,
            stdout: fs::read_to_string(&out_path).unwrap_or_default(),
            stderr: fs::read_to_string(&err_path).unwrap_or_default(),
            context,
            elapsed: start.elapsed(),
        }
    }

    /// A `run_in_background: true` Bash call: started, not waited for.
    pub fn bash_background(&self, command: &str) {
        let id = format!("toolu_ft{}", CALL_SEQ.fetch_add(1, Ordering::SeqCst));
        let (to_run, _) = self.pre(&id, command, true);
        let child = self
            .rig
            .command("bash")
            .arg("-c")
            .arg(&to_run)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .expect("spawn background bash");
        self.background.lock().unwrap().push(child);
    }

    pub fn end(&self) {
        self.hook("session-end", &json!({
            "hook_event_name": "SessionEnd",
            "session_id": self.session,
            "cwd": self.rig.dir.join("work"),
            "reason": "other",
        }));
    }
}

impl Drop for Agent<'_> {
    fn drop(&mut self) {
        for mut c in self.background.lock().unwrap().drain(..) {
            kill_group(c.id(), "KILL");
            let _ = c.wait();
        }
    }
}

/// Kills (and reaps) a child when dropped, so a failed assertion can't leave
/// it running and holding the test harness's output pipe open.
pub struct KillOnDrop(pub Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn kill_group(pgid: u32, sig: &str) {
    let _ = Command::new("kill")
        .args([format!("-{sig}"), "--".into(), format!("-{pgid}")])
        .stderr(Stdio::null())
        .status();
}

/// A command that holds `mb` MiB of real (touched) memory for `secs`.
pub fn hold(mb: u64, secs: u64) -> String {
    format!("python3 -c \"import time; b = bytearray(b'x') * ({mb} << 20); print('held {mb}'); time.sleep({secs})\"")
}

/// PIDs whose command line contains `needle`.
pub fn pids_matching(needle: &str) -> Vec<u32> {
    let mut v = Vec::new();
    for e in fs::read_dir("/proc").unwrap().flatten() {
        let Some(pid) = e.file_name().to_str().and_then(|s| s.parse::<u32>().ok()) else { continue };
        if let Ok(cmd) = fs::read(format!("/proc/{pid}/cmdline")) {
            let cmd = String::from_utf8_lossy(&cmd).replace('\0', " ");
            if cmd.contains(needle) && !cmd.contains("bash -c") {
                v.push(pid);
            }
        }
    }
    v
}

pub fn wait_until(timeout: Duration, mut f: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if f() {
            return true;
        }
        thread::sleep(Duration::from_millis(100));
    }
    f()
}

pub const CLAUDE_TIMEOUT: Duration = Duration::from_secs(120);

