//! `ration hook <event>`: Claude Code hook handlers (DESIGN.md §2, §4, §7, §A1).
//!
//! Reads the hook JSON from stdin, writes hook JSON (or nothing) to stdout.
//!
//! - `session-start`: [`ration_proto::Request::SessionStart`] with
//!   `claude_pid` = the Claude Code process (our parent, or its parent when
//!   the hook was started through `sh -c`).
//! - `pre-tool-use` (matcher `Bash`): classify the lane
//!   ([`crate::lanes::classify`]) and return `hookSpecificOutput.updatedInput`
//!   = the full original `tool_input` with `command` replaced by
//!   `ration enter --session S --agent A --agent-type Y --tool-use T --lane L; <original>`.
//!   Argument values are sanitized to `[A-Za-z0-9._:-]`, max 64 chars, and
//!   omitted if empty. Never returns `permissionDecision`. A command that
//!   already starts with `ration enter` is left alone. Afterwards registers
//!   the job metadata ([`ration_proto::Request::RegisterJob`]) best-effort.
//! - `post-tool-use` / `post-tool-use-failure`:
//!   [`ration_proto::Request::QueryJob`] with `wait_ms = 300`; if a limit was
//!   hit, return `hookSpecificOutput.additionalContext` explaining it.
//! - `session-end`: [`ration_proto::Request::SessionEnd`].
//!
//! **Fail open:** on any error print nothing and exit 0. Socket connect and
//! read timeouts are 200 ms (plus the bounded 300 ms wait in post-tool-use).
//!
//! Setting `RATION_DISABLE=1` in Claude Code's environment turns every hook
//! into a no-op. If the daemon socket does not exist (ration.socket not
//! enabled) the pre-tool-use hook does not rewrite, so an un-set-up install
//! never adds a prompt-triggering prefix or a warning to every command.

use std::io::{Read, Write};
use std::path::Path;
use std::time::Duration;

use clap::{Args, ValueEnum};
use ration_proto::{JobInfo, JobState, Lane, RegisterJob, Request, Response, SessionStart};
use serde_json::{json, Map, Value};

use crate::client::{Client, CONNECT_TIMEOUT, READ_TIMEOUT};
use crate::config::{Config, Paths};
use crate::lanes::{classify, FastLane};

/// Hook events, as named on the command line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HookEvent {
    SessionStart,
    PreToolUse,
    PostToolUse,
    /// `PostToolUseFailure` (the tool call failed, e.g. non-zero exit or
    /// killed); handled like `post-tool-use`.
    PostToolUseFailure,
    SessionEnd,
}

impl HookEvent {
    /// The `hookEventName` Claude Code expects in `hookSpecificOutput`.
    fn event_name(self) -> &'static str {
        match self {
            HookEvent::SessionStart => "SessionStart",
            HookEvent::PreToolUse => "PreToolUse",
            HookEvent::PostToolUse => "PostToolUse",
            HookEvent::PostToolUseFailure => "PostToolUseFailure",
            HookEvent::SessionEnd => "SessionEnd",
        }
    }
}

/// `ration hook <event>`.
#[derive(Debug, Clone, Args)]
pub struct HookArgs {
    /// Which hook event is being handled.
    #[arg(value_enum)]
    pub event: HookEvent,
}

/// Longest stdin we accept (a Bash command can be large, but not this large).
const MAX_INPUT_BYTES: u64 = 16 << 20;
/// How long post-tool-use asks the daemon to wait for the job to finalize.
const QUERY_WAIT_MS: u64 = 300;
/// Max length of one sanitized `ration enter` argument value.
const MAX_ARG_LEN: usize = 64;

/// Entry point called by `main`. Reads stdin, may print JSON to stdout.
/// Must never panic past this point or produce output on failure.
pub fn run(args: HookArgs) {
    if disabled() {
        return;
    }
    let mut raw = Vec::new();
    if std::io::stdin().take(MAX_INPUT_BYTES).read_to_end(&mut raw).is_err() {
        return;
    }
    let Ok(input) = serde_json::from_slice::<Value>(&raw) else {
        return;
    };
    let paths = Paths::from_env();
    match args.event {
        HookEvent::SessionStart => session_start(&input, &paths),
        HookEvent::PreToolUse => pre_tool_use(&input, &paths),
        HookEvent::PostToolUse | HookEvent::PostToolUseFailure => post_tool_use(args.event, &input, &paths),
        HookEvent::SessionEnd => session_end(&input, &paths),
    }
}

fn disabled() -> bool {
    std::env::var_os("RATION_DISABLE").is_some_and(|v| !v.is_empty() && v != "0")
}

/// Print one JSON document to stdout. Errors (closed pipe) are ignored.
fn emit(v: &Value) {
    let Ok(s) = serde_json::to_string(v) else { return };
    let mut out = std::io::stdout().lock();
    let _ = out.write_all(s.as_bytes());
    let _ = out.write_all(b"\n");
    let _ = out.flush();
}

/// Send one request with the short hook timeouts and ignore the answer.
fn send_best_effort(socket: &Path, req: &Request) {
    if !socket.exists() {
        return;
    }
    let _ = crate::client::request(socket, req);
}

fn str_field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key).and_then(Value::as_str).filter(|s| !s.is_empty())
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// session-start / session-end
// ---------------------------------------------------------------------------

fn session_start(input: &Value, paths: &Paths) {
    let Some(session_id) = str_field(input, "session_id") else { return };
    let req = Request::SessionStart(SessionStart {
        session_id: session_id.to_string(),
        cwd: str_field(input, "cwd").map(str::to_string),
        claude_pid: claude_pid(),
        started_at: now_ms(),
    });
    send_best_effort(&paths.socket, &req);
}

fn session_end(input: &Value, paths: &Paths) {
    let Some(session_id) = str_field(input, "session_id") else { return };
    send_best_effort(
        &paths.socket,
        &Request::SessionEnd {
            session_id: session_id.to_string(),
        },
    );
}

/// PID of the Claude Code process: our parent, or our grandparent when the
/// parent is a shell that Claude Code used to run the hook command.
fn claude_pid() -> Option<u32> {
    let ppid = rustix::process::getppid()?.as_raw_nonzero().get() as u32;
    if is_shell(&proc_comm(ppid).unwrap_or_default()) {
        if let Some(gp) = proc_ppid(ppid).filter(|&p| p > 1) {
            return Some(gp);
        }
    }
    Some(ppid)
}

/// `/proc/<pid>/comm`, trimmed.
pub(crate) fn proc_comm(pid: u32) -> Option<String> {
    std::fs::read_to_string(format!("/proc/{pid}/comm"))
        .ok()
        .map(|s| s.trim_end().to_string())
}

/// Parent PID of `pid` from `/proc/<pid>/stat`.
fn proc_ppid(pid: u32) -> Option<u32> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // The comm field may contain spaces and parens; fields resume after the
    // last ')'.
    let rest = &stat[stat.rfind(')')? + 1..];
    rest.split_whitespace().nth(1)?.parse().ok()
}

/// Whether a `comm` value names a POSIX-ish shell.
pub(crate) fn is_shell(comm: &str) -> bool {
    matches!(comm, "bash" | "sh" | "zsh" | "dash")
}

// ---------------------------------------------------------------------------
// pre-tool-use
// ---------------------------------------------------------------------------

/// The pure part of the pre-tool-use hook.
#[derive(Debug, Clone, PartialEq)]
pub struct Rewrite {
    /// The full hook output JSON.
    pub output: Value,
    /// Metadata to register with the daemon (if there is a tool-use id).
    pub register: Option<RegisterJob>,
}

fn pre_tool_use(input: &Value, paths: &Paths) {
    // Without a socket there is no daemon to admit us: don't rewrite (A1
    // fail-open, and no allow-rule prompt on an un-set-up install).
    if !paths.socket.exists() {
        return;
    }
    let (config, _warning) = Config::load(&paths.config);
    let fast = FastLane::new(&config.fast_lane).unwrap_or_else(|_| FastLane::empty());
    let Some(rw) = rewrite_pre_tool_use(input, &fast) else { return };
    // Print first: the rewrite must not be lost if registration misbehaves.
    emit(&rw.output);
    if let Some(reg) = rw.register {
        send_best_effort(&paths.socket, &Request::RegisterJob(reg));
    }
}

/// Build the pre-tool-use output for a hook input, or `None` to leave the
/// call alone (not Bash, no command, already prefixed, malformed input).
pub fn rewrite_pre_tool_use(input: &Value, fast: &FastLane) -> Option<Rewrite> {
    if let Some(tool) = input.get("tool_name") {
        if tool.as_str() != Some("Bash") {
            return None;
        }
    }
    let tool_input = input.get("tool_input")?.as_object()?;
    let command = tool_input.get("command")?.as_str()?;
    if command.trim().is_empty() || is_reentry(command) {
        return None;
    }
    let run_in_background = tool_input
        .get("run_in_background")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let lane = classify(command, run_in_background, fast);

    let session = str_field(input, "session_id");
    let agent = str_field(input, "agent_id");
    let agent_type = str_field(input, "agent_type");
    let tool_use_id = str_field(input, "tool_use_id");

    let prefix = enter_prefix(session, agent, agent_type, tool_use_id, lane);
    let mut new_cmd = String::with_capacity(prefix.len() + command.len());
    new_cmd.push_str(&prefix);
    new_cmd.push_str(command);

    let mut updated: Map<String, Value> = tool_input.clone();
    updated.insert("command".to_string(), Value::String(new_cmd));

    let output = json!({
        "hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "updatedInput": Value::Object(updated),
        }
    });
    let register = tool_use_id.map(|t| RegisterJob {
        session: session.map(str::to_string),
        agent: agent.map(str::to_string),
        agent_type: agent_type.map(str::to_string),
        tool_use_id: t.to_string(),
        lane,
        cwd: str_field(input, "cwd").map(str::to_string),
        command: command.to_string(),
        run_in_background,
    });
    Some(Rewrite { output, register })
}

/// Whether the command already starts with `ration enter` (re-entry).
pub fn is_reentry(command: &str) -> bool {
    let t = command.trim_start();
    let t = t
        .strip_prefix("/usr/bin/ration")
        .or_else(|| t.strip_prefix("ration"));
    let Some(rest) = t else { return false };
    let Some(rest) = rest.strip_prefix(|c: char| c == ' ' || c == '\t') else {
        return false;
    };
    let rest = rest.trim_start_matches([' ', '\t']);
    rest == "enter" || rest.starts_with("enter ") || rest.starts_with("enter\t") || rest.starts_with("enter;")
}

/// `ration enter --session S ... --lane L; ` (with the trailing space).
pub fn enter_prefix(
    session: Option<&str>,
    agent: Option<&str>,
    agent_type: Option<&str>,
    tool_use_id: Option<&str>,
    lane: Lane,
) -> String {
    let mut s = String::from("ration enter");
    for (flag, val) in [
        ("--session", session),
        ("--agent", agent),
        ("--agent-type", agent_type),
        ("--tool-use", tool_use_id),
    ] {
        if let Some(v) = val.map(sanitize_arg).filter(|v| !v.is_empty()) {
            s.push(' ');
            s.push_str(flag);
            s.push(' ');
            s.push_str(&v);
        }
    }
    s.push_str(" --lane ");
    s.push_str(lane.as_str());
    s.push_str("; ");
    s
}

/// Make a value safe to put on a shell command line unquoted:
/// `[A-Za-z0-9._:-]` only (anything else → `_`), at most 64 characters.
/// A leading `-` is replaced too, so a value can never look like a flag.
pub fn sanitize_arg(v: &str) -> String {
    let mut out: String = v
        .chars()
        .take(MAX_ARG_LEN)
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.starts_with('-') {
        out.replace_range(..1, "_");
    }
    out
}

// ---------------------------------------------------------------------------
// post-tool-use
// ---------------------------------------------------------------------------

fn post_tool_use(event: HookEvent, input: &Value, paths: &Paths) {
    if let Some(tool) = input.get("tool_name") {
        if tool.as_str() != Some("Bash") {
            return;
        }
    }
    let Some(tool_use_id) = str_field(input, "tool_use_id") else { return };
    if !paths.socket.exists() {
        return;
    }
    let Some(job) = query_job(&paths.socket, tool_use_id) else { return };
    let limits = slice_limits(&paths.slice);
    if let Some(msg) = limit_message(&job, &limits) {
        emit(&post_output(event, &msg));
    }
}

/// The post-tool-use / post-tool-use-failure output carrying `msg`.
pub fn post_output(event: HookEvent, msg: &str) -> Value {
    json!({
        "hookSpecificOutput": {
            "hookEventName": event.event_name(),
            "additionalContext": msg,
        }
    })
}

fn query_job(socket: &Path, tool_use_id: &str) -> Option<JobInfo> {
    let io = READ_TIMEOUT + Duration::from_millis(QUERY_WAIT_MS);
    let mut c = Client::connect_with(socket, CONNECT_TIMEOUT, Some(io)).ok()?;
    let resp = c
        .request(&Request::QueryJob {
            tool_use_id: tool_use_id.to_string(),
            wait_ms: QUERY_WAIT_MS,
        })
        .ok()?;
    match resp {
        Response::Job { job } => job,
        _ => None,
    }
}

/// The slice's memory limits, for the explanation text.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SliceLimits {
    pub memory_high: Option<u64>,
    pub memory_max: Option<u64>,
}

fn slice_limits(slice: &str) -> SliceLimits {
    let read = || -> anyhow::Result<SliceLimits> {
        let base = ration_cgroup::user_service_cgroup()?;
        let st = ration_cgroup::read_stats(&ration_cgroup::slice_path(&base, slice)?)?;
        Ok(SliceLimits {
            memory_high: st.memory_high,
            memory_max: st.memory_max,
        })
    };
    read().unwrap_or_default()
}

/// Human-readable byte size: `20G`, `1.5G`, `512M`.
pub fn human_bytes(n: u64) -> String {
    const K: u64 = 1024;
    let (unit, div) = if n >= K * K * K {
        ("G", K * K * K)
    } else if n >= K * K {
        ("M", K * K)
    } else if n >= K {
        ("K", K)
    } else {
        return format!("{n}B");
    };
    if n % div == 0 {
        format!("{}{unit}", n / div)
    } else {
        let v = n as f64 / div as f64;
        let s = format!("{v:.1}");
        format!("{}{unit}", s.trim_end_matches(".0"))
    }
}

/// The explanation for Claude when a job hit a limit, or `None`.
///
/// CPU-quota throttling alone is not reported: every parallel build hits it
/// and it needs no action from Claude.
pub fn limit_message(job: &JobInfo, limits: &SliceLimits) -> Option<String> {
    let l = &job.limits;
    let max = limits
        .memory_max
        .map(|b| format!(" ({})", human_bytes(b)))
        .unwrap_or_default();
    let high = limits
        .memory_high
        .map(|b| format!(" ({})", human_bytes(b)))
        .unwrap_or_default();
    if job.state == JobState::Killed {
        return Some(
            "ration: this command was stopped by the user (or by session cleanup) from ration, \
             not by a failure in the command itself. Don't retry it unless the user asks."
                .to_string(),
        );
    }
    if l.oom_kill > 0 {
        return Some(format!(
            "ration: this command was OOM-killed: the shared agent memory limit{max} was reached. \
             Reduce parallelism (e.g. -j4) or ask the user to raise the limit."
        ));
    }
    if l.max > 0 || l.oom > 0 {
        return Some(format!(
            "ration: this command reached the shared agent memory limit{max}; allocations may have \
             failed or been stalled. Reduce parallelism (e.g. -j4) or ask the user to raise the limit."
        ));
    }
    if l.high > 0 {
        return Some(format!(
            "ration: the shared agent memory budget{high} was exceeded while this command ran, and \
             it used a large share of it, so it was slowed down by memory throttling. If it was slow \
             or timed out, reduce parallelism (e.g. -j4) rather than retrying as-is."
        ));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_FAST_LANE;

    fn fast() -> FastLane {
        FastLane::new(DEFAULT_FAST_LANE).unwrap()
    }

    fn input(command: &str) -> Value {
        json!({
            "session_id": "abc123",
            "transcript_path": "/home/u/.claude/projects/x/t.jsonl",
            "cwd": "/home/u/proj",
            "permission_mode": "default",
            "hook_event_name": "PreToolUse",
            "tool_name": "Bash",
            "tool_input": {
                "command": command,
                "description": "Run test suite",
                "timeout": 120000,
                "run_in_background": false,
                "some_future_field": {"nested": [1, 2.5, null, "x"]}
            },
            "tool_use_id": "toolu_01ABC123"
        })
    }

    fn updated_command(out: &Value) -> &str {
        out["hookSpecificOutput"]["updatedInput"]["command"].as_str().unwrap()
    }

    #[test]
    fn rewrite_prefixes_and_preserves_other_fields() {
        let inp = input("npm test");
        let rw = rewrite_pre_tool_use(&inp, &fast()).unwrap();
        let hso = &rw.output["hookSpecificOutput"];
        assert_eq!(hso["hookEventName"], "PreToolUse");
        assert!(hso.get("permissionDecision").is_none());
        assert_eq!(hso.as_object().unwrap().len(), 2, "only hookEventName + updatedInput");
        assert_eq!(rw.output.as_object().unwrap().len(), 1);
        assert_eq!(
            updated_command(&rw.output),
            "ration enter --session abc123 --tool-use toolu_01ABC123 --lane job; npm test"
        );
        // Every other field is preserved exactly.
        let mut expect = inp["tool_input"].clone();
        let mut got = hso["updatedInput"].clone();
        expect.as_object_mut().unwrap().remove("command");
        got.as_object_mut().unwrap().remove("command");
        assert_eq!(got, expect);
        let reg = rw.register.unwrap();
        assert_eq!(reg.tool_use_id, "toolu_01ABC123");
        assert_eq!(reg.command, "npm test");
        assert_eq!(reg.lane, Lane::Job);
        assert_eq!(reg.cwd.as_deref(), Some("/home/u/proj"));
    }

    #[test]
    fn original_bytes_survive_exactly() {
        let nasty = [
            "echo \"double\" 'single' `tick` $(sub) \\\\ \\n",
            "cat <<'EOF' > f.txt\nline with $VAR and \"quotes\"\n\ttabbed\nEOF\nwc -l f.txt",
            "printf '%s\\n' 'héllo wörld ✓ 日本語 🦀'",
            "a && b || c; d | e & wait\r\nnext",
            "  leading spaces and trailing  ",
            "echo \u{0}nul? \u{1b}[31mansi",
            "# comment only\nls",
        ];
        for cmd in nasty {
            let rw = rewrite_pre_tool_use(&input(cmd), &fast()).unwrap();
            // Round-trip through the actual serialized text, as Claude Code
            // would parse it.
            let text = serde_json::to_string(&rw.output).unwrap();
            let back: Value = serde_json::from_str(&text).unwrap();
            let got = updated_command(&back);
            let (prefix, rest) = got.split_once("; ").unwrap();
            assert!(prefix.starts_with("ration enter "));
            assert_eq!(rest.as_bytes(), cmd.as_bytes(), "{cmd:?}");
            assert_eq!(rw.register.as_ref().unwrap().command, cmd);
        }
    }

    #[test]
    fn lanes_and_agent_args() {
        let mut inp = input("git status");
        inp["agent_id"] = json!("agent-7f3");
        inp["agent_type"] = json!("Explore");
        let rw = rewrite_pre_tool_use(&inp, &fast()).unwrap();
        assert_eq!(
            updated_command(&rw.output),
            "ration enter --session abc123 --agent agent-7f3 --agent-type Explore --tool-use toolu_01ABC123 --lane fast; git status"
        );

        let mut inp = input("npm run dev");
        inp["tool_input"]["run_in_background"] = json!(true);
        let rw = rewrite_pre_tool_use(&inp, &fast()).unwrap();
        assert!(updated_command(&rw.output).contains("--lane service; npm run dev"));
        assert_eq!(rw.output["hookSpecificOutput"]["updatedInput"]["run_in_background"], json!(true));
        assert!(rw.register.unwrap().run_in_background);
    }

    #[test]
    fn missing_ids_are_omitted() {
        let inp = json!({"tool_name": "Bash", "tool_input": {"command": "make"}});
        let rw = rewrite_pre_tool_use(&inp, &fast()).unwrap();
        assert_eq!(updated_command(&rw.output), "ration enter --lane job; make");
        assert!(rw.register.is_none());
        assert_eq!(rw.output["hookSpecificOutput"]["updatedInput"].as_object().unwrap().len(), 1);

        let inp = json!({"session_id": "", "tool_use_id": "$$$", "tool_input": {"command": "make"}});
        let rw = rewrite_pre_tool_use(&inp, &fast()).unwrap();
        assert_eq!(updated_command(&rw.output), "ration enter --tool-use ___ --lane job; make");
    }

    #[test]
    fn hostile_ids_are_sanitized() {
        let mut inp = input("make");
        inp["session_id"] = json!("x; rm -rf ~ #");
        inp["agent_type"] = json!("--lane");
        inp["agent_id"] = json!("a".repeat(200));
        let rw = rewrite_pre_tool_use(&inp, &fast()).unwrap();
        let cmd = updated_command(&rw.output);
        let (prefix, rest) = cmd.split_once("; ").unwrap();
        assert_eq!(rest, "make");
        assert!(prefix.contains("--session x__rm_-rf____ "));
        assert!(prefix.contains("--agent-type _-lane "));
        assert!(prefix.contains(&format!("--agent {} ", "a".repeat(64))));
        for c in prefix.chars() {
            assert!(c.is_ascii_alphanumeric() || " ._:-".contains(c), "{c:?} in {prefix}");
        }
    }

    #[test]
    fn sanitize_rules() {
        assert_eq!(sanitize_arg("toolu_01ABC"), "toolu_01ABC");
        assert_eq!(sanitize_arg("a b/c'd\"e$f`g"), "a_b_c_d_e_f_g");
        assert_eq!(sanitize_arg("-x"), "_x");
        assert_eq!(sanitize_arg("ünï"), "_n_");
        assert_eq!(sanitize_arg(&"z".repeat(100)).len(), 64);
        assert_eq!(sanitize_arg("1f0c8a7e-4b1d-4a7c-9a51-0d0d0d0d0d0d"), "1f0c8a7e-4b1d-4a7c-9a51-0d0d0d0d0d0d");
    }

    #[test]
    fn no_rewrite_cases() {
        let f = fast();
        for cmd in [
            "ration enter --lane job; ls",
            "  ration enter; ls",
            "/usr/bin/ration enter --session s; make",
            "ration\tenter",
            "",
            "   \n",
        ] {
            assert!(rewrite_pre_tool_use(&input(cmd), &f).is_none(), "{cmd:?}");
        }
        // Not re-entry: different subcommand or a word that merely starts so.
        for cmd in ["ration status", "rationale enter", "echo ration enter", "ration entering"] {
            assert!(rewrite_pre_tool_use(&input(cmd), &f).is_some(), "{cmd:?}");
        }
        let mut other_tool = input("ls");
        other_tool["tool_name"] = json!("Write");
        assert!(rewrite_pre_tool_use(&other_tool, &f).is_none());
        assert!(rewrite_pre_tool_use(&json!({"tool_name": "Bash"}), &f).is_none());
        assert!(rewrite_pre_tool_use(&json!({"tool_input": "ls"}), &f).is_none());
        assert!(rewrite_pre_tool_use(&json!({"tool_input": {"command": 5}}), &f).is_none());
        assert!(rewrite_pre_tool_use(&json!([1, 2]), &f).is_none());
    }

    fn job_with(f: impl FnOnce(&mut JobInfo)) -> JobInfo {
        let mut j = JobInfo::new(1, Lane::Job, JobState::Finished);
        f(&mut j);
        j
    }

    #[test]
    fn limit_messages() {
        let lim = SliceLimits {
            memory_high: Some(16 << 30),
            memory_max: Some(20 << 30),
        };
        assert_eq!(limit_message(&job_with(|_| {}), &lim), None);
        assert_eq!(limit_message(&job_with(|j| j.limits.nr_throttled = 50), &lim), None);
        let m = limit_message(&job_with(|j| j.limits.oom_kill = 1), &lim).unwrap();
        assert_eq!(
            m,
            "ration: this command was OOM-killed: the shared agent memory limit (20G) was reached. \
             Reduce parallelism (e.g. -j4) or ask the user to raise the limit."
        );
        let m = limit_message(&job_with(|j| j.limits.max = 3), &lim).unwrap();
        assert!(m.contains("memory limit (20G)"), "{m}");
        let m = limit_message(&job_with(|j| j.limits.high = 3), &SliceLimits::default()).unwrap();
        assert!(m.contains("was exceeded while this command ran"), "{m}");
        let m = limit_message(&job_with(|j| j.state = JobState::Killed), &lim).unwrap();
        assert!(m.contains("stopped by the user"));
        assert!(!m.contains('\n'));
    }

    #[test]
    fn post_output_shape() {
        let v = post_output(HookEvent::PostToolUse, "hi");
        assert_eq!(
            serde_json::to_string(&v).unwrap(),
            r#"{"hookSpecificOutput":{"additionalContext":"hi","hookEventName":"PostToolUse"}}"#
        );
        let v = post_output(HookEvent::PostToolUseFailure, "hi");
        assert_eq!(v["hookSpecificOutput"]["hookEventName"], "PostToolUseFailure");
    }

    #[test]
    fn bytes_formatting() {
        assert_eq!(human_bytes(20 << 30), "20G");
        assert_eq!(human_bytes(3 << 29), "1.5G");
        assert_eq!(human_bytes(512 << 20), "512M");
        assert_eq!(human_bytes(1000), "1000B");
    }

    #[test]
    fn shells_and_reentry() {
        assert!(is_shell("bash") && is_shell("sh") && is_shell("zsh") && is_shell("dash"));
        assert!(!is_shell("node") && !is_shell("claude") && !is_shell("bash5"));
        assert!(is_reentry("ration enter"));
        assert!(is_reentry("ration  enter --lane fast; x"));
        assert!(!is_reentry("ration"));
    }

    #[test]
    fn proc_parsing_of_self() {
        let me = std::process::id();
        assert!(proc_comm(me).is_some());
        let pp = proc_ppid(me).unwrap();
        assert_eq!(pp, rustix::process::getppid().unwrap().as_raw_nonzero().get() as u32);
    }
}
