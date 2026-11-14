//! `ration setup` (DESIGN.md §3, §5, §7, §A1, §A2, §A3, §A6).
//!
//! Interactive; shows every change before making it:
//! 1. write `<systemd_user_dir>/<slice>.d/limits.conf` (MemoryHigh ≈ 50% RAM,
//!    MemoryMax ≈ 62%, MemorySwapMax=2G (`--swap-max`), MemoryZSwapMax=0, TasksMax=4096, CPUQuota from `cpus`,
//!    CPUWeight=20), then `systemctl --user daemon-reload`;
//! 2. `systemctl --user enable --now ration.socket`;
//! 3. add `Bash(ration enter:*)` to `permissions.allow` in the Claude settings
//!    file and offer `env.BASH_DEFAULT_TIMEOUT_MS = "600000"`;
//! 4. register the packaged plugin directory as a marketplace and install
//!    the plugin (or print the `/plugin` commands);
//! 5. print (never write) the optional root `Delegate=` drop-in;
//! 6. detect agent-gate and show a migration plan; apply only with
//!    `--migrate-agent-gate` plus an interactive confirmation per item
//!    (`--yes` does not answer these), backing files up. Never touches
//!    `build-oom-guard`.
//!
//! Every file edit backs the old file up first (`<file>.ration-bak-<secs>`)
//! and writes via a temp file + rename. JSON edits keep unrelated keys and
//! their order.
//!
//! Safety for development (§A5, §A7): when `RATION_CLAUDE_SETTINGS` is set,
//! setup never runs `claude plugin …` (it would touch the live Claude Code
//! config); `--no-exec` skips every external command (`systemctl`, `claude`),
//! and so does any `RATION_*` path override. With overrides but no
//! `RATION_SYSTEMD_USER_DIR`, the steps that would touch the live
//! `~/.config/systemd/user` (limits drop-in, retiring `agents.slice`) are
//! skipped.

use std::fmt;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};
use clap::Args;
use serde::de::{self, Deserializer, MapAccess, SeqAccess, Visitor};
use serde::ser::{SerializeMap, SerializeSeq, Serializer};
use serde::{Deserialize, Serialize};

use crate::config::{Config, Paths};

/// `ration setup [--yes] [--dry-run] [--migrate-agent-gate] [--no-exec]`.
#[derive(Debug, Clone, Default, Args)]
pub struct SetupArgs {
    /// Apply the agent-gate migration (still confirms each item interactively).
    #[arg(long)]
    pub migrate_agent_gate: bool,
    /// Show the plan without changing anything.
    #[arg(long)]
    pub dry_run: bool,
    /// Answer yes to every question except the agent-gate migration items.
    #[arg(long, short = 'y')]
    pub yes: bool,
    /// Only write files; don't run `systemctl` or `claude` (print the
    /// commands instead).
    #[arg(long)]
    pub no_exec: bool,
    /// Swap the agent slice may use (`MemorySwapMax`), e.g. `2G`, `512M`, or
    /// `0` for none. With some swap, a job that pushes the slice past
    /// `MemoryMax` is slowed down (pages go to swap) instead of OOM-killed.
    #[arg(long, default_value = DEFAULT_SWAP_MAX, value_parser = parse_swap_max)]
    pub swap_max: String,
}

/// Default `MemorySwapMax` for the agent slice.
pub const DEFAULT_SWAP_MAX: &str = "2G";

/// Accept systemd size syntax for `--swap-max`: digits with an optional
/// K/M/G/T suffix.
fn parse_swap_max(s: &str) -> Result<String, String> {
    let digits = s.trim_end_matches(['K', 'M', 'G', 'T']);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && s.len() - digits.len() <= 1 {
        Ok(s.to_string())
    } else {
        Err(format!("{s:?} is not a size like 2G, 512M or 0"))
    }
}

/// The allow rule the command rewrite needs (§A1).
pub const ALLOW_RULE: &str = "Bash(ration enter:*)";
/// Proposed `BASH_DEFAULT_TIMEOUT_MS` (10 minutes): queue time counts
/// against Claude Code's Bash timeout.
pub const BASH_TIMEOUT_MS: u64 = 600_000;
/// Where the package installs the plugin marketplace.
pub const DEFAULT_PLUGIN_DIR: &str = "/usr/share/ration/claude-plugin";
/// Plugin id: `<plugin>@<marketplace>`.
pub const PLUGIN_ID: &str = "ration@ration";
/// The optional root drop-in that delegates `cpuset` to user managers (§A2).
pub const DELEGATE_DROPIN_PATH: &str = "/etc/systemd/system/user@.service.d/delegate.conf";
pub const DELEGATE_DROPIN: &str = "[Service]\nDelegate=cpu cpuset io memory pids\n";

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

/// Everything setup needs to know about the environment. Built from the
/// real environment by [`Ctx::from_env`]; tests build it by hand.
#[derive(Debug, Clone)]
pub struct Ctx {
    pub paths: Paths,
    pub config: Config,
    pub home: PathBuf,
    /// Directory holding Claude Code's `settings.json` (and `CLAUDE.md`, `hooks/`).
    pub claude_dir: PathBuf,
    /// Packaged plugin marketplace (`RATION_PLUGIN_DIR` overrides).
    pub plugin_dir: PathBuf,
    /// `RATION_CLAUDE_SETTINGS` is set: never run `claude plugin …`.
    pub settings_overridden: bool,
    /// `RATION_*` overrides are set but `systemd_user_dir` is still the live
    /// one: don't write or rename anything there.
    pub systemd_dir_live: bool,
    /// Run external commands (`systemctl`, `claude`). False with `--no-exec`
    /// or any `RATION_*` override.
    pub run_commands: bool,
    /// `MemorySwapMax` for the slice drop-in (`--swap-max`).
    pub swap_max: String,
    /// `MemTotal` in bytes.
    pub mem_total: Option<u64>,
    /// The user manager's `cgroup.controllers`, if readable.
    pub user_controllers: Option<String>,
    /// Seconds since the epoch, used in backup names.
    pub now_secs: u64,
}

impl Ctx {
    pub fn from_env(args: &SetupArgs) -> Ctx {
        let paths = Paths::from_env();
        let (config, warning) = Config::load(&paths.config);
        if let Some(w) = warning {
            eprintln!("{w}");
        }
        let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("/"));
        let claude_dir = paths
            .claude_settings
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| home.join(".claude"));
        let plugin_dir = std::env::var_os("RATION_PLUGIN_DIR")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(DEFAULT_PLUGIN_DIR));
        let settings_overridden = std::env::var_os("RATION_CLAUDE_SETTINGS").is_some_and(|v| !v.is_empty());
        let systemd_dir_live = paths.overridden && !paths.systemd_user_dir_overridden;
        let run_commands = !args.no_exec && !paths.overridden;
        let mem_total = std::fs::read_to_string("/proc/meminfo").ok().and_then(|s| parse_meminfo_total(&s));
        let user_controllers = ration_cgroup::user_service_cgroup()
            .ok()
            .and_then(|d| std::fs::read_to_string(d.join("cgroup.controllers")).ok());
        Ctx {
            paths,
            config,
            home,
            claude_dir,
            plugin_dir,
            settings_overridden,
            systemd_dir_live,
            run_commands,
            swap_max: if args.swap_max.is_empty() { DEFAULT_SWAP_MAX.to_string() } else { args.swap_max.clone() },
            mem_total,
            user_controllers,
            now_secs: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0),
        }
    }
}

/// Entry point called by `main`.
pub fn run(args: SetupArgs) -> Result<()> {
    if rustix::process::getuid().is_root() {
        bail!("run `ration setup` as your normal user, not root (it configures your user session)");
    }
    let ctx = Ctx::from_env(&args);
    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    let mut out = std::io::stdout();
    let mut ui = Ui {
        input: &mut input,
        out: &mut out,
        yes: args.yes,
        dry_run: args.dry_run,
    };
    run_with(&ctx, &args, &mut ui)
}

// ---------------------------------------------------------------------------
// UI
// ---------------------------------------------------------------------------

/// Prompting and output, injectable for tests.
pub struct Ui<'a> {
    pub input: &'a mut dyn BufRead,
    pub out: &'a mut dyn Write,
    pub yes: bool,
    pub dry_run: bool,
}

impl Ui<'_> {
    fn say(&mut self, s: impl fmt::Display) {
        let _ = writeln!(self.out, "{s}");
    }

    fn heading(&mut self, s: &str) {
        let _ = writeln!(self.out, "\n== {s}");
    }

    fn block(&mut self, text: &str) {
        for l in text.lines() {
            let _ = writeln!(self.out, "    {l}");
        }
    }

    fn ask(&mut self, q: &str) -> bool {
        let _ = write!(self.out, "{q} [y/N] ");
        let _ = self.out.flush();
        let mut line = String::new();
        if self.input.read_line(&mut line).unwrap_or(0) == 0 {
            let _ = writeln!(self.out);
            return false;
        }
        matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes")
    }

    /// Ask before a change. `--dry-run` → no; `--yes` → yes.
    fn confirm(&mut self, q: &str) -> bool {
        if self.dry_run {
            self.say(format!("{q} → skipped (dry run)"));
            return false;
        }
        if self.yes {
            self.say(format!("{q} → yes (--yes)"));
            return true;
        }
        self.ask(q)
    }

    /// Ask, ignoring `--yes` (agent-gate migration items).
    fn confirm_each(&mut self, q: &str) -> bool {
        if self.dry_run {
            self.say(format!("{q} → skipped (dry run)"));
            return false;
        }
        self.ask(q)
    }
}

/// The whole setup flow.
pub fn run_with(ctx: &Ctx, args: &SetupArgs, ui: &mut Ui) -> Result<()> {
    ui.say("ration setup: every change is shown before it is made.");
    if ui.dry_run {
        ui.say("Dry run: nothing will be changed.");
    }
    let mut reload_needed = false;

    step_limits(ctx, ui, &mut reload_needed)?;
    step_socket(ctx, ui, &mut reload_needed);
    step_settings(ctx, ui)?;
    step_plugin(ctx, ui);
    step_delegation(ctx, ui);
    step_agent_gate(ctx, args, ui, &mut reload_needed)?;

    ui.heading("Done");
    if ui.dry_run {
        ui.say("Dry run finished; nothing was changed. Re-run without --dry-run to apply.");
    } else {
        ui.say("Restart running Claude Code sessions so they load the plugin and settings.");
        ui.say("Check it with `ration status`; watch jobs with `ration`.");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Step 1: slice limits
// ---------------------------------------------------------------------------

/// `MemTotal` from `/proc/meminfo`, in bytes.
pub fn parse_meminfo_total(s: &str) -> Option<u64> {
    let l = s.lines().find(|l| l.starts_with("MemTotal:"))?;
    let kb: u64 = l.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb * 1024)
}

/// Proposed `(MemoryHigh, MemoryMax)` in bytes: 50% and 62.5% of installed
/// RAM. `MemTotal` is a little below the installed size, so it is rounded up
/// to whole GiB (to a multiple of 4 GiB from 8 GiB up): 32 GiB → 16G / 20G.
pub fn propose_memory(mem_total: u64) -> (u64, u64) {
    let mut gib = mem_total.div_ceil(GIB).max(1);
    if gib >= 8 {
        gib = gib.div_ceil(4) * 4;
    }
    let total_mib = gib * 1024;
    (total_mib / 2 * MIB, total_mib * 5 / 8 * MIB)
}

/// `16G` / `1536M` (systemd size syntax).
pub fn fmt_size(bytes: u64) -> String {
    if bytes % GIB == 0 {
        format!("{}G", bytes / GIB)
    } else {
        format!("{}M", bytes / MIB)
    }
}

/// Contents of the limits drop-in.
pub fn render_dropin(high: u64, max: u64, swap_max: &str, cpus: &str, n_cpus: usize, config: &Path) -> String {
    format!(
        "# Written by `ration setup`. Re-run it (or edit this file and run\n\
         # `systemctl --user daemon-reload`) to change the shared agent budget.\n\
         [Slice]\n\
         MemoryHigh={}\n\
         MemoryMax={}\n\
         MemorySwapMax={}\n\
         # Keep zswap out of the slice: zswap writeback reads pages back into\n\
         # the swap cache with charges forced past MemoryMax (seen: 2.5G held\n\
         # under a 1G MemoryMax), so swapped pages go straight to disk instead.\n\
         MemoryZSwapMax=0\n\
         # {} CPUs, matching cpus = \"{}\" ({})\n\
         CPUQuota={}%\n\
         CPUWeight=20\n\
         TasksMax=4096\n",
        fmt_size(high),
        fmt_size(max),
        swap_max,
        n_cpus,
        cpus,
        config.display(),
        n_cpus.max(1) * 100
    )
}

fn step_limits(ctx: &Ctx, ui: &mut Ui, reload: &mut bool) -> Result<()> {
    ui.heading(&format!("1. Limits for {}", ctx.paths.slice));
    let Some(mem) = ctx.mem_total else {
        ui.say("Could not read MemTotal from /proc/meminfo; skipping the limits drop-in.");
        return Ok(());
    };
    let (high, max) = propose_memory(mem);
    let cpus = ctx.config.cpu_list();
    let text = render_dropin(high, max, &ctx.swap_max, &ctx.config.cpus, cpus.len(), &ctx.paths.config);
    let path = ctx.paths.limits_dropin();
    if ctx.systemd_dir_live {
        ui.say(format!(
            "RATION_* overrides are set but RATION_SYSTEMD_USER_DIR is not: not touching the live {}. \
             Set RATION_SYSTEMD_USER_DIR to test this step.",
            path.display()
        ));
        return Ok(());
    }
    ui.say(format!(
        "RAM {:.1} GiB → MemoryHigh {} (≈50%), MemoryMax {} (≈62%); CPUs \"{}\" → CPUQuota {}%.",
        mem as f64 / GIB as f64,
        fmt_size(high),
        fmt_size(max),
        ctx.config.cpus,
        cpus.len().max(1) * 100
    ));
    let old = std::fs::read_to_string(&path).ok();
    if old.as_deref() == Some(text.as_str()) {
        ui.say(format!("{} is already up to date.", path.display()));
        return Ok(());
    }
    if let Some(old) = &old {
        ui.say(format!("{} currently contains:", path.display()));
        ui.block(old);
        ui.say("It would be replaced (after a backup) with:");
    } else {
        ui.say(format!("Would write {}:", path.display()));
    }
    ui.block(&text);
    if ui.confirm("Write the limits drop-in?") {
        let bak = write_with_backup(&path, &text, ctx.now_secs)?;
        report_write(ui, &path, bak.as_deref());
        *reload = true;
        maybe_daemon_reload(ctx, ui, reload);
    }
    Ok(())
}

fn report_write(ui: &mut Ui, path: &Path, bak: Option<&Path>) {
    match bak {
        Some(b) => ui.say(format!("Wrote {} (backup: {}).", path.display(), b.display())),
        None => ui.say(format!("Wrote {}.", path.display())),
    }
}

fn maybe_daemon_reload(ctx: &Ctx, ui: &mut Ui, reload: &mut bool) {
    if !*reload {
        return;
    }
    if run_or_print(ctx, ui, "systemctl", &["--user", "daemon-reload"]) {
        *reload = false;
    }
}

// ---------------------------------------------------------------------------
// Step 2: socket
// ---------------------------------------------------------------------------

fn unit_installed(ctx: &Ctx, unit: &str) -> bool {
    [
        PathBuf::from("/usr/lib/systemd/user"),
        PathBuf::from("/etc/systemd/user"),
        ctx.paths.systemd_user_dir.clone(),
    ]
    .iter()
    .any(|d| d.join(unit).is_file())
}

fn step_socket(ctx: &Ctx, ui: &mut Ui, reload: &mut bool) {
    ui.heading("2. Daemon socket");
    if !unit_installed(ctx, "ration.socket") {
        ui.say(
            "ration.socket is not installed (expected in /usr/lib/systemd/user). Install the \
             package, or copy dist/systemd/ration.{slice,socket,service} to ~/.config/systemd/user/, \
             then re-run setup.",
        );
        return;
    }
    if ctx.run_commands {
        let enabled = Command::new("systemctl")
            .args(["--user", "is-enabled", "--quiet", "ration.socket"])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);
        if enabled {
            ui.say("ration.socket is already enabled.");
            return;
        }
    }
    ui.say("Would run: systemctl --user enable --now ration.socket");
    if ui.confirm("Enable and start ration.socket?") {
        maybe_daemon_reload(ctx, ui, reload);
        run_or_print(ctx, ui, "systemctl", &["--user", "enable", "--now", "ration.socket"]);
    }
}

/// Run an external command (output goes to the terminal), or print it when
/// commands are disabled. Returns true if it ran and succeeded.
fn run_or_print(ctx: &Ctx, ui: &mut Ui, program: &str, args: &[&str]) -> bool {
    let shown = format!("{program} {}", args.join(" "));
    if !ctx.run_commands {
        ui.say(format!("(--no-exec or RATION_* overrides) run this yourself: {shown}"));
        return false;
    }
    ui.say(format!("$ {shown}"));
    match Command::new(program).args(args).status() {
        Ok(s) if s.success() => true,
        Ok(s) => {
            ui.say(format!("`{shown}` failed ({s})."));
            false
        }
        Err(e) => {
            ui.say(format!("could not run `{shown}`: {e}"));
            false
        }
    }
}

// ---------------------------------------------------------------------------
// Step 3: Claude Code settings
// ---------------------------------------------------------------------------

fn load_settings(path: &Path) -> Result<(OVal, bool)> {
    match std::fs::read_to_string(path) {
        Ok(text) if text.trim().is_empty() => Ok((OVal::Obj(Vec::new()), true)),
        Ok(text) => {
            let v: OVal = serde_json::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
            if !matches!(v, OVal::Obj(_)) {
                bail!("{} is not a JSON object", path.display());
            }
            Ok((v, true))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok((OVal::Obj(Vec::new()), false)),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

fn save_settings(ui: &mut Ui, path: &Path, v: &OVal, now: u64) -> Result<()> {
    let mut text = serde_json::to_string_pretty(v)?;
    text.push('\n');
    let bak = write_with_backup(path, &text, now)?;
    report_write(ui, path, bak.as_deref());
    Ok(())
}

fn step_settings(ctx: &Ctx, ui: &mut Ui) -> Result<()> {
    let path = &ctx.paths.claude_settings;
    ui.heading(&format!("3. Claude Code settings ({})", path.display()));
    let (mut settings, _exists) = match load_settings(path) {
        Ok(v) => v,
        Err(e) => {
            ui.say(format!("Skipping: {e:#}. Fix the file and re-run setup."));
            return Ok(());
        }
    };
    let mut changed = false;

    // Allow rule.
    if has_allow_rule(&settings) {
        ui.say(format!("permissions.allow already contains \"{ALLOW_RULE}\"."));
    } else {
        ui.say(format!(
            "Would add \"{ALLOW_RULE}\" to permissions.allow. Every Bash command is rewritten to \
             `ration enter …; <command>`; this rule lets the `ration enter` part run without a \
             prompt. Your own rules still decide the rest of the command."
        ));
        if ui.confirm("Add the allow rule?") {
            add_allow_rule(&mut settings)?;
            changed = true;
        }
    }

    // Bash timeout.
    match bash_timeout_change(&settings, BASH_TIMEOUT_MS) {
        None => ui.say(format!("env.BASH_DEFAULT_TIMEOUT_MS is already ≥ {BASH_TIMEOUT_MS}.")),
        Some(old) => {
            ui.say(format!(
                "Time spent queued counts against Claude Code's Bash timeout (default 2 min). Would set \
                 env.BASH_DEFAULT_TIMEOUT_MS from {} to \"{BASH_TIMEOUT_MS}\" (10 min).",
                old.as_deref().map(|o| format!("\"{o}\"")).unwrap_or_else(|| "unset".into())
            ));
            if let Some(max) = env_value(&settings, "BASH_MAX_TIMEOUT_MS").and_then(|v| v.parse::<u64>().ok()) {
                if max < BASH_TIMEOUT_MS {
                    ui.say(format!("Note: env.BASH_MAX_TIMEOUT_MS is {max}, which caps the default."));
                }
            }
            if ui.confirm("Raise BASH_DEFAULT_TIMEOUT_MS?") {
                set_env(&mut settings, "BASH_DEFAULT_TIMEOUT_MS", &BASH_TIMEOUT_MS.to_string())?;
                changed = true;
            }
        }
    }

    if changed {
        save_settings(ui, path, &settings, ctx.now_secs)?;
    }
    Ok(())
}

fn has_allow_rule(settings: &OVal) -> bool {
    settings
        .get("permissions")
        .and_then(|p| p.get("allow"))
        .and_then(OVal::as_arr)
        .is_some_and(|a| a.iter().any(|r| r.as_str() == Some(ALLOW_RULE)))
}

/// Add [`ALLOW_RULE`] to `permissions.allow`. Returns whether it changed.
pub fn add_allow_rule(settings: &mut OVal) -> Result<bool> {
    if has_allow_rule(settings) {
        return Ok(false);
    }
    let perms = settings.obj_entry("permissions")?;
    let allow = perms.arr_entry("allow")?;
    allow.push(OVal::Str(ALLOW_RULE.to_string()));
    Ok(true)
}

fn env_value<'a>(settings: &'a OVal, key: &str) -> Option<&'a str> {
    settings.get("env")?.get(key)?.as_str()
}

/// `None` if `env.BASH_DEFAULT_TIMEOUT_MS` is already ≥ `ms`; otherwise
/// `Some(current value)`.
pub fn bash_timeout_change(settings: &OVal, ms: u64) -> Option<Option<String>> {
    match settings.get("env").and_then(|e| e.get("BASH_DEFAULT_TIMEOUT_MS")) {
        None => Some(None),
        Some(v) => {
            let cur = match v {
                OVal::Str(s) => s.trim().parse::<u64>().ok(),
                OVal::Num(n) => n.as_u64(),
                _ => None,
            };
            match cur {
                Some(c) if c >= ms => None,
                _ => Some(Some(match v {
                    OVal::Str(s) => s.clone(),
                    other => serde_json::to_string(other).unwrap_or_default(),
                })),
            }
        }
    }
}

/// Set `env.<key> = "<value>"`.
pub fn set_env(settings: &mut OVal, key: &str, value: &str) -> Result<()> {
    settings.obj_entry("env")?.set(key, OVal::Str(value.to_string()))
}

// ---------------------------------------------------------------------------
// Step 4: plugin
// ---------------------------------------------------------------------------

fn plugin_enabled(settings_path: &Path) -> bool {
    load_settings(settings_path)
        .ok()
        .and_then(|(s, _)| s.get("enabledPlugins").and_then(|e| e.get(PLUGIN_ID)).cloned())
        .is_some_and(|v| v == OVal::Bool(true))
}

fn on_path(program: &str) -> bool {
    std::env::var_os("PATH")
        .map(|p| std::env::split_paths(&p).any(|d| d.join(program).is_file()))
        .unwrap_or(false)
}

fn step_plugin(ctx: &Ctx, ui: &mut Ui) {
    ui.heading("4. Claude Code plugin (hooks)");
    let dir = ctx.plugin_dir.display().to_string();
    if !ctx.plugin_dir.join(".claude-plugin/marketplace.json").is_file() {
        ui.say(format!(
            "No plugin marketplace at {dir}. Install the ration package, or point RATION_PLUGIN_DIR \
             at a checkout of the ration repository, and re-run setup."
        ));
        return;
    }
    if plugin_enabled(&ctx.paths.claude_settings) {
        ui.say(format!("{PLUGIN_ID} is already enabled."));
        return;
    }
    let manual = format!(
        "From a shell:\n  claude plugin marketplace add {dir}\n  claude plugin install {PLUGIN_ID}\n\
         or inside Claude Code:\n  /plugin marketplace add {dir}\n  /plugin install {PLUGIN_ID}"
    );
    let reason = if ctx.settings_overridden {
        Some("RATION_CLAUDE_SETTINGS is set, so setup will not touch the live Claude Code plugin config")
    } else if !ctx.run_commands {
        Some("--no-exec")
    } else if !on_path("claude") {
        Some("`claude` is not on PATH")
    } else {
        None
    };
    if let Some(reason) = reason {
        ui.say(format!("Not installing the plugin automatically ({reason}). To install it:"));
        ui.block(&manual);
        return;
    }
    ui.say(format!(
        "Would run:\n    claude plugin marketplace add {dir}\n    claude plugin install {PLUGIN_ID}"
    ));
    if !ui.confirm("Install the ration plugin into Claude Code (user scope)?") {
        ui.say("Skipped. To install it later:");
        ui.block(&manual);
        return;
    }
    let ok = run_or_print(ctx, ui, "claude", &["plugin", "marketplace", "add", &dir])
        && run_or_print(ctx, ui, "claude", &["plugin", "install", PLUGIN_ID]);
    if !ok {
        ui.say("Installing the plugin failed. Install it by hand:");
        ui.block(&manual);
    }
}

// ---------------------------------------------------------------------------
// Step 5: cpuset delegation (print only)
// ---------------------------------------------------------------------------

fn step_delegation(ctx: &Ctx, ui: &mut Ui) {
    ui.heading("5. CPU set delegation (optional, needs root; setup never writes it)");
    let has_cpuset = ctx
        .user_controllers
        .as_deref()
        .is_some_and(|c| c.split_whitespace().any(|w| w == "cpuset"));
    if has_cpuset {
        ui.say("cpuset is already delegated to your user manager.");
        return;
    }
    ui.say(
        "ration limits CPUs with sched_setaffinity plus CPUQuota, which works without root. If you \
         also want the kernel to enforce the CPU set, create this file as root:",
    );
    ui.say(format!("    {DELEGATE_DROPIN_PATH}"));
    ui.block(DELEGATE_DROPIN);
    ui.say("then run `sudo systemctl daemon-reload` and log out and back in.");
}

// ---------------------------------------------------------------------------
// Step 6: agent-gate
// ---------------------------------------------------------------------------

/// The pieces of agent-gate that were found.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AgentGate {
    /// Number of `guard_heavy_queue` hook entries in `hooks.PreToolUse`.
    pub guard_hooks: usize,
    /// `agents.slice` unit file / drop-in dir in the user unit dir.
    pub slice_files: Vec<PathBuf>,
    /// `CLAUDE.md` with a "Heavy jobs" section.
    pub claude_md: Option<PathBuf>,
    /// Files mentioned but left alone.
    pub binary: Option<PathBuf>,
    pub guard_script: Option<PathBuf>,
}

impl AgentGate {
    fn any(&self) -> bool {
        self.guard_hooks > 0
            || !self.slice_files.is_empty()
            || self.claude_md.is_some()
            || self.binary.is_some()
            || self.guard_script.is_some()
    }
}

pub fn detect_agent_gate(ctx: &Ctx) -> AgentGate {
    let mut g = AgentGate::default();
    if let Ok((s, _)) = load_settings(&ctx.paths.claude_settings) {
        g.guard_hooks = count_guard_hooks(&s);
    }
    // With RATION_* overrides the live unit dir is off limits (§A7).
    for name in ["agents.slice", "agents.slice.d"] {
        let p = ctx.paths.systemd_user_dir.join(name);
        if !ctx.systemd_dir_live && p.exists() {
            g.slice_files.push(p);
        }
    }
    let md = ctx.claude_dir.join("CLAUDE.md");
    if std::fs::read_to_string(&md).is_ok_and(|t| find_heavy_jobs_section(&t).is_some()) {
        g.claude_md = Some(md);
    }
    let bin = ctx.home.join(".local/bin/agent-gate");
    if bin.exists() {
        g.binary = Some(bin);
    }
    let script = ctx.claude_dir.join("hooks/guard_heavy_queue.py");
    if script.exists() {
        g.guard_script = Some(script);
    }
    g
}

fn is_guard_hook(h: &OVal) -> bool {
    h.get("command")
        .and_then(OVal::as_str)
        .is_some_and(|c| c.contains("guard_heavy_queue"))
}

/// Number of guard hook commands under `hooks.PreToolUse`.
pub fn count_guard_hooks(settings: &OVal) -> usize {
    settings
        .get("hooks")
        .and_then(|h| h.get("PreToolUse"))
        .and_then(OVal::as_arr)
        .map(|groups| {
            groups
                .iter()
                .filter_map(|g| g.get("hooks").and_then(OVal::as_arr))
                .flatten()
                .filter(|h| is_guard_hook(h))
                .count()
        })
        .unwrap_or(0)
}

/// Remove the guard hook commands from `hooks.PreToolUse`, dropping matcher
/// groups (and the `PreToolUse` key) that end up empty. Returns how many
/// were removed. Everything else is left exactly as it was.
pub fn remove_guard_hooks(settings: &mut OVal) -> usize {
    let Some(hooks) = settings.get_mut("hooks") else { return 0 };
    let Some(OVal::Arr(groups)) = hooks.get_mut("PreToolUse") else { return 0 };
    let mut removed = 0;
    groups.retain_mut(|g| {
        let Some(OVal::Arr(hs)) = g.get_mut("hooks") else { return true };
        let before = hs.len();
        hs.retain(|h| !is_guard_hook(h));
        let n = before - hs.len();
        removed += n;
        !(n > 0 && hs.is_empty())
    });
    if groups.is_empty() {
        hooks.remove("PreToolUse");
    }
    removed
}

/// Byte range and heading level of the "Heavy jobs" section of a Markdown
/// file: from its heading line to the next heading of the same or a higher
/// level (ignoring fenced code blocks), or the end of the file.
pub fn find_heavy_jobs_section(md: &str) -> Option<(usize, usize, usize)> {
    let mut start: Option<(usize, usize)> = None;
    let mut in_fence = false;
    let mut off = 0;
    for line in md.split_inclusive('\n') {
        let t = line.trim_end();
        if t.trim_start().starts_with("```") || t.trim_start().starts_with("~~~") {
            in_fence = !in_fence;
        } else if !in_fence {
            if let Some(level) = heading_level(t) {
                match start {
                    None => {
                        let title = t[level..].trim().to_ascii_lowercase();
                        // Not our own replacement note (keeps setup idempotent
                        // even for notes written under the old heading).
                        if title.starts_with("heavy jobs") && !title.contains("ration") {
                            start = Some((off, level));
                        }
                    }
                    Some((s, l)) if level <= l => return Some((s, off, l)),
                    Some(_) => {}
                }
            }
        }
        off += line.len();
    }
    start.map(|(s, l)| (s, md.len(), l))
}

fn heading_level(line: &str) -> Option<usize> {
    let n = line.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&n) && line[n..].starts_with([' ', '\t']) {
        Some(n)
    } else {
        None
    }
}

/// The short ration note that replaces the "Heavy jobs" section.
pub fn ration_note(level: usize) -> String {
    format!(
        "{} Resource limits: ration\n\n\
         Bash commands run through ration automatically: the ration plugin prefixes each one with \
         `ration enter`, which waits while the shared budget is busy and then runs the command inside \
         `ration.slice` (one shared memory and CPU limit for all agents). Run builds and tests directly; \
         don't wrap them in agent-gate or another queue. If ration reports that a command was OOM-killed \
         or hit the memory limit, reduce parallelism (e.g. `-j4`) instead of retrying as-is. \
         `ration status` shows what is running.\n\n",
        "#".repeat(level.max(1))
    )
}

/// Replace the "Heavy jobs" section with [`ration_note`]. `None` if there
/// is no such section.
pub fn replace_heavy_jobs_section(md: &str) -> Option<String> {
    let (s, e, level) = find_heavy_jobs_section(md)?;
    let mut out = String::with_capacity(md.len());
    out.push_str(&md[..s]);
    let note = ration_note(level);
    if e == md.len() {
        out.push_str(note.trim_end_matches('\n'));
        out.push('\n');
    } else {
        out.push_str(&note);
    }
    out.push_str(&md[e..]);
    Some(out)
}

fn step_agent_gate(ctx: &Ctx, args: &SetupArgs, ui: &mut Ui, reload: &mut bool) -> Result<()> {
    ui.heading("6. agent-gate");
    let g = detect_agent_gate(ctx);
    if !g.any() {
        ui.say("agent-gate not found; nothing to migrate.");
        return Ok(());
    }
    ui.say("Found agent-gate. Migration plan (ration replaces it):");
    if g.guard_hooks > 0 {
        ui.say(format!(
            "  a. remove the guard_heavy_queue.py entry from hooks.PreToolUse in {}",
            ctx.paths.claude_settings.display()
        ));
    }
    if !g.slice_files.is_empty() {
        let names: Vec<String> = g.slice_files.iter().map(|p| p.display().to_string()).collect();
        ui.say(format!("  b. retire agents.slice: rename {} to *.ration-bak-<time>", names.join(", ")));
    }
    if let Some(md) = &g.claude_md {
        ui.say(format!("  c. replace the \"Heavy jobs\" section of {} with a short ration note", md.display()));
    }
    if let Some(b) = &g.binary {
        ui.say(format!("  left alone: {} (remove it yourself once you no longer need it)", b.display()));
    }
    if let Some(s) = &g.guard_script {
        ui.say(format!("  left alone: {} (unused once the hook entry is gone)", s.display()));
    }
    ui.say("  never touched: build-oom-guard");

    if !args.migrate_agent_gate {
        ui.say("Not migrating. Re-run with --migrate-agent-gate to apply these, one confirmation each.");
        return Ok(());
    }

    if g.guard_hooks > 0 {
        let (mut s, _) = load_settings(&ctx.paths.claude_settings)?;
        let mut preview = s.clone();
        remove_guard_hooks(&mut preview);
        ui.say("hooks.PreToolUse now:");
        ui.block(&pretty(s.get("hooks").and_then(|h| h.get("PreToolUse"))));
        ui.say("would become:");
        ui.block(&pretty(preview.get("hooks").and_then(|h| h.get("PreToolUse"))));
        if ui.confirm_each("a. Remove the guard_heavy_queue hook?") {
            let n = remove_guard_hooks(&mut s);
            save_settings(ui, &ctx.paths.claude_settings, &s, ctx.now_secs)?;
            ui.say(format!("Removed {n} hook entr{}.", if n == 1 { "y" } else { "ies" }));
        }
    }

    if !g.slice_files.is_empty() {
        ui.say("Jobs still running in agents.slice keep running; new agent-gate runs would get no limits.");
        if ui.confirm_each("b. Retire agents.slice?") {
            for p in &g.slice_files {
                let dest = backup_name(p, ctx.now_secs);
                std::fs::rename(p, &dest)
                    .with_context(|| format!("renaming {} to {}", p.display(), dest.display()))?;
                ui.say(format!("Moved {} → {}", p.display(), dest.display()));
            }
            *reload = true;
            maybe_daemon_reload(ctx, ui, reload);
        }
    }

    if let Some(md) = &g.claude_md {
        let text = std::fs::read_to_string(md).with_context(|| format!("reading {}", md.display()))?;
        if let (Some((s, e, level)), Some(new)) = (find_heavy_jobs_section(&text), replace_heavy_jobs_section(&text)) {
            ui.say("Current section:");
            ui.block(&text[s..e]);
            ui.say("Replacement:");
            ui.block(&ration_note(level));
            if ui.confirm_each("c. Replace the Heavy jobs section?") {
                let bak = write_with_backup(md, &new, ctx.now_secs)?;
                report_write(ui, md, bak.as_deref());
            }
        }
    }
    Ok(())
}

fn pretty(v: Option<&OVal>) -> String {
    match v {
        None => "(nothing)".into(),
        Some(v) => serde_json::to_string_pretty(v).unwrap_or_default(),
    }
}

// ---------------------------------------------------------------------------
// File helpers
// ---------------------------------------------------------------------------

/// `<path>.ration-bak-<secs>`, with a counter if that already exists.
fn backup_name(path: &Path, now: u64) -> PathBuf {
    let base = format!("{}.ration-bak-{now}", path.display());
    let mut p = PathBuf::from(&base);
    let mut i = 1;
    while p.exists() {
        p = PathBuf::from(format!("{base}.{i}"));
        i += 1;
    }
    p
}

/// Back `path` up (if it exists) and replace it atomically with `contents`.
/// Returns the backup path.
pub fn write_with_backup(path: &Path, contents: &str, now: u64) -> Result<Option<PathBuf>> {
    // A symlinked file (stow, chezmoi, ...) is edited where it points, so
    // the link stays in place; the backup still sits next to the link.
    let resolved;
    let target = if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink()) {
        resolved = std::fs::canonicalize(path)
            .with_context(|| format!("{} is a symlink whose target can't be resolved", path.display()))?;
        resolved.as_path()
    } else {
        path
    };
    write_resolved(path, target, contents, now)
}

/// [`write_with_backup`] for a `target` that is not a symlink; `shown` is
/// the path the user knows (where the backup goes).
fn write_resolved(shown: &Path, target: &Path, contents: &str, now: u64) -> Result<Option<PathBuf>> {
    let backup = if target.exists() {
        let b = backup_name(shown, now);
        std::fs::copy(target, &b).with_context(|| format!("backing up {} to {}", shown.display(), b.display()))?;
        Some(b)
    } else {
        None
    };
    let path = target;
    let dir = path.parent().filter(|d| !d.as_os_str().is_empty()).unwrap_or(Path::new("."));
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    let name = path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let tmp = dir.join(format!(".{name}.ration-tmp-{}", std::process::id()));
    let res = (|| -> Result<()> {
        let mut f = std::fs::File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
        f.write_all(contents.as_bytes())?;
        f.sync_all()?;
        if let Ok(meta) = std::fs::metadata(path) {
            std::fs::set_permissions(&tmp, meta.permissions())?;
        }
        std::fs::rename(&tmp, path).with_context(|| format!("replacing {}", path.display()))?;
        Ok(())
    })();
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res.map(|()| backup)
}

// ---------------------------------------------------------------------------
// Order-preserving JSON value
// ---------------------------------------------------------------------------

/// A JSON value whose objects keep their key order (serde_json's `Value`
/// sorts keys without its `preserve_order` feature, which we don't enable).
/// Used so edits to the user's `settings.json` only change what they must.
#[derive(Debug, Clone, PartialEq)]
pub enum OVal {
    Null,
    Bool(bool),
    Num(serde_json::Number),
    Str(String),
    Arr(Vec<OVal>),
    Obj(Vec<(String, OVal)>),
}

impl OVal {
    pub fn get(&self, key: &str) -> Option<&OVal> {
        match self {
            OVal::Obj(m) => m.iter().rev().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut OVal> {
        match self {
            OVal::Obj(m) => m.iter_mut().rev().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            OVal::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_arr(&self) -> Option<&Vec<OVal>> {
        match self {
            OVal::Arr(a) => Some(a),
            _ => None,
        }
    }

    /// Remove `key` from an object.
    pub fn remove(&mut self, key: &str) {
        if let OVal::Obj(m) = self {
            m.retain(|(k, _)| k != key);
        }
    }

    /// Set `key` in an object (in place if present, else appended).
    pub fn set(&mut self, key: &str, v: OVal) -> Result<()> {
        let OVal::Obj(m) = self else { bail!("not a JSON object") };
        match m.iter_mut().rev().find(|(k, _)| k == key) {
            Some((_, slot)) => *slot = v,
            None => m.push((key.to_string(), v)),
        }
        Ok(())
    }

    /// The object at `key`, created if missing. Errors if `key` holds
    /// something else (we never overwrite user data of an unexpected type).
    pub fn obj_entry(&mut self, key: &str) -> Result<&mut OVal> {
        if self.get(key).is_none() {
            self.set(key, OVal::Obj(Vec::new()))?;
        }
        let v = self.get_mut(key).expect("just inserted");
        if !matches!(v, OVal::Obj(_)) {
            bail!("\"{key}\" is not a JSON object");
        }
        Ok(v)
    }

    /// The array at `key`, created if missing.
    pub fn arr_entry(&mut self, key: &str) -> Result<&mut Vec<OVal>> {
        if self.get(key).is_none() {
            self.set(key, OVal::Arr(Vec::new()))?;
        }
        match self.get_mut(key) {
            Some(OVal::Arr(a)) => Ok(a),
            _ => bail!("\"{key}\" is not a JSON array"),
        }
    }
}

impl Serialize for OVal {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            OVal::Null => s.serialize_unit(),
            OVal::Bool(b) => s.serialize_bool(*b),
            OVal::Num(n) => n.serialize(s),
            OVal::Str(v) => s.serialize_str(v),
            OVal::Arr(a) => {
                let mut seq = s.serialize_seq(Some(a.len()))?;
                for v in a {
                    seq.serialize_element(v)?;
                }
                seq.end()
            }
            OVal::Obj(m) => {
                let mut map = s.serialize_map(Some(m.len()))?;
                for (k, v) in m {
                    map.serialize_entry(k, v)?;
                }
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for OVal {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<OVal, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = OVal;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any JSON value")
            }
            fn visit_unit<E>(self) -> Result<OVal, E> {
                Ok(OVal::Null)
            }
            fn visit_none<E>(self) -> Result<OVal, E> {
                Ok(OVal::Null)
            }
            fn visit_bool<E>(self, b: bool) -> Result<OVal, E> {
                Ok(OVal::Bool(b))
            }
            fn visit_i64<E>(self, n: i64) -> Result<OVal, E> {
                Ok(OVal::Num(n.into()))
            }
            fn visit_u64<E>(self, n: u64) -> Result<OVal, E> {
                Ok(OVal::Num(n.into()))
            }
            fn visit_f64<E: de::Error>(self, n: f64) -> Result<OVal, E> {
                serde_json::Number::from_f64(n)
                    .map(OVal::Num)
                    .ok_or_else(|| E::custom("non-finite number"))
            }
            fn visit_str<E>(self, s: &str) -> Result<OVal, E> {
                Ok(OVal::Str(s.to_string()))
            }
            fn visit_string<E>(self, s: String) -> Result<OVal, E> {
                Ok(OVal::Str(s))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<OVal, A::Error> {
                let mut v = Vec::new();
                while let Some(x) = seq.next_element()? {
                    v.push(x);
                }
                Ok(OVal::Arr(v))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<OVal, A::Error> {
                let mut m = Vec::new();
                while let Some((k, v)) = map.next_entry::<String, OVal>()? {
                    m.push((k, v));
                }
                Ok(OVal::Obj(m))
            }
        }
        d.deserialize_any(V)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ration-setup-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn parse(s: &str) -> OVal {
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn memory_proposals() {
        // A "32 GB" machine reports ~31.2 GiB.
        let (h, m) = propose_memory(32_700_000 * 1024);
        assert_eq!((fmt_size(h), fmt_size(m)), ("16G".into(), "20G".into()));
        let (h, m) = propose_memory(64 * GIB - 500 * MIB);
        assert_eq!((fmt_size(h), fmt_size(m)), ("32G".into(), "40G".into()));
        let (h, m) = propose_memory(3 * GIB);
        assert_eq!((fmt_size(h), fmt_size(m)), ("1536M".into(), "1920M".into()));
        assert_eq!(parse_meminfo_total("MemTotal:       32617360 kB\nMemFree: 1 kB\n"), Some(32617360 * 1024));
        assert_eq!(parse_meminfo_total("nope"), None);
    }

    #[test]
    fn dropin_text() {
        let t = render_dropin(16 * GIB, 20 * GIB, DEFAULT_SWAP_MAX, "0-15", 16, Path::new("/c.toml"));
        assert!(t.contains("[Slice]\nMemoryHigh=16G\nMemoryMax=20G\nMemorySwapMax=2G\n"));
        assert!(t.contains("\nMemoryZSwapMax=0\n"), "{t}");
        assert!(t.contains("CPUQuota=1600%\nCPUWeight=20\nTasksMax=4096\n"));
    }

    #[test]
    fn ordered_json_round_trip() {
        let src = r#"{"zeta":1,"alpha":{"b":[1,2.5,-3,null,true,"x\nyé"],"a":{}},"mid":"m","big":18446744073709551615}"#;
        let v = parse(src);
        assert_eq!(serde_json::to_string(&v).unwrap(), src.replace("\\u00e9", "é"));
    }

    #[test]
    fn allow_rule_and_timeout_edits_preserve_everything_else() {
        let mut s = parse(
            r#"{"model":"opus","permissions":{"deny":["Bash(rm:*)"],"allow":["Bash(npm test:*)"],"defaultMode":"default"},"env":{"FOO":"1"},"hooks":{"Stop":[]}}"#,
        );
        assert!(add_allow_rule(&mut s).unwrap());
        assert!(!add_allow_rule(&mut s).unwrap(), "idempotent");
        assert_eq!(bash_timeout_change(&s, BASH_TIMEOUT_MS), Some(None));
        set_env(&mut s, "BASH_DEFAULT_TIMEOUT_MS", "600000").unwrap();
        assert_eq!(bash_timeout_change(&s, BASH_TIMEOUT_MS), None);
        assert_eq!(
            serde_json::to_string(&s).unwrap(),
            r#"{"model":"opus","permissions":{"deny":["Bash(rm:*)"],"allow":["Bash(npm test:*)","Bash(ration enter:*)"],"defaultMode":"default"},"env":{"FOO":"1","BASH_DEFAULT_TIMEOUT_MS":"600000"},"hooks":{"Stop":[]}}"#
        );

        let mut empty = OVal::Obj(Vec::new());
        add_allow_rule(&mut empty).unwrap();
        assert_eq!(serde_json::to_string(&empty).unwrap(), r#"{"permissions":{"allow":["Bash(ration enter:*)"]}}"#);

        let mut bad = parse(r#"{"permissions":["x"]}"#);
        assert!(add_allow_rule(&mut bad).is_err());
        assert_eq!(serde_json::to_string(&bad).unwrap(), r#"{"permissions":["x"]}"#);

        assert_eq!(bash_timeout_change(&parse(r#"{"env":{"BASH_DEFAULT_TIMEOUT_MS":"900000"}}"#), BASH_TIMEOUT_MS), None);
        assert_eq!(
            bash_timeout_change(&parse(r#"{"env":{"BASH_DEFAULT_TIMEOUT_MS":"120000"}}"#), BASH_TIMEOUT_MS),
            Some(Some("120000".into()))
        );
    }

    #[test]
    fn guard_hook_removal() {
        let mut s = parse(
            r#"{"hooks":{"PreToolUse":[
                {"matcher":"Bash","hooks":[{"type":"command","command":"python3 ~/.claude/hooks/guard_heavy_queue.py"}]},
                {"matcher":"Bash","hooks":[{"type":"command","command":"other"},{"type":"command","command":"/x/guard_heavy_queue.py --strict"}]},
                {"matcher":"Write","hooks":[{"type":"command","command":"fmt"}]}
            ],"Stop":[{"hooks":[]}]},"other":1}"#,
        );
        assert_eq!(count_guard_hooks(&s), 2);
        assert_eq!(remove_guard_hooks(&mut s), 2);
        assert_eq!(count_guard_hooks(&s), 0);
        assert_eq!(
            serde_json::to_string(&s).unwrap(),
            r#"{"hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"other"}]},{"matcher":"Write","hooks":[{"type":"command","command":"fmt"}]}],"Stop":[{"hooks":[]}]},"other":1}"#
        );
        let mut only = parse(r#"{"hooks":{"PreToolUse":[{"matcher":"Bash","hooks":[{"type":"command","command":"guard_heavy_queue.py"}]}]}}"#);
        assert_eq!(remove_guard_hooks(&mut only), 1);
        assert_eq!(serde_json::to_string(&only).unwrap(), r#"{"hooks":{}}"#);
    }

    const MD: &str = "# Global\n\nIntro.\n\n## Supply-chain\n\nStuff.\n\n## Heavy jobs: one machine-wide queue\n\nUse agent-gate.\n\n```sh\n# not a heading\nagent-gate -- make\n```\n\n### Sub detail\n\nmore\n\n## Model budget\n\nKeep.\n";

    #[test]
    fn heavy_jobs_section_replacement() {
        let (s, e, l) = find_heavy_jobs_section(MD).unwrap();
        assert_eq!(l, 2);
        assert!(MD[s..e].starts_with("## Heavy jobs"));
        assert!(MD[s..e].contains("### Sub detail"));
        assert!(MD[e..].starts_with("## Model budget"));
        let new = replace_heavy_jobs_section(MD).unwrap();
        assert!(new.starts_with("# Global\n\nIntro.\n\n## Supply-chain\n\nStuff.\n\n## Resource limits: ration\n\n"));
        // Idempotent: the note is not detected as agent-gate's section.
        assert_eq!(find_heavy_jobs_section(&new), None);
        assert_eq!(find_heavy_jobs_section("# A\n\n## Heavy jobs: ration\n\nold note\n"), None);
        assert!(new.ends_with("`ration status` shows what is running.\n\n## Model budget\n\nKeep.\n"), "{new}");
        assert!(!new.contains("agent-gate --"));
        // At the end of a file.
        let tail = "# A\n\n## Heavy jobs\n\nx\n";
        let new = replace_heavy_jobs_section(tail).unwrap();
        assert!(new.starts_with("# A\n\n## Resource limits: ration\n"));
        assert!(new.ends_with("running.\n"));
        assert!(replace_heavy_jobs_section("# nothing here\n").is_none());
    }

    #[test]
    fn atomic_write_with_backup() {
        let d = tmpdir("write");
        let p = d.join("sub/f.json");
        assert_eq!(write_with_backup(&p, "one", 7).unwrap(), None);
        let b = write_with_backup(&p, "two", 7).unwrap().unwrap();
        assert_eq!(std::fs::read_to_string(&p).unwrap(), "two");
        assert_eq!(std::fs::read_to_string(&b).unwrap(), "one");
        let b2 = write_with_backup(&p, "three", 7).unwrap().unwrap();
        assert_ne!(b, b2);
        assert_eq!(std::fs::read_to_string(&b2).unwrap(), "two");
        let leftovers: Vec<_> = std::fs::read_dir(d.join("sub"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().contains("ration-tmp"))
            .collect();
        assert!(leftovers.is_empty());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn write_through_symlink_keeps_the_link() {
        let d = tmpdir("symlink");
        std::fs::create_dir_all(d.join("dotfiles")).unwrap();
        std::fs::create_dir_all(d.join("home")).unwrap();
        let real = d.join("dotfiles/settings.json");
        std::fs::write(&real, "old").unwrap();
        let link = d.join("home/settings.json");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let b = write_with_backup(&link, "new", 7).unwrap().unwrap();
        assert!(std::fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
        assert_eq!(std::fs::read_to_string(&real).unwrap(), "new");
        assert_eq!(std::fs::read_to_string(&b).unwrap(), "old");
        assert_eq!(b.parent(), link.parent());
        std::fs::remove_dir_all(&d).unwrap();
    }

    fn ctx_in(d: &Path) -> Ctx {
        let home = d.join("home");
        let get = |k: &str| match k {
            "HOME" => Some(home.to_string_lossy().into_owned()),
            "XDG_RUNTIME_DIR" => Some(d.join("run").to_string_lossy().into_owned()),
            "RATION_CLAUDE_SETTINGS" => Some(home.join(".claude/settings.json").to_string_lossy().into_owned()),
            _ => None,
        };
        let paths = Paths::resolve(get);
        let config = Config { cpus: "0-15".into(), ..Default::default() };
        let plugin_dir = d.join("plugin");
        std::fs::create_dir_all(plugin_dir.join(".claude-plugin")).unwrap();
        std::fs::write(plugin_dir.join(".claude-plugin/marketplace.json"), "{}").unwrap();
        Ctx {
            claude_dir: home.join(".claude"),
            paths,
            config,
            home: home.clone(),
            plugin_dir,
            settings_overridden: true,
            systemd_dir_live: false,
            run_commands: false,
            swap_max: DEFAULT_SWAP_MAX.to_string(),
            mem_total: Some(32_617_360 * 1024),
            user_controllers: Some("cpu memory pids\n".into()),
            now_secs: 1000,
        }
    }

    fn run_scripted(ctx: &Ctx, args: &SetupArgs, answers: &str) -> String {
        let mut input = std::io::Cursor::new(answers.as_bytes().to_vec());
        let mut out = Vec::new();
        {
            let mut ui = Ui {
                input: &mut input,
                out: &mut out,
                yes: args.yes,
                dry_run: args.dry_run,
            };
            run_with(ctx, args, &mut ui).unwrap();
        }
        String::from_utf8(out).unwrap()
    }

    fn seed(ctx: &Ctx) -> String {
        let settings = r#"{
  "model": "opus",
  "permissions": {
    "allow": [
      "Bash(npm test:*)"
    ]
  },
  "hooks": {
    "PreToolUse": [
      {
        "matcher": "Bash",
        "hooks": [
          {
            "type": "command",
            "command": "python3 ~/.claude/hooks/guard_heavy_queue.py"
          }
        ]
      }
    ]
  }
}
"#;
        std::fs::create_dir_all(&ctx.claude_dir).unwrap();
        std::fs::write(&ctx.paths.claude_settings, settings).unwrap();
        std::fs::write(ctx.claude_dir.join("CLAUDE.md"), MD).unwrap();
        std::fs::create_dir_all(&ctx.paths.systemd_user_dir).unwrap();
        std::fs::write(ctx.paths.systemd_user_dir.join("agents.slice"), "[Slice]\n").unwrap();
        settings.to_string()
    }

    #[test]
    fn dry_run_changes_nothing() {
        let d = tmpdir("dry");
        let ctx = ctx_in(&d);
        let before = seed(&ctx);
        let args = SetupArgs {
            dry_run: true,
            migrate_agent_gate: true,
            yes: true,
            no_exec: true,
            ..Default::default()
        };
        let out = run_scripted(&ctx, &args, "y\ny\ny\ny\ny\n");
        assert!(out.contains("MemoryHigh=16G"), "{out}");
        assert!(out.contains("skipped (dry run)"));
        assert!(out.contains("Migration plan"));
        assert!(out.contains(DELEGATE_DROPIN_PATH));
        assert!(!ctx.paths.limits_dropin().exists());
        assert_eq!(std::fs::read_to_string(&ctx.paths.claude_settings).unwrap(), before);
        assert_eq!(std::fs::read_to_string(ctx.claude_dir.join("CLAUDE.md")).unwrap(), MD);
        assert!(ctx.paths.systemd_user_dir.join("agents.slice").exists());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn yes_applies_but_migration_needs_its_own_answers() {
        let d = tmpdir("yes");
        let ctx = ctx_in(&d);
        seed(&ctx);
        let args = SetupArgs {
            yes: true,
            no_exec: true,
            migrate_agent_gate: true,
            ..Default::default()
        };
        // stdin answers: guard hook yes, agents.slice no, CLAUDE.md yes.
        let out = run_scripted(&ctx, &args, "y\nn\ny\n");
        let dropin = std::fs::read_to_string(ctx.paths.limits_dropin()).unwrap();
        assert!(dropin.contains("MemoryMax=20G") && dropin.contains("CPUQuota=1600%"));
        assert!(out.contains("run this yourself: systemctl --user daemon-reload"), "{out}");
        assert!(out.contains("Not installing the plugin automatically"));

        let s: OVal = serde_json::from_str(&std::fs::read_to_string(&ctx.paths.claude_settings).unwrap()).unwrap();
        assert!(has_allow_rule(&s));
        assert_eq!(env_value(&s, "BASH_DEFAULT_TIMEOUT_MS"), Some("600000"));
        assert_eq!(count_guard_hooks(&s), 0);
        // Order and unrelated keys kept.
        let keys: Vec<&str> = match &s {
            OVal::Obj(m) => m.iter().map(|(k, _)| k.as_str()).collect(),
            _ => unreachable!(),
        };
        assert_eq!(keys, ["model", "permissions", "hooks", "env"]);
        assert_eq!(s.get("model").unwrap().as_str(), Some("opus"));

        // Backups exist for settings (twice: settings step + guard removal).
        let baks: Vec<_> = std::fs::read_dir(&ctx.claude_dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains(".ration-bak-"))
            .collect();
        assert_eq!(baks.iter().filter(|n| n.starts_with("settings.json")).count(), 2, "{baks:?}");
        assert_eq!(baks.iter().filter(|n| n.starts_with("CLAUDE.md")).count(), 1, "{baks:?}");

        // agents.slice declined → untouched.
        assert!(ctx.paths.systemd_user_dir.join("agents.slice").exists());
        let md = std::fs::read_to_string(ctx.claude_dir.join("CLAUDE.md")).unwrap();
        assert!(md.contains("## Resource limits: ration") && md.contains("## Model budget"));

        // A second run is a no-op for files.
        let out2 = run_scripted(&ctx, &args, "");
        assert!(out2.contains("already up to date"));
        assert!(out2.contains("already contains"));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn without_migrate_flag_only_the_plan_is_shown() {
        let d = tmpdir("plan");
        let ctx = ctx_in(&d);
        seed(&ctx);
        let args = SetupArgs {
            no_exec: true,
            ..Default::default()
        };
        // Interactive: decline everything (EOF counts as no).
        let out = run_scripted(&ctx, &args, "n\n");
        assert!(out.contains("Re-run with --migrate-agent-gate"));
        assert!(!ctx.paths.limits_dropin().exists());
        let s: OVal = serde_json::from_str(&std::fs::read_to_string(&ctx.paths.claude_settings).unwrap()).unwrap();
        assert_eq!(count_guard_hooks(&s), 1);
        assert!(!has_allow_rule(&s));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn broken_settings_are_left_alone() {
        let d = tmpdir("broken");
        let ctx = ctx_in(&d);
        std::fs::create_dir_all(&ctx.claude_dir).unwrap();
        std::fs::write(&ctx.paths.claude_settings, "{ not json").unwrap();
        let args = SetupArgs {
            yes: true,
            no_exec: true,
            ..Default::default()
        };
        let out = run_scripted(&ctx, &args, "");
        assert!(out.contains("Skipping: parsing"), "{out}");
        assert_eq!(std::fs::read_to_string(&ctx.paths.claude_settings).unwrap(), "{ not json");
        std::fs::remove_dir_all(&d).unwrap();
    }
}
