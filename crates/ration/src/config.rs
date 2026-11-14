//! Configuration: `config.toml` (DESIGN.md §5) and path resolution with the
//! `RATION_*` environment overrides (§A5).
//!
//! Loading never fails: a missing file gives defaults; a bad file gives
//! defaults plus one warning string the caller may print.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use serde::Deserialize;

/// Default `fast_lane` allowlist (§5).
pub const DEFAULT_FAST_LANE: &[&str] = &[
    r"^git (status|diff|log|show)\b",
    r"^ls\b",
    r"^rg\b",
    r"^cat\b",
    r"^head\b",
    r"^tail\b",
    r"^pwd$",
    r"^which\b",
];

/// Parsed and validated `config.toml`.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// Max concurrently running `job`-lane jobs.
    pub max_jobs: u32,
    /// Admit only while slice `memory.current` < this × `MemoryHigh`.
    pub admit_mem_fraction: f64,
    /// Admit only while slice `memory.pressure some avg10` < this.
    pub admit_mem_psi: f64,
    /// Admit only while slice `cpu.pressure some avg10` < this.
    pub admit_cpu_psi: f64,
    /// CPU list for job affinity, e.g. `"0-15"`. Always valid (parsed by
    /// [`ration_cgroup::parse_cpu_list`]). Default: first half of online CPUs.
    pub cpus: String,
    /// Fast-lane regexes (validated to compile).
    pub fast_lane: Vec<String>,
    /// Finished jobs kept in memory.
    pub history_size: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            max_jobs: 4,
            admit_mem_fraction: 0.8,
            admit_mem_psi: 10.0,
            admit_cpu_psi: 50.0,
            cpus: ration_cgroup::default_cpu_list(),
            fast_lane: DEFAULT_FAST_LANE.iter().map(|s| s.to_string()).collect(),
            history_size: 500,
        }
    }
}

/// On-disk shape: every key optional. Unknown keys are ignored.
#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct RawConfig {
    max_jobs: Option<u32>,
    admit_mem_fraction: Option<f64>,
    admit_mem_psi: Option<f64>,
    admit_cpu_psi: Option<f64>,
    cpus: Option<String>,
    fast_lane: Option<Vec<String>>,
    history_size: Option<usize>,
}

impl Config {
    /// Parse and validate TOML text. Errors describe the first problem.
    pub fn parse(text: &str) -> Result<Config> {
        let raw: RawConfig = toml::from_str(text).context("parsing config.toml")?;
        let d = Config::default();
        let c = Config {
            max_jobs: raw.max_jobs.unwrap_or(d.max_jobs),
            admit_mem_fraction: raw.admit_mem_fraction.unwrap_or(d.admit_mem_fraction),
            admit_mem_psi: raw.admit_mem_psi.unwrap_or(d.admit_mem_psi),
            admit_cpu_psi: raw.admit_cpu_psi.unwrap_or(d.admit_cpu_psi),
            cpus: raw.cpus.map(|s| s.trim().to_string()).unwrap_or(d.cpus),
            fast_lane: raw.fast_lane.unwrap_or(d.fast_lane),
            history_size: raw.history_size.unwrap_or(d.history_size),
        };
        c.validate()?;
        Ok(c)
    }

    /// Check value ranges, the CPU list and that every regex compiles.
    pub fn validate(&self) -> Result<()> {
        if self.max_jobs == 0 {
            bail!("max_jobs must be at least 1");
        }
        if !(self.admit_mem_fraction > 0.0 && self.admit_mem_fraction <= 1.0) {
            bail!("admit_mem_fraction must be in (0, 1]");
        }
        for (name, v) in [("admit_mem_psi", self.admit_mem_psi), ("admit_cpu_psi", self.admit_cpu_psi)] {
            if !(v > 0.0 && v <= 100.0) {
                bail!("{name} must be in (0, 100]");
            }
        }
        ration_cgroup::parse_cpu_list(&self.cpus).context("cpus")?;
        for re in &self.fast_lane {
            regex::Regex::new(re).with_context(|| format!("fast_lane regex {re:?}"))?;
        }
        Ok(())
    }

    /// The configured CPUs as indices.
    pub fn cpu_list(&self) -> Vec<usize> {
        ration_cgroup::parse_cpu_list(&self.cpus).unwrap_or_default()
    }

    /// Load from `path`. Missing file → defaults, no warning. Unreadable or
    /// invalid file → defaults plus a one-line warning.
    pub fn load(path: &Path) -> (Config, Option<String>) {
        match std::fs::read_to_string(path) {
            Ok(text) => match Config::parse(&text) {
                Ok(c) => (c, None),
                Err(e) => (
                    Config::default(),
                    Some(format!("ration: ignoring {}: {e:#}; using defaults", path.display())),
                ),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Config::default(), None),
            Err(e) => (
                Config::default(),
                Some(format!("ration: cannot read {}: {e}; using defaults", path.display())),
            ),
        }
    }
}

/// Every path and unit name ration uses, after env overrides (§A5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Paths {
    /// `RATION_SOCKET`, default `$XDG_RUNTIME_DIR/ration.sock`.
    pub socket: PathBuf,
    /// `RATION_SLICE`, default `ration.slice`.
    pub slice: String,
    /// `RATION_CONFIG`, default `$XDG_CONFIG_HOME/ration/config.toml`
    /// (`~/.config/ration/config.toml`).
    pub config: PathBuf,
    /// `RATION_CLAUDE_SETTINGS`, default `~/.claude/settings.json`.
    pub claude_settings: PathBuf,
    /// `RATION_STATE_DIR`, default `$XDG_STATE_HOME/ration`
    /// (`~/.local/state/ration`).
    pub state_dir: PathBuf,
    /// `RATION_SYSTEMD_USER_DIR`, default `~/.config/systemd/user`
    /// (`$XDG_CONFIG_HOME/systemd/user`), where `setup` writes
    /// `<slice>.d/limits.conf` and looks for agent-gate's `agents.slice`.
    pub systemd_user_dir: PathBuf,
    /// Whether `RATION_SYSTEMD_USER_DIR` was set.
    pub systemd_user_dir_overridden: bool,
    /// Whether any `RATION_*` path or unit override is set (a test or
    /// development run): `setup` then runs no external commands.
    pub overridden: bool,
}

/// The path and unit-name overrides (§A5).
pub const OVERRIDE_VARS: &[&str] = &[
    "RATION_SOCKET",
    "RATION_SLICE",
    "RATION_CONFIG",
    "RATION_CLAUDE_SETTINGS",
    "RATION_STATE_DIR",
    "RATION_SYSTEMD_USER_DIR",
];

impl Paths {
    /// Resolve from the process environment.
    pub fn from_env() -> Paths {
        Paths::resolve(|k| std::env::var_os(k).map(|v| v.to_string_lossy().into_owned()))
    }

    /// Resolve using `get` as the environment (testable). Empty values count
    /// as unset.
    pub fn resolve(get: impl Fn(&str) -> Option<String>) -> Paths {
        let var = |k: &str| get(k).filter(|v| !v.is_empty());
        let home = var("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("/"));
        let config_home = var("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".config"));
        let state_home = var("XDG_STATE_HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".local/state"));
        let runtime_dir = var("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(format!("/run/user/{}", rustix::process::getuid().as_raw())));
        Paths {
            socket: var("RATION_SOCKET")
                .map(PathBuf::from)
                .unwrap_or_else(|| runtime_dir.join("ration.sock")),
            slice: var("RATION_SLICE").unwrap_or_else(|| "ration.slice".to_string()),
            config: var("RATION_CONFIG")
                .map(PathBuf::from)
                .unwrap_or_else(|| config_home.join("ration/config.toml")),
            claude_settings: var("RATION_CLAUDE_SETTINGS")
                .map(PathBuf::from)
                .unwrap_or_else(|| home.join(".claude/settings.json")),
            state_dir: var("RATION_STATE_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| state_home.join("ration")),
            systemd_user_dir: var("RATION_SYSTEMD_USER_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| config_home.join("systemd/user")),
            systemd_user_dir_overridden: var("RATION_SYSTEMD_USER_DIR").is_some(),
            overridden: OVERRIDE_VARS.iter().any(|k| var(k).is_some()),
        }
    }

    /// `$state_dir/history.jsonl` (optional job history log).
    #[allow(dead_code)] // used by tests / kept as API
    pub fn history_file(&self) -> PathBuf {
        self.state_dir.join("history.jsonl")
    }

    /// `~/.config/systemd/user/<slice>.d/limits.conf`.
    pub fn limits_dropin(&self) -> PathBuf {
        self.systemd_user_dir.join(format!("{}.d", self.slice)).join("limits.conf")
    }
}

/// Convenience: resolve paths from the environment and load the config.
/// Returns any config warning alongside.
pub fn load_from_env() -> (Paths, Config, Option<String>) {
    let paths = Paths::from_env();
    let (config, warning) = Config::load(&paths.config);
    (paths, config, warning)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn env(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let m: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |k| m.get(k).cloned()
    }

    #[test]
    fn defaults_parse_from_empty() {
        let c = Config::parse("").unwrap();
        assert_eq!(c, Config::default());
        assert_eq!(c.max_jobs, 4);
        assert_eq!(c.history_size, 500);
        assert!(!c.cpu_list().is_empty());
        c.validate().unwrap();
    }

    #[test]
    fn full_example_parses() {
        let c = Config::parse(
            r#"
max_jobs = 2
admit_mem_fraction = 0.5
admit_mem_psi = 5.0
admit_cpu_psi = 40.0
cpus = "0-3"
fast_lane = ['^ls\b', '^pwd$']
history_size = 10
unknown_future_key = true
"#,
        )
        .unwrap();
        assert_eq!(c.max_jobs, 2);
        assert_eq!(c.admit_mem_fraction, 0.5);
        assert_eq!(c.cpus, "0-3");
        assert_eq!(c.cpu_list(), vec![0, 1, 2, 3]);
        assert_eq!(c.fast_lane.len(), 2);
        assert_eq!(c.history_size, 10);
    }

    #[test]
    fn bad_values_rejected() {
        for bad in [
            "max_jobs = 0",
            "max_jobs = -1",
            "admit_mem_fraction = 1.5",
            "admit_mem_psi = 0.0",
            "admit_cpu_psi = 101.0",
            "cpus = \"3-1\"",
            "fast_lane = ['(']",
            "max_jobs = \"four\"",
            "this is not toml",
        ] {
            assert!(Config::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn load_missing_and_bad_files() {
        let dir = std::env::temp_dir().join(format!("ration-config-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (c, w) = Config::load(&dir.join("nope.toml"));
        assert_eq!(c, Config::default());
        assert!(w.is_none());
        let bad = dir.join("bad.toml");
        std::fs::write(&bad, "max_jobs = 0\n").unwrap();
        let (c, w) = Config::load(&bad);
        assert_eq!(c, Config::default());
        let w = w.unwrap();
        assert!(w.starts_with("ration: ") && !w.contains('\n'), "{w}");
        let good = dir.join("good.toml");
        std::fs::write(&good, "max_jobs = 7\n").unwrap();
        assert_eq!(Config::load(&good).0.max_jobs, 7);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn path_defaults() {
        let p = Paths::resolve(env(&[("HOME", "/home/u"), ("XDG_RUNTIME_DIR", "/run/user/1000")]));
        assert_eq!(p.socket, PathBuf::from("/run/user/1000/ration.sock"));
        assert_eq!(p.slice, "ration.slice");
        assert_eq!(p.config, PathBuf::from("/home/u/.config/ration/config.toml"));
        assert_eq!(p.claude_settings, PathBuf::from("/home/u/.claude/settings.json"));
        assert_eq!(p.state_dir, PathBuf::from("/home/u/.local/state/ration"));
        assert_eq!(
            p.limits_dropin(),
            PathBuf::from("/home/u/.config/systemd/user/ration.slice.d/limits.conf")
        );
        assert_eq!(p.history_file(), PathBuf::from("/home/u/.local/state/ration/history.jsonl"));
    }

    #[test]
    fn path_overrides() {
        let p = Paths::resolve(env(&[
            ("HOME", "/home/u"),
            ("XDG_CONFIG_HOME", "/xdg/cfg"),
            ("XDG_STATE_HOME", "/xdg/state"),
            ("RATION_SOCKET", "/tmp/r.sock"),
            ("RATION_SLICE", "rationdev.slice"),
            ("RATION_CONFIG", "/tmp/c.toml"),
            ("RATION_CLAUDE_SETTINGS", "/tmp/settings.json"),
            ("RATION_STATE_DIR", "/tmp/state"),
            ("XDG_RUNTIME_DIR", ""),
        ]));
        assert_eq!(p.socket, PathBuf::from("/tmp/r.sock"));
        assert_eq!(p.slice, "rationdev.slice");
        assert_eq!(p.config, PathBuf::from("/tmp/c.toml"));
        assert_eq!(p.claude_settings, PathBuf::from("/tmp/settings.json"));
        assert_eq!(p.state_dir, PathBuf::from("/tmp/state"));
        assert_eq!(p.systemd_user_dir, PathBuf::from("/xdg/cfg/systemd/user"));
        assert!(p.overridden && !p.systemd_user_dir_overridden);

        let p = Paths::resolve(env(&[("HOME", "/h"), ("RATION_SYSTEMD_USER_DIR", "/tmp/units")]));
        assert_eq!(p.limits_dropin(), PathBuf::from("/tmp/units/ration.slice.d/limits.conf"));
        assert!(p.overridden && p.systemd_user_dir_overridden);

        let p = Paths::resolve(env(&[("HOME", "/h"), ("XDG_STATE_HOME", "/s")]));
        assert!(!p.overridden);
        assert_eq!(p.state_dir, PathBuf::from("/s/ration"));
        assert!(p.socket.ends_with("ration.sock"));
    }
}
